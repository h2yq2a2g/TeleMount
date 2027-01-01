//! Safe Win32 Cloud Filter API (`cldapi.dll`) Sync Root wrapper, callbacks, and placeholder helpers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tm_core::{
    DEFAULT_CACHE_LIMIT_BYTES, DEFAULT_CFAPI_DEBOUNCE_MS, DEFAULT_RAM_READ_BUFFER_BYTES,
    DEFAULT_READ_AHEAD_BYTES, IgnoreMatcher, NodeId, Result, TmError,
};
use tokio::runtime::Handle;

use crate::echo::{DEFAULT_ECHO_GRACE, EchoGuard, EchoSuppressor};
pub use crate::lru::physical_size_on_disk;
use crate::lru::SpaceManager;
use crate::port::{CfBackendPort, RemoteNodeEntry};
use crate::readahead::{CancelToken, ReadAheadCache};
use crate::watcher::SyncRootWatcher;

/// Stable TeleMount Cloud Filter provider GUID bytes (`{51A2C9D0-4E8B-47B3-9F6A-2D1E0C8B7A02}`).
pub const TELEMOUNT_PROVIDER_ID: [u8; 16] = [
    0xD0, 0xC9, 0xA2, 0x51, 0x8B, 0x4E, 0xB3, 0x47, 0x9F, 0x6A, 0x2D, 0x1E, 0x0C, 0x8B, 0x7A, 0x02,
];

/// A non-`InSync` local file or directory discovered on disk inside the Sync Root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirtyLocalEntry {
    /// Slash-normalized relative path from the Sync Root.
    pub rel_path: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime_ms: i64,
}

/// Configuration for registering and connecting a TeleMount Cloud Filter Sync Root.
#[derive(Debug, Clone)]
pub struct SyncRootConfig {
    pub sync_root: PathBuf,
    pub provider_name: String,
    pub provider_version: String,
    pub provider_id: [u8; 16],
    pub cache_limit_bytes: u64,
    /// Sequential read-ahead window configured in Settings (default: 4 MiB).
    pub read_ahead_bytes: usize,
    /// Legacy alias for `read_ahead_bytes` (kept for backwards compatibility).
    pub prefetch_bytes: u64,
    pub ram_cache_bytes: usize,
    pub debounce_ms: u64,
}

impl SyncRootConfig {
    /// Builds a default Sync Root configuration rooted at `sync_root`.
    pub fn new(sync_root: PathBuf) -> Self {
        Self {
            sync_root,
            provider_name: "TeleMount".to_string(),
            provider_version: env!("CARGO_PKG_VERSION").to_string(),
            provider_id: TELEMOUNT_PROVIDER_ID,
            cache_limit_bytes: DEFAULT_CACHE_LIMIT_BYTES,
            read_ahead_bytes: DEFAULT_READ_AHEAD_BYTES,
            prefetch_bytes: DEFAULT_READ_AHEAD_BYTES as u64,
            ram_cache_bytes: DEFAULT_RAM_READ_BUFFER_BYTES,
            debounce_ms: DEFAULT_CFAPI_DEBOUNCE_MS,
        }
    }

    /// Sets the initial local LRU disk cache limit in bytes.
    pub fn with_cache_limit_bytes(mut self, bytes: u64) -> Self {
        self.cache_limit_bytes = bytes;
        self
    }

    /// Sets the initial sequential read-ahead prefetch window in bytes.
    pub fn with_read_ahead_bytes(mut self, bytes: usize) -> Self {
        self.read_ahead_bytes = bytes;
        self.prefetch_bytes = bytes as u64;
        self
    }

    /// Sets the provider version string reported to Windows Cloud Filter / WinRT SyncRootManager.
    pub fn with_provider_version(mut self, version: impl Into<String>) -> Self {
        self.provider_version = version.into();
        self
    }

    /// Resolves the effective prefetch byte window honoring `read_ahead_bytes` first.
    pub(crate) fn effective_read_ahead_bytes(&self) -> usize {
        if self.read_ahead_bytes != DEFAULT_READ_AHEAD_BYTES {
            self.read_ahead_bytes
        } else {
            self.prefetch_bytes as usize
        }
    }
}

/// Tracks active `FETCH_DATA` operations so `CANCEL_FETCH_DATA` aborts them immediately.
#[derive(Default)]
struct CancelRegistry {
    tokens: Mutex<HashMap<(i64, i64), CancelToken>>,
}

impl CancelRegistry {
    fn register(&self, transfer_key: i64, request_key: i64) -> CancelToken {
        let token = CancelToken::new();
        self.tokens
            .lock()
            .expect("cancel registry lock poisoned")
            .insert((transfer_key, request_key), token.clone());
        token
    }

    fn cancel(&self, transfer_key: i64, request_key: i64) {
        let maybe = self
            .tokens
            .lock()
            .expect("cancel registry lock poisoned")
            .get(&(transfer_key, request_key))
            .cloned();
        if let Some(tok) = maybe {
            tok.cancel();
        }
    }

    fn remove(&self, transfer_key: i64, request_key: i64) {
        self.tokens
            .lock()
            .expect("cancel registry lock poisoned")
            .remove(&(transfer_key, request_key));
    }
}

/// Returns `true` when `pattern` asks `FETCH_PLACEHOLDERS` to enumerate the whole directory.
#[inline]
pub(crate) fn is_full_dir_pattern(pattern: &str) -> bool {
    pattern.is_empty() || pattern == "*" || pattern == "*.*"
}

/// Simple wildcard matcher for `FETCH_PLACEHOLDERS` patterns (`*`, `?`, Unicode case-insensitive).
pub(crate) fn matches_cf_pattern(pattern: &str, name: &str) -> bool {
    if is_full_dir_pattern(pattern) {
        return true;
    }
    let p: Vec<char> = pattern.to_lowercase().chars().collect();
    let n: Vec<char> = name.to_lowercase().chars().collect();
    let (mut pi, mut ni) = (0usize, 0usize);
    let (mut star, mut match_ni) = (None::<usize>, 0usize);
    while ni < n.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == n[ni]) {
            pi += 1;
            ni += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            match_ni = ni;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            match_ni += 1;
            ni = match_ni;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Returns `true` when `provider_name` refers to the default TeleMount production provider.
pub(crate) fn is_default_telemount_provider(provider_name: &str) -> bool {
    crate::sidebar::clean_provider_name(provider_name)
        .eq_ignore_ascii_case(crate::sidebar::TELEMOUNT_DISPLAY_NAME)
}

/// Normalizes a Windows folder path for case-insensitive relocation comparisons.
pub(crate) fn normalize_win_path_for_cmp(raw: &str) -> String {
    crate::sidebar::strip_extended_win32_prefix(Path::new(raw)).to_lowercase()
}

/// Returns `true` when a raw WinRT/Win32 `HRESULT` means the requested sync root ID or path was not found
/// (`ERROR_NOT_FOUND` `0x80070490`, `ERROR_FILE_NOT_FOUND` `0x80070002`, `ERROR_PATH_NOT_FOUND` `0x80070003`).
pub(crate) fn is_winrt_not_found_hresult(hr: u32) -> bool {
    matches!(hr, 0x8007_0490 | 0x8007_0002 | 0x8007_0003)
}

/// Returns `true` when a raw `CfUnregisterSyncRoot` `HRESULT` indicates the directory is already
/// unregistered or not a Cloud Filter sync root (`ERROR_NOT_A_CLOUD_FILE` `0x80070178`,
/// `ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT` `0x80070186`, `ERROR_NOT_FOUND` `0x80070490`,
/// `ERROR_FILE_NOT_FOUND` `0x80070002`, `ERROR_PATH_NOT_FOUND` `0x80070003`).
pub(crate) fn is_cf_not_sync_root_hresult(hr: u32) -> bool {
    matches!(
        hr,
        0x8007_0178 | 0x8007_0186 | 0x8007_0490 | 0x8007_0002 | 0x8007_0003
    )
}

#[cfg(windows)]
fn cf_register_sync_root_raw(config: &SyncRootConfig) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::{
        CF_HARDLINK_POLICY_NONE, CF_HYDRATION_POLICY,
        CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED,
        CF_HYDRATION_POLICY_MODIFIER_STREAMING_ALLOWED, CF_HYDRATION_POLICY_PARTIAL,
        CF_INSYNC_POLICY_PRESERVE_INSYNC_FOR_SYNC_ENGINE, CF_INSYNC_POLICY_TRACK_ALL,
        CF_PLACEHOLDER_MANAGEMENT_POLICY_DEFAULT, CF_POPULATION_POLICY, CF_POPULATION_POLICY_FULL,
        CF_POPULATION_POLICY_MODIFIER_NONE,
        CF_REGISTER_FLAG_DISABLE_ON_DEMAND_POPULATION_ON_ROOT,
        CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT, CF_REGISTER_FLAG_UPDATE, CF_SYNC_POLICIES,
        CF_SYNC_REGISTRATION, CfRegisterSyncRoot,
    };
    use windows::core::PCWSTR;

    let plain_root = crate::sidebar::strip_extended_win32_prefix(&config.sync_root);
    let root_w = to_wide_null(&plain_root);
    let clean_name = crate::sidebar::clean_provider_name(&config.provider_name);
    let name_w = to_wide_null(&clean_name);
    let version = if config.provider_version.trim().is_empty() {
        env!("CARGO_PKG_VERSION")
    } else {
        config.provider_version.trim()
    };
    let ver_w = to_wide_null(version);
    let sync_root_id = config.provider_id;

    let registration = CF_SYNC_REGISTRATION {
        StructSize: size_of::<CF_SYNC_REGISTRATION>() as u32,
        ProviderName: PCWSTR::from_raw(name_w.as_ptr()),
        ProviderVersion: PCWSTR::from_raw(ver_w.as_ptr()),
        SyncRootIdentity: sync_root_id.as_ptr().cast(),
        SyncRootIdentityLength: sync_root_id.len() as u32,
        FileIdentity: std::ptr::null(),
        FileIdentityLength: 0,
        ProviderId: guid_from_le_bytes(config.provider_id),
    };

    let policies = CF_SYNC_POLICIES {
        StructSize: size_of::<CF_SYNC_POLICIES>() as u32,
        Hydration: CF_HYDRATION_POLICY {
            Primary: CF_HYDRATION_POLICY_PARTIAL,
            Modifier: CF_HYDRATION_POLICY_MODIFIER_STREAMING_ALLOWED
                | CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED,
        },
        Population: CF_POPULATION_POLICY {
            Primary: CF_POPULATION_POLICY_FULL,
            Modifier: CF_POPULATION_POLICY_MODIFIER_NONE,
        },
        InSync: CF_INSYNC_POLICY_TRACK_ALL | CF_INSYNC_POLICY_PRESERVE_INSYNC_FOR_SYNC_ENGINE,
        HardLink: CF_HARDLINK_POLICY_NONE,
        PlaceholderManagement: CF_PLACEHOLDER_MANAGEMENT_POLICY_DEFAULT,
    };

    unsafe {
        CfRegisterSyncRoot(
            PCWSTR::from_raw(root_w.as_ptr()),
            &registration,
            &policies,
            CF_REGISTER_FLAG_UPDATE
                | CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT
                | CF_REGISTER_FLAG_DISABLE_ON_DEMAND_POPULATION_ON_ROOT,
        )
    }
    .map_err(|e| {
        TmError::SyncRoot(format!(
            "CfRegisterSyncRoot('{}') failed: {e}",
            config.sync_root.display()
        ))
    })
}

#[cfg(windows)]
fn cf_unregister_sync_root_idempotent(sync_root: &Path) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::CfUnregisterSyncRoot;
    use windows::core::PCWSTR;

    if sync_root.as_os_str().is_empty() {
        return Ok(());
    }
    let plain_root = crate::sidebar::strip_extended_win32_prefix(sync_root);
    let root_w = to_wide_null(&plain_root);
    match unsafe { CfUnregisterSyncRoot(PCWSTR::from_raw(root_w.as_ptr())) } {
        Ok(()) => Ok(()),
        Err(err) if is_cf_not_sync_root_hresult(err.code().0 as u32) => Ok(()),
        Err(err) => Err(TmError::SyncRoot(format!(
            "CfUnregisterSyncRoot('{}') failed: {err}",
            sync_root.display()
        ))),
    }
}

#[cfg(windows)]
fn try_register_sync_root_winrt(config: &SyncRootConfig) -> std::result::Result<(), String> {
    use windows::Security::Cryptography::CryptographicBuffer;
    use windows::Storage::Provider::{
        StorageProviderHardlinkPolicy, StorageProviderHydrationPolicy,
        StorageProviderHydrationPolicyModifier, StorageProviderInSyncPolicy,
        StorageProviderPopulationPolicy, StorageProviderProtectionMode,
        StorageProviderSyncRootInfo, StorageProviderSyncRootManager,
    };
    use windows::Storage::{IStorageItem, StorageFolder};
    use windows::core::{HSTRING, Interface};

    let supported = StorageProviderSyncRootManager::IsSupported()
        .map_err(|e| format!("StorageProviderSyncRootManager::IsSupported failed: {e}"))?;
    if !supported {
        return Err("StorageProviderSyncRootManager::IsSupported returned false".to_string());
    }

    let clean_provider = crate::sidebar::clean_provider_name(&config.provider_name);
    let winrt_id = crate::sidebar::winrt_sync_root_id(&clean_provider);
    let winrt_id_h = HSTRING::from(&winrt_id);
    let plain_path = crate::sidebar::strip_extended_win32_prefix(&config.sync_root);

    // If this WinRT ID is currently registered on a different folder (e.g. relocation),
    // unregister it first so `cldflt` does not keep a stale sync root on the old folder.
    if let Ok(existing_info) = StorageProviderSyncRootManager::GetSyncRootInformationForId(&winrt_id_h)
    {
        let existing_path = existing_info
            .Path()
            .and_then(|folder| folder.cast::<IStorageItem>())
            .and_then(|item| item.Path())
            .map(|p| p.to_string())
            .ok();
        let is_same_folder = existing_path.as_deref().is_some_and(|p| {
            normalize_win_path_for_cmp(p) == normalize_win_path_for_cmp(&plain_path)
        });
        if !is_same_folder {
            tracing::info!(
                id = %winrt_id,
                old_path = ?existing_path,
                new_path = %plain_path,
                "unregistering previous WinRT sync root before registering new folder"
            );
            if let Err(err) = StorageProviderSyncRootManager::Unregister(&winrt_id_h)
                && !is_winrt_not_found_hresult(err.code().0 as u32)
            {
                tracing::warn!(
                    id = %winrt_id,
                    error = %err,
                    "pre-relocation StorageProviderSyncRootManager::Unregister failed"
                );
            }
            if let Some(old_p) = existing_path.filter(|s| !s.is_empty()) {
                let _ = cf_unregister_sync_root_idempotent(Path::new(&old_p));
            }
        }
    }

    let folder = StorageFolder::GetFolderFromPathAsync(&HSTRING::from(&plain_path))
        .map_err(|e| format!("StorageFolder::GetFolderFromPathAsync('{plain_path}') failed: {e}"))?
        .join()
        .map_err(|e| format!("StorageFolder::GetFolderFromPathAsync('{plain_path}').join failed: {e}"))?;

    let current_exe = std::env::current_exe().ok();
    let icon_spec = crate::sidebar::format_winrt_icon_spec(None, current_exe.as_deref());
    let version = if config.provider_version.trim().is_empty() {
        env!("CARGO_PKG_VERSION")
    } else {
        config.provider_version.trim()
    };

    let info = StorageProviderSyncRootInfo::new()
        .map_err(|e| format!("StorageProviderSyncRootInfo::new failed: {e}"))?;
    info.SetId(&winrt_id_h)
        .map_err(|e| format!("SetId('{winrt_id}') failed: {e}"))?;
    info.SetPath(&folder)
        .map_err(|e| format!("SetPath('{plain_path}') failed: {e}"))?;
    info.SetDisplayNameResource(&HSTRING::from(&clean_provider))
        .map_err(|e| format!("SetDisplayNameResource failed: {e}"))?;
    info.SetIconResource(&HSTRING::from(&icon_spec))
        .map_err(|e| format!("SetIconResource('{icon_spec}') failed: {e}"))?;
    info.SetHydrationPolicy(StorageProviderHydrationPolicy::Partial)
        .map_err(|e| format!("SetHydrationPolicy failed: {e}"))?;
    info.SetHydrationPolicyModifier(
        StorageProviderHydrationPolicyModifier::StreamingAllowed
            | StorageProviderHydrationPolicyModifier::AutoDehydrationAllowed,
    )
    .map_err(|e| format!("SetHydrationPolicyModifier failed: {e}"))?;
    info.SetPopulationPolicy(StorageProviderPopulationPolicy::Full)
        .map_err(|e| format!("SetPopulationPolicy failed: {e}"))?;
    info.SetInSyncPolicy(
        StorageProviderInSyncPolicy::FileCreationTime
            | StorageProviderInSyncPolicy::FileReadOnlyAttribute
            | StorageProviderInSyncPolicy::FileHiddenAttribute
            | StorageProviderInSyncPolicy::FileSystemAttribute
            | StorageProviderInSyncPolicy::DirectoryCreationTime
            | StorageProviderInSyncPolicy::DirectoryReadOnlyAttribute
            | StorageProviderInSyncPolicy::DirectoryHiddenAttribute
            | StorageProviderInSyncPolicy::DirectorySystemAttribute
            | StorageProviderInSyncPolicy::FileLastWriteTime
            | StorageProviderInSyncPolicy::DirectoryLastWriteTime
            | StorageProviderInSyncPolicy::PreserveInsyncForSyncEngine,
    )
    .map_err(|e| format!("SetInSyncPolicy failed: {e}"))?;
    info.SetHardlinkPolicy(StorageProviderHardlinkPolicy::None)
        .map_err(|e| format!("SetHardlinkPolicy failed: {e}"))?;
    info.SetAllowPinning(true)
        .map_err(|e| format!("SetAllowPinning failed: {e}"))?;
    info.SetShowSiblingsAsGroup(false)
        .map_err(|e| format!("SetShowSiblingsAsGroup failed: {e}"))?;
    info.SetVersion(&HSTRING::from(version))
        .map_err(|e| format!("SetVersion failed: {e}"))?;
    info.SetProtectionMode(StorageProviderProtectionMode::Personal)
        .map_err(|e| format!("SetProtectionMode failed: {e}"))?;
    let context_buf = CryptographicBuffer::CreateFromByteArray(&config.provider_id)
        .map_err(|e| format!("CryptographicBuffer::CreateFromByteArray failed: {e}"))?;
    info.SetContext(&context_buf)
        .map_err(|e| format!("SetContext failed: {e}"))?;
    info.SetProviderId(guid_from_le_bytes(config.provider_id))
        .map_err(|e| format!("SetProviderId failed: {e}"))?;

    StorageProviderSyncRootManager::Register(&info)
        .map_err(|e| format!("StorageProviderSyncRootManager::Register('{winrt_id}') failed: {e}"))?;

    Ok(())
}

/// Registers `config.sync_root` with Windows Explorer Cloud Storage Provider (`StorageProviderSyncRootManager`)
/// and Cloud Filter API after verifying NTFS volume backing.
///
/// Using unpackaged WinRT `StorageProviderSyncRootManager::Register` writes the brokered `HKLM`
/// `SyncRootManager` registration and Explorer Navigation Pane entry without requiring elevation,
/// enabling native Cloud Status icons and "Always keep on this device" / "Free up space" menus.
/// Falls back to raw `CfRegisterSyncRoot` + manual `HKCU` sidebar only if WinRT is unsupported or fails.
#[cfg(windows)]
pub fn register_sync_root(config: &SyncRootConfig) -> Result<()> {
    crate::drives::validate_ntfs_path(&config.sync_root)?;
    std::fs::create_dir_all(to_extended_win32_path(&config.sync_root))?;

    match try_register_sync_root_winrt(config) {
        Ok(()) => {
            // Preserve root `InSync=1` with on-demand population disabled while keeping
            // WinRT `StorageProviderSyncRootManager` registration intact.
            if let Err(err) = cf_register_sync_root_raw(config) {
                tracing::warn!(
                    sync_root = %config.sync_root.display(),
                    error = %err,
                    "post-WinRT CfRegisterSyncRoot root flag update failed; continuing with WinRT registration"
                );
            }

            // Clean up legacy manual HKCU sidebar & HKCU SyncRootManager entries so Explorer
            // shows exactly one Navigation Pane entry (no duplicates).
            let legacy_srm_id = crate::sidebar::sync_root_manager_provider_id(
                &config.provider_name,
                config.provider_id,
            );
            let _ = crate::sidebar::unregister_sync_root_manager(&legacy_srm_id);
            if is_default_telemount_provider(&config.provider_name) {
                let _ = crate::sidebar::unregister_explorer_sidebar();
                let _ = crate::sidebar::unregister_sync_root_manager(
                    crate::sidebar::TELEMOUNT_SYNC_ROOT_ID,
                );
            }
            crate::sidebar::notify_explorer_shell();
            Ok(())
        }
        Err(winrt_err) => {
            tracing::warn!(
                sync_root = %config.sync_root.display(),
                error = %winrt_err,
                "WinRT StorageProviderSyncRootManager registration failed; falling back to CfRegisterSyncRoot + manual sidebar"
            );
            cf_register_sync_root_raw(config)?;
            let srm_id = crate::sidebar::sync_root_manager_provider_id(
                &config.provider_name,
                config.provider_id,
            );
            if let Err(err) = crate::sidebar::register_sync_root_manager(
                &srm_id,
                &config.provider_name,
                &config.sync_root,
                None,
            ) {
                tracing::warn!(error = %err, "SyncRootManager HKCU fallback registration skipped");
            }
            if is_default_telemount_provider(&config.provider_name)
                && let Err(err) =
                    crate::sidebar::register_explorer_sidebar(&config.sync_root, None)
            {
                tracing::warn!(error = %err, "manual HKCU Explorer sidebar fallback skipped");
            }
            Ok(())
        }
    }
}

/// Unregisters a previously registered Cloud Filter Sync Root for `provider_name` across both WinRT
/// `StorageProviderSyncRootManager` and `CfUnregisterSyncRoot` (idempotent).
#[cfg(windows)]
pub fn unregister_sync_root_for_provider(provider_name: &str, sync_root: &Path) -> Result<()> {
    use windows::Storage::Provider::StorageProviderSyncRootManager;
    use windows::Storage::StorageFolder;
    use windows::core::HSTRING;

    let clean_provider = crate::sidebar::clean_provider_name(provider_name);
    let winrt_id = crate::sidebar::winrt_sync_root_id(&clean_provider);
    let winrt_id_h = HSTRING::from(&winrt_id);

    if let Err(err) = StorageProviderSyncRootManager::Unregister(&winrt_id_h)
        && !is_winrt_not_found_hresult(err.code().0 as u32)
    {
        tracing::warn!(
            id = %winrt_id,
            error = %err,
            "StorageProviderSyncRootManager::Unregister returned error"
        );
    }

    if !sync_root.as_os_str().is_empty() {
        let plain_path = crate::sidebar::strip_extended_win32_prefix(sync_root);
        if !plain_path.is_empty()
            && Path::new(&plain_path).exists()
            && let Ok(op) = StorageFolder::GetFolderFromPathAsync(&HSTRING::from(&plain_path))
            && let Ok(folder) = op.join()
            && let Ok(folder_info) =
                StorageProviderSyncRootManager::GetSyncRootInformationForFolder(&folder)
            && let Ok(found_id) = folder_info.Id()
        {
            let found_id_str = found_id.to_string();
            let prefix = format!("{clean_provider}!").to_lowercase();
            if found_id_str != winrt_id
                && found_id_str.to_lowercase().starts_with(&prefix)
                && let Err(err) = StorageProviderSyncRootManager::Unregister(&found_id)
                && !is_winrt_not_found_hresult(err.code().0 as u32)
            {
                tracing::warn!(
                    id = %found_id_str,
                    error = %err,
                    "StorageProviderSyncRootManager::Unregister(folder id) returned error"
                );
            }
        }
    }

    cf_unregister_sync_root_idempotent(sync_root)?;

    if is_default_telemount_provider(&clean_provider) {
        let _ = crate::sidebar::unregister_explorer_sidebar();
        let _ = crate::sidebar::unregister_sync_root_manager(crate::sidebar::TELEMOUNT_SYNC_ROOT_ID);
    }
    crate::sidebar::notify_explorer_shell();
    Ok(())
}

/// Unregisters TeleMount's Cloud Filter Sync Root and cleans up both WinRT and legacy `HKCU` entries.
#[cfg(windows)]
pub fn unregister_sync_root(sync_root: &Path) -> Result<()> {
    unregister_sync_root_for_provider(crate::sidebar::TELEMOUNT_DISPLAY_NAME, sync_root)
}

#[cfg(windows)]
struct CallbackCtx {
    sync_root: PathBuf,
    backend: Arc<dyn CfBackendPort>,
    read_cache: Arc<ReadAheadCache>,
    echo: Arc<EchoSuppressor>,
    ignore: Arc<IgnoreMatcher>,
    cancels: Arc<CancelRegistry>,
    pin_states: Arc<Mutex<HashMap<NodeId, bool>>>,
    rt: Handle,
}

/// Live handle owning an active `CfConnectSyncRoot` session, read-ahead cache, watcher, and LRU manager.
pub struct SyncRootHandle {
    sync_root: PathBuf,
    read_cache: Arc<ReadAheadCache>,
    echo: Arc<EchoSuppressor>,
    ignore: Arc<IgnoreMatcher>,
    space_manager: Arc<SpaceManager>,
    rt: Handle,
    watcher: Option<SyncRootWatcher>,
    #[cfg(windows)]
    connection_key: Option<windows::Win32::Storage::CloudFilters::CF_CONNECTION_KEY>,
    #[cfg(windows)]
    ctx_ptr: *mut CallbackCtx,
}

// `ctx_ptr` is only freed during `disconnect()` / `Drop` after `CfDisconnectSyncRoot` finishes.
unsafe impl Send for SyncRootHandle {}
unsafe impl Sync for SyncRootHandle {}

impl SyncRootHandle {
    /// Connects to a registered Sync Root, registers all Cloud Filter callbacks, and starts the dirty watcher.
    #[cfg(windows)]
    pub fn connect(
        config: &SyncRootConfig,
        backend: Arc<dyn CfBackendPort>,
        rt: Handle,
    ) -> Result<Self> {
        use windows::Win32::Storage::CloudFilters::{
            CF_CALLBACK_REGISTRATION, CF_CALLBACK_TYPE_CANCEL_FETCH_DATA,
            CF_CALLBACK_TYPE_FETCH_DATA, CF_CALLBACK_TYPE_FETCH_PLACEHOLDERS,
            CF_CALLBACK_TYPE_NONE, CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE,
            CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE_COMPLETION, CF_CALLBACK_TYPE_NOTIFY_DELETE,
            CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION, CF_CALLBACK_TYPE_NOTIFY_RENAME,
            CF_CONNECT_FLAG_BLOCK_SELF_IMPLICIT_HYDRATION,
            CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH, CfConnectSyncRoot,
        };
        use windows::core::PCWSTR;

        crate::drives::validate_ntfs_path(&config.sync_root)?;
        std::fs::create_dir_all(to_extended_win32_path(&config.sync_root))?;

        let echo = Arc::new(EchoSuppressor::new());
        let ignore = Arc::new(IgnoreMatcher::default_trash());
        let effective_read_ahead = config.effective_read_ahead_bytes();
        let effective_ram_cache = config.ram_cache_bytes.max(effective_read_ahead);
        let read_cache = Arc::new(ReadAheadCache::with_limits(
            Arc::clone(&backend),
            effective_ram_cache,
            effective_read_ahead as u64,
        ));
        let space_manager = Arc::new(SpaceManager::new(
            config.sync_root.clone(),
            config.cache_limit_bytes,
            Arc::clone(&backend),
            Arc::clone(&echo),
        ));
        let cancels = Arc::new(CancelRegistry::default());
        let pin_states = Arc::new(Mutex::new(HashMap::new()));

        let ctx_box = Box::new(CallbackCtx {
            sync_root: config.sync_root.clone(),
            backend: Arc::clone(&backend),
            read_cache: Arc::clone(&read_cache),
            echo: Arc::clone(&echo),
            ignore: Arc::clone(&ignore),
            cancels,
            pin_states: Arc::clone(&pin_states),
            rt: rt.clone(),
        });
        let ctx_ptr = Box::into_raw(ctx_box);

        let callbacks = [
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_FETCH_DATA,
                Callback: Some(cf_cb_fetch_data),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_CANCEL_FETCH_DATA,
                Callback: Some(cf_cb_cancel_fetch_data),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_FETCH_PLACEHOLDERS,
                Callback: Some(cf_cb_fetch_placeholders),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NOTIFY_DELETE,
                Callback: Some(cf_cb_notify_delete),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NOTIFY_RENAME,
                Callback: Some(cf_cb_notify_rename),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION,
                Callback: Some(cf_cb_notify_file_close_completion),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE,
                Callback: Some(cf_cb_notify_dehydrate),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE_COMPLETION,
                Callback: Some(cf_cb_notify_dehydrate_completion),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NONE,
                Callback: None,
            },
        ];

        let plain_root = crate::sidebar::strip_extended_win32_prefix(&config.sync_root);
        let root_w = to_wide_null(&plain_root);
        let connection_key = match unsafe {
            CfConnectSyncRoot(
                PCWSTR::from_raw(root_w.as_ptr()),
                callbacks.as_ptr(),
                Some(ctx_ptr.cast()),
                CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH
                    | CF_CONNECT_FLAG_BLOCK_SELF_IMPLICIT_HYDRATION,
            )
        } {
            Ok(key) => key,
            Err(err) => {
                // Safe: CfConnectSyncRoot failed, so no callbacks hold ctx_ptr.
                unsafe { drop(Box::from_raw(ctx_ptr)) };
                return Err(TmError::SyncRoot(format!(
                    "CfConnectSyncRoot('{}') failed: {err}",
                    config.sync_root.display()
                )));
            }
        };

        let watcher = match SyncRootWatcher::start_with_pin_context(
            config.sync_root.clone(),
            Some(config.debounce_ms),
            Arc::clone(&ignore),
            Arc::clone(&echo),
            backend,
            rt.clone(),
            None,
            pin_states,
            Some(Arc::clone(&read_cache)),
        ) {
            Ok(w) => w,
            Err(err) => {
                // Only free `ctx_ptr` once `CfDisconnectSyncRoot` succeeds; otherwise leak to avoid UAF.
                if let Err(disc_err) =
                    unsafe { windows::Win32::Storage::CloudFilters::CfDisconnectSyncRoot(connection_key) }
                {
                    tracing::error!(
                        error = %disc_err,
                        "CfDisconnectSyncRoot failed after watcher start error; leaking CallbackCtx to prevent UAF"
                    );
                } else {
                    unsafe { drop(Box::from_raw(ctx_ptr)) };
                }
                return Err(err);
            }
        };

        Ok(Self {
            sync_root: config.sync_root.clone(),
            read_cache,
            echo,
            ignore,
            space_manager,
            rt,
            watcher: Some(watcher),
            connection_key: Some(connection_key),
            ctx_ptr,
        })
    }

    #[cfg(not(windows))]
    pub fn connect(
        _config: &SyncRootConfig,
        _backend: Arc<dyn CfBackendPort>,
        _rt: Handle,
    ) -> Result<Self> {
        Err(TmError::Configuration(
            "CfConnectSyncRoot requires Windows".into(),
        ))
    }

    /// Returns the Sync Root filesystem path.
    pub fn sync_root(&self) -> &Path {
        &self.sync_root
    }

    /// Returns the shared 32 MiB read-ahead cache.
    pub fn read_cache(&self) -> &Arc<ReadAheadCache> {
        &self.read_cache
    }

    /// Returns the shared echo-suppression guard registry.
    pub fn echo_suppressor(&self) -> &Arc<EchoSuppressor> {
        &self.echo
    }

    /// Returns the shared LRU space manager.
    pub fn space_manager(&self) -> &Arc<SpaceManager> {
        &self.space_manager
    }

    /// Dynamically updates the read-ahead prefetch window (takes effect immediately).
    pub fn set_read_ahead_bytes(&self, bytes: usize) {
        self.read_cache.set_read_ahead_bytes(bytes);
    }

    /// Returns the active read-ahead prefetch window in bytes.
    pub fn read_ahead_bytes(&self) -> usize {
        self.read_cache.prefetch_bytes() as usize
    }

    /// Dynamically updates the local disk cache limit in bytes.
    pub fn set_cache_limit_bytes(&self, limit_bytes: u64) {
        self.space_manager.set_cache_limit_bytes(limit_bytes);
    }

    /// Bounded walk of the Sync Root returning non-ignored, non-echo-suppressed files and
    /// directories on disk that are NOT `InSync` placeholders (dirs shallowest-first, then files).
    pub fn scan_dirty_local_entries(&self) -> Vec<DirtyLocalEntry> {
        scan_dirty_local_entries_at(
            &self.sync_root,
            &self.ignore,
            &self.echo,
            crate::watcher::MAX_RESCAN_ENTRIES,
        )
    }

    fn suppress_and_create_parent_dirs(&self, abs: &Path) -> Result<Vec<EchoGuard>> {
        let Some(parent) = abs.parent() else {
            return Ok(Vec::new());
        };
        let mut to_suppress = Vec::new();
        let mut cur = parent.to_path_buf();
        while let Some(rel) = crate::watcher::normalize_sync_root_rel_path(&self.sync_root, &cur) {
            let existed = to_extended_win32_path(&cur).exists();
            to_suppress.push(rel);
            if existed {
                break;
            }
            if !cur.pop() {
                break;
            }
        }
        let mut guards = Vec::with_capacity(to_suppress.len());
        for rel in to_suppress {
            guards.push(self.echo.suppress(&rel, DEFAULT_ECHO_GRACE));
        }
        std::fs::create_dir_all(to_extended_win32_path(parent))?;
        Ok(guards)
    }

    /// Creates, converts, or updates a placeholder from remote catalog metadata (echo-suppressed).
    ///
    /// - Never truncates or overwrites existing local files that are not `CF_PLACEHOLDER_STATE_IN_SYNC`.
    /// - Passes `CF_UPDATE_FLAG_VERIFY_IN_SYNC` on updates to close TOCTOU races with concurrent edits.
    /// - When `dehydrate_if_synced == true`:
    ///   - Unpinned `IN_SYNC` files are updated+dehydrated under an exclusive oplock (failing with an
    ///     error rather than marking stale bytes `IN_SYNC` if locked).
    ///   - Pinned `IN_SYNC` files are temporarily unpinned, updated+dehydrated, re-pinned, and
    ///     scheduled for background re-hydration (`hydrate_placeholder_at`).
    #[cfg(windows)]
    pub fn upsert_remote_placeholder(
        &self,
        rel_path: &str,
        entry: &RemoteNodeEntry,
        dehydrate_if_synced: bool,
    ) -> Result<()> {
        use crate::identity::{PlaceholderIdentity, filetime_from_unix_ms};
        use windows::Win32::Foundation::ERROR_CLOUD_FILE_NOT_IN_SYNC;
        use windows::Win32::Storage::CloudFilters::{
            CF_CONVERT_FLAG_MARK_IN_SYNC, CF_FS_METADATA, CF_PIN_STATE_PINNED,
            CF_PIN_STATE_UNSPECIFIED, CF_PLACEHOLDER_CREATE_FLAG_DISABLE_ON_DEMAND_POPULATION,
            CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC, CF_PLACEHOLDER_CREATE_INFO,
            CF_PLACEHOLDER_STATE_IN_SYNC, CF_PLACEHOLDER_STATE_PLACEHOLDER, CF_SET_PIN_FLAG_NONE,
            CF_UPDATE_FLAG_DEHYDRATE, CF_UPDATE_FLAG_DISABLE_ON_DEMAND_POPULATION,
            CF_UPDATE_FLAG_MARK_IN_SYNC, CF_UPDATE_FLAG_VERIFY_IN_SYNC, CfConvertToPlaceholder,
            CfCreatePlaceholders, CfGetPlaceholderStateFromAttributeTag, CfSetPinState,
            CfUpdatePlaceholder,
        };
        use windows::Win32::Storage::FileSystem::{
            FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_PINNED,
            FILE_BASIC_INFO,
        };
        use windows::core::PCWSTR;

        // Suppress only the exact path (never descendants) so sibling/child local edits are not dropped.
        let _guard = self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE);
        self.read_cache.invalidate_node(entry.node_id);

        let abs = safe_join_rel_path(&self.sync_root, rel_path)?;
        let parent = abs
            .parent()
            .ok_or_else(|| TmError::InvalidPath(format!("missing parent for '{rel_path}'")))?;
        let file_name = abs
            .file_name()
            .ok_or_else(|| TmError::InvalidPath(format!("missing filename for '{rel_path}'")))?
            .to_string_lossy()
            .into_owned();
        let _parent_guards = self.suppress_and_create_parent_dirs(&abs)?;

        let id_bytes = PlaceholderIdentity::new(entry.node_id, entry.is_dir).encode();
        let fs_meta = CF_FS_METADATA {
            BasicInfo: FILE_BASIC_INFO {
                CreationTime: filetime_from_unix_ms(entry.created_ms),
                LastAccessTime: filetime_from_unix_ms(entry.mtime_ms),
                LastWriteTime: filetime_from_unix_ms(entry.mtime_ms),
                ChangeTime: filetime_from_unix_ms(entry.mtime_ms),
                FileAttributes: if entry.is_dir {
                    FILE_ATTRIBUTE_DIRECTORY.0
                } else {
                    FILE_ATTRIBUTE_NORMAL.0
                },
            },
            FileSize: if entry.is_dir { 0 } else { entry.size as i64 },
        };

        let abs_ext = to_extended_win32_path(&abs);
        if std::fs::symlink_metadata(&abs_ext).is_err() {
            let parent_w = to_wide_win32_path(parent);
            let name_w = to_wide_null(&file_name);
            let create_flags = if entry.is_dir {
                CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC
                    | CF_PLACEHOLDER_CREATE_FLAG_DISABLE_ON_DEMAND_POPULATION
            } else {
                CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC
            };
            let mut info = [CF_PLACEHOLDER_CREATE_INFO {
                RelativeFileName: PCWSTR::from_raw(name_w.as_ptr()),
                FsMetadata: fs_meta,
                FileIdentity: id_bytes.as_ptr().cast(),
                FileIdentityLength: id_bytes.len() as u32,
                Flags: create_flags,
                Result: windows::Win32::Foundation::S_OK,
                CreateUsn: 0,
            }];
            unsafe {
                CfCreatePlaceholders(
                    PCWSTR::from_raw(parent_w.as_ptr()),
                    &mut info,
                    windows::Win32::Storage::CloudFilters::CF_CREATE_FLAG_NONE,
                    None,
                )
            }
            .map_err(|e| TmError::SyncRoot(format!("CfCreatePlaceholders('{rel_path}') failed: {e}")))?;
            if info[0].Result.is_err() {
                return Err(TmError::SyncRoot(format!(
                    "CfCreatePlaceholders entry '{rel_path}' failed: {:?}",
                    info[0].Result
                )));
            }
            return Ok(());
        }

        if entry.is_dir {
            let handle = open_no_recall_with_write_dac(&abs)?;
            if (handle.attrs & FILE_ATTRIBUTE_DIRECTORY.0) == 0 {
                tracing::warn!(
                    rel_path = %rel_path,
                    "skipping remote directory upsert: local path is an existing file"
                );
                return Ok(());
            }
            let state = unsafe {
                CfGetPlaceholderStateFromAttributeTag(handle.attrs, handle.reparse_tag)
            };
            let res = if state.contains(CF_PLACEHOLDER_STATE_PLACEHOLDER) {
                if !state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
                    return Ok(());
                }
                unsafe {
                    CfUpdatePlaceholder(
                        handle.handle,
                        Some(&fs_meta),
                        Some(id_bytes.as_ptr().cast()),
                        id_bytes.len() as u32,
                        None,
                        CF_UPDATE_FLAG_MARK_IN_SYNC
                            | CF_UPDATE_FLAG_VERIFY_IN_SYNC
                            | CF_UPDATE_FLAG_DISABLE_ON_DEMAND_POPULATION,
                        None,
                        None,
                    )
                }
            } else {
                unsafe {
                    CfConvertToPlaceholder(
                        handle.handle,
                        Some(id_bytes.as_ptr().cast()),
                        id_bytes.len() as u32,
                        CF_CONVERT_FLAG_MARK_IN_SYNC,
                        None,
                        None,
                    )
                }
            };
            drop(handle);
            return match res {
                Ok(()) => Ok(()),
                Err(e) if ((e.code().0 as u32) & 0xFFFF) == ERROR_CLOUD_FILE_NOT_IN_SYNC.0 => {
                    tracing::debug!(rel_path = %rel_path, "directory changed concurrently; skipping update");
                    Ok(())
                }
                Err(e) => Err(TmError::SyncRoot(format!(
                    "upsert directory placeholder '{rel_path}' failed: {e}"
                ))),
            };
        }

        // Existing FILE path.
        if dehydrate_if_synced {
            // Dehydration requires an exclusive oplock handle; never mark stale bytes IN_SYNC if locked.
            let oplock = match open_exclusive_oplock_with_attrs(&abs, true, true) {
                Ok(h) => h,
                Err(OpenOplockError::Missing) => return Ok(()),
                Err(OpenOplockError::Locked) => {
                    tracing::warn!(
                        rel_path = %rel_path,
                        "exclusive oplock unavailable for dehydrating remote update; skipping to avoid stale IN_SYNC bytes"
                    );
                    return Err(TmError::SyncRoot(format!(
                        "exclusive oplock unavailable for dehydrating '{rel_path}'"
                    )));
                }
                Err(OpenOplockError::Other(msg)) => return Err(TmError::SyncRoot(msg)),
            };
            let state = unsafe {
                CfGetPlaceholderStateFromAttributeTag(oplock.attrs(), oplock.reparse_tag())
            };
            // NEVER truncate or overwrite local files that are not IN_SYNC!
            if !state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
                tracing::info!(
                    rel_path = %rel_path,
                    "skipping remote update+dehydrate for local non-IN_SYNC file to preserve local edits"
                );
                return Ok(());
            }
            let pinned = (oplock.attrs() & FILE_ATTRIBUTE_PINNED.0) != 0;
            let update_flags = CF_UPDATE_FLAG_DEHYDRATE
                | CF_UPDATE_FLAG_MARK_IN_SYNC
                | CF_UPDATE_FLAG_VERIFY_IN_SYNC;

            if !pinned {
                let res = unsafe {
                    CfUpdatePlaceholder(
                        oplock.win32_handle(),
                        Some(&fs_meta),
                        Some(id_bytes.as_ptr().cast()),
                        id_bytes.len() as u32,
                        None,
                        update_flags,
                        None,
                        None,
                    )
                };
                drop(oplock);
                self.read_cache.invalidate_node(entry.node_id);
                return match res {
                    Ok(()) => Ok(()),
                    Err(e)
                        if ((e.code().0 as u32) & 0xFFFF) == ERROR_CLOUD_FILE_NOT_IN_SYNC.0 =>
                    {
                        tracing::info!(
                            rel_path = %rel_path,
                            "file became dirty concurrently; skipping remote update+dehydrate"
                        );
                        Ok(())
                    }
                    Err(e) => Err(TmError::SyncRoot(format!(
                        "upsert+dehydrate placeholder '{rel_path}' failed: {e}"
                    ))),
                };
            }

            // Pinned file with remote update: temporarily unpin -> update+dehydrate -> re-pin -> background hydrate.
            unsafe {
                CfSetPinState(
                    oplock.win32_handle(),
                    CF_PIN_STATE_UNSPECIFIED,
                    CF_SET_PIN_FLAG_NONE,
                    None,
                )
            }
            .map_err(|e| {
                TmError::SyncRoot(format!(
                    "temporarily unpinning '{rel_path}' before remote update failed: {e}"
                ))
            })?;

            let update_res = unsafe {
                CfUpdatePlaceholder(
                    oplock.win32_handle(),
                    Some(&fs_meta),
                    Some(id_bytes.as_ptr().cast()),
                    id_bytes.len() as u32,
                    None,
                    update_flags,
                    None,
                    None,
                )
            };

            // Always restore PINNED state before releasing oplock.
            if let Err(repin_err) = unsafe {
                CfSetPinState(
                    oplock.win32_handle(),
                    CF_PIN_STATE_PINNED,
                    CF_SET_PIN_FLAG_NONE,
                    None,
                )
            } {
                tracing::warn!(rel_path = %rel_path, error = %repin_err, "failed to restore PINNED attribute after remote update");
            }
            drop(oplock);
            self.read_cache.invalidate_node(entry.node_id);

            match update_res {
                Ok(()) => {
                    let sync_root = self.sync_root.clone();
                    let rel_owned = rel_path.to_string();
                    let echo = Arc::clone(&self.echo);
                    self.rt.spawn_blocking(move || {
                        let _g = echo.suppress(&rel_owned, DEFAULT_ECHO_GRACE);
                        if let Err(err) = hydrate_placeholder_at(&sync_root, &rel_owned, 0, -1) {
                            tracing::warn!(
                                rel_path = %rel_owned,
                                error = %err,
                                "background re-hydration of pinned file after remote update failed"
                            );
                        }
                    });
                    return Ok(());
                }
                Err(e) if ((e.code().0 as u32) & 0xFFFF) == ERROR_CLOUD_FILE_NOT_IN_SYNC.0 => {
                    tracing::info!(
                        rel_path = %rel_path,
                        "pinned file became dirty concurrently; skipping remote update"
                    );
                    return Ok(());
                }
                Err(e) => {
                    return Err(TmError::SyncRoot(format!(
                        "upsert+dehydrate pinned placeholder '{rel_path}' failed: {e}"
                    )));
                }
            }
        }

        // `dehydrate_if_synced == false`: NEVER touch local files that are not already IN_SYNC!
        let handle = open_no_recall_with_write_dac(&abs)?;
        let state = unsafe {
            CfGetPlaceholderStateFromAttributeTag(handle.attrs, handle.reparse_tag)
        };
        if !state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
            tracing::debug!(
                rel_path = %rel_path,
                "skipping remote placeholder upsert for non-IN_SYNC local file to preserve local edits"
            );
            return Ok(());
        }
        let res = unsafe {
            CfUpdatePlaceholder(
                handle.handle,
                Some(&fs_meta),
                Some(id_bytes.as_ptr().cast()),
                id_bytes.len() as u32,
                None,
                CF_UPDATE_FLAG_MARK_IN_SYNC | CF_UPDATE_FLAG_VERIFY_IN_SYNC,
                None,
                None,
            )
        };
        drop(handle);
        match res {
            Ok(()) => Ok(()),
            Err(e) if ((e.code().0 as u32) & 0xFFFF) == ERROR_CLOUD_FILE_NOT_IN_SYNC.0 => {
                tracing::debug!(
                    rel_path = %rel_path,
                    "file became dirty concurrently during reconcile; preserving local edits"
                );
                Ok(())
            }
            Err(e) => Err(TmError::SyncRoot(format!(
                "upsert placeholder '{rel_path}' failed: {e}"
            ))),
        }
    }

    #[cfg(not(windows))]
    pub fn upsert_remote_placeholder(
        &self,
        _rel_path: &str,
        _entry: &RemoteNodeEntry,
        _dehydrate_if_synced: bool,
    ) -> Result<()> {
        Err(TmError::Configuration("CfApi requires Windows".into()))
    }

    /// Reconciles local placeholders against the expected remote catalog (e.g. after `.tm2db`
    /// restore or activation), using echo suppression so watcher events do not bounce back.
    ///
    /// Existing local files that are not `CF_PLACEHOLDER_STATE_IN_SYNC` are skipped so unuploaded
    /// local edits are never truncated or overwritten. Entries with broken parent chains, cycles,
    /// or invalid path segments are skipped safely.
    pub fn reconcile_catalog_placeholders(&self, expected: &[RemoteNodeEntry]) -> Result<()> {
        let ordered = build_catalog_rel_paths(expected);
        let mut first_err: Option<TmError> = None;
        for (rel_path, entry) in ordered {
            if let Err(err) = self.upsert_remote_placeholder(&rel_path, entry, false) {
                tracing::warn!(
                    rel_path = %rel_path,
                    error = %err,
                    "reconcile_catalog_placeholders entry failed"
                );
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        if let Some(err) = first_err {
            Err(err)
        } else {
            Ok(())
        }
    }

    /// Removes a local placeholder due to a remote deletion (echo-suppressed).
    pub fn remove_remote_placeholder(&self, rel_path: &str, is_dir: bool) -> Result<()> {
        let _ = self.remove_remote_placeholder_if_matches(rel_path, is_dir, None)?;
        Ok(())
    }

    /// Removes a local placeholder due to a remote deletion (echo-suppressed), clearing
    /// `FILE_ATTRIBUTE_READONLY` recursively first.
    ///
    /// When `expected_node_id` is `Some(expected)`, verifies that the on-disk placeholder's
    /// `PlaceholderIdentity.node_id` matches `expected` before unlinking so permanent deletion of a
    /// trashed node can NEVER wipe a newer active file/folder created at the same path.
    /// Returns `Ok(true)` if removed, or `Ok(false)` if absent or skipped due to `node_id` mismatch.
    pub fn remove_remote_placeholder_if_matches(
        &self,
        rel_path: &str,
        is_dir: bool,
        expected_node_id: Option<NodeId>,
    ) -> Result<bool> {
        let _guard = if is_dir {
            self.echo.suppress_dir(rel_path, DEFAULT_ECHO_GRACE)
        } else {
            self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE)
        };
        let abs = safe_join_rel_path(&self.sync_root, rel_path)?;
        let abs_ext = to_extended_win32_path(&abs);
        if std::fs::symlink_metadata(&abs_ext).is_err() {
            return Ok(false);
        }
        if let Some(expected) = expected_node_id {
            #[cfg(windows)]
            {
                let actual = read_placeholder_identity(&abs);
                if !placeholder_identity_matches(actual, expected) {
                    tracing::info!(
                        rel_path = %rel_path,
                        expected = %expected,
                        actual = ?actual.map(|id| id.node_id),
                        "skipping remove_remote_placeholder: on-disk node_id does not match"
                    );
                    return Ok(false);
                }
            }
            self.read_cache.invalidate_node(expected);
        }
        clear_readonly_recursive(&abs);
        if is_dir {
            std::fs::remove_dir_all(&abs_ext)?;
        } else {
            std::fs::remove_file(&abs_ext)?;
        }
        Ok(true)
    }

    /// Renames or moves a local placeholder due to a remote rename/move (echo-suppressed).
    pub fn rename_remote_placeholder(&self, old_rel: &str, new_rel: &str) -> Result<()> {
        let _ = self.rename_remote_placeholder_if_matches(old_rel, new_rel, None)?;
        Ok(())
    }

    /// Renames or moves a local placeholder due to a remote rename/move (echo-suppressed),
    /// optionally verifying `PlaceholderIdentity.node_id == expected_node_id` before moving.
    /// Returns `Ok(true)` if renamed, or `Ok(false)` if absent or skipped due to `node_id` mismatch.
    pub fn rename_remote_placeholder_if_matches(
        &self,
        old_rel: &str,
        new_rel: &str,
        expected_node_id: Option<NodeId>,
    ) -> Result<bool> {
        let old_abs = safe_join_rel_path(&self.sync_root, old_rel)?;
        let new_abs = safe_join_rel_path(&self.sync_root, new_rel)?;
        let old_ext = to_extended_win32_path(&old_abs);
        let new_ext = to_extended_win32_path(&new_abs);
        let is_dir = std::fs::symlink_metadata(&old_ext).is_ok_and(|m| m.is_dir());
        let _old_guard = if is_dir {
            self.echo.suppress_dir(old_rel, DEFAULT_ECHO_GRACE)
        } else {
            self.echo.suppress(old_rel, DEFAULT_ECHO_GRACE)
        };
        let _new_guard = if is_dir {
            self.echo.suppress_dir(new_rel, DEFAULT_ECHO_GRACE)
        } else {
            self.echo.suppress(new_rel, DEFAULT_ECHO_GRACE)
        };
        if std::fs::symlink_metadata(&old_ext).is_err() {
            return Ok(false);
        }
        if let Some(expected) = expected_node_id {
            #[cfg(windows)]
            {
                let actual = read_placeholder_identity(&old_abs);
                if !placeholder_identity_matches(actual, expected) {
                    tracing::info!(
                        old_rel = %old_rel,
                        new_rel = %new_rel,
                        expected = %expected,
                        actual = ?actual.map(|id| id.node_id),
                        "skipping rename_remote_placeholder: on-disk node_id does not match"
                    );
                    return Ok(false);
                }
            }
        }
        let _parent_guards = self.suppress_and_create_parent_dirs(&new_abs)?;
        std::fs::rename(&old_ext, &new_ext)?;
        Ok(true)
    }

    /// Marks an existing file/directory as an `InSync` placeholder (converting first if needed).
    ///
    /// Suppresses ONLY the exact path during the Win32 call with zero trailing grace (never
    /// `suppress_dir`), so copied folders' children, quick renames, and rapid `Ctrl+S` edits
    /// are never dropped.
    #[cfg(windows)]
    pub fn mark_in_sync(&self, rel_path: &str, node_id: NodeId, is_dir: bool) -> Result<()> {
        use crate::identity::PlaceholderIdentity;
        use windows::Win32::Storage::CloudFilters::{
            CF_CONVERT_FLAG_MARK_IN_SYNC, CF_IN_SYNC_STATE_IN_SYNC,
            CF_PLACEHOLDER_STATE_PLACEHOLDER, CF_SET_IN_SYNC_FLAG_NONE, CfConvertToPlaceholder,
            CfGetPlaceholderStateFromAttributeTag, CfSetInSyncState,
        };

        let _guard = self.echo.suppress(rel_path, Duration::ZERO);
        let abs = safe_join_rel_path(&self.sync_root, rel_path)?;
        let handle = open_no_recall_with_write_dac(&abs)?;
        let state = unsafe {
            CfGetPlaceholderStateFromAttributeTag(handle.attrs, handle.reparse_tag)
        };
        let res = if state.contains(CF_PLACEHOLDER_STATE_PLACEHOLDER) {
            unsafe {
                CfSetInSyncState(
                    handle.handle,
                    CF_IN_SYNC_STATE_IN_SYNC,
                    CF_SET_IN_SYNC_FLAG_NONE,
                    None,
                )
            }
        } else {
            let id_bytes = PlaceholderIdentity::new(node_id, is_dir).encode();
            unsafe {
                CfConvertToPlaceholder(
                    handle.handle,
                    Some(id_bytes.as_ptr().cast()),
                    id_bytes.len() as u32,
                    CF_CONVERT_FLAG_MARK_IN_SYNC,
                    None,
                    None,
                )
            }
        };
        drop(handle);
        res.map_err(|e| TmError::SyncRoot(format!("mark_in_sync('{rel_path}') failed: {e}")))
    }

    #[cfg(not(windows))]
    pub fn mark_in_sync(&self, _rel_path: &str, _node_id: NodeId, _is_dir: bool) -> Result<()> {
        Err(TmError::Configuration("CfApi requires Windows".into()))
    }

    /// Sets a placeholder's Windows pin state ("Always keep on this device" vs unpinned).
    #[cfg(windows)]
    pub fn set_pin_state(&self, rel_path: &str, pinned: bool) -> Result<()> {
        use windows::Win32::Storage::CloudFilters::{
            CF_PIN_STATE_PINNED, CF_PIN_STATE_UNPINNED, CF_SET_PIN_FLAG_NONE, CfSetPinState,
        };

        let _guard = self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE);
        let abs = safe_join_rel_path(&self.sync_root, rel_path)?;
        let handle = open_no_recall_for_pin_state(&abs)?;
        let state = if pinned {
            CF_PIN_STATE_PINNED
        } else {
            CF_PIN_STATE_UNPINNED
        };
        let res = unsafe { CfSetPinState(handle.handle, state, CF_SET_PIN_FLAG_NONE, None) };
        drop(handle);
        res.map_err(|e| TmError::SyncRoot(format!("CfSetPinState('{rel_path}') failed: {e}")))
    }

    #[cfg(not(windows))]
    pub fn set_pin_state(&self, _rel_path: &str, _pinned: bool) -> Result<()> {
        Err(TmError::Configuration("CfApi requires Windows".into()))
    }

    /// Explicitly hydrates `[offset, offset + length)` (pass `length = -1` for full file).
    #[cfg(windows)]
    pub fn hydrate_placeholder(&self, rel_path: &str, offset: i64, length: i64) -> Result<()> {
        hydrate_placeholder_at(&self.sync_root, rel_path, offset, length)
    }

    #[cfg(not(windows))]
    pub fn hydrate_placeholder(&self, _rel_path: &str, _offset: i64, _length: i64) -> Result<()> {
        Err(TmError::Configuration("CfApi requires Windows".into()))
    }

    /// Dehydrates a synced, unpinned placeholder back to 0 physical bytes on NTFS using an exclusive oplock handle.
    #[cfg(windows)]
    pub fn dehydrate_placeholder(&self, rel_path: &str) -> Result<()> {
        use windows::Win32::Storage::CloudFilters::{
            CF_DEHYDRATE_FLAG_NONE, CF_PLACEHOLDER_STATE_IN_SYNC, CfDehydratePlaceholder,
            CfGetPlaceholderStateFromAttributeTag,
        };
        use windows::Win32::Storage::FileSystem::FILE_ATTRIBUTE_PINNED;

        let _guard = self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE);
        let abs = safe_join_rel_path(&self.sync_root, rel_path)?;
        let oplock = match open_exclusive_oplock_with_attrs(&abs, false, false) {
            Ok(h) => h,
            Err(OpenOplockError::Missing) => {
                return Err(TmError::NotFound(format!("placeholder '{rel_path}'")));
            }
            Err(OpenOplockError::Locked) => {
                return Err(TmError::SyncRoot(format!(
                    "placeholder '{rel_path}' is currently in use or locked"
                )));
            }
            Err(OpenOplockError::Other(msg)) => return Err(TmError::SyncRoot(msg)),
        };
        let pinned = (oplock.attrs() & FILE_ATTRIBUTE_PINNED.0) != 0;
        let state = unsafe {
            CfGetPlaceholderStateFromAttributeTag(oplock.attrs(), oplock.reparse_tag())
        };
        if pinned {
            return Err(TmError::SyncRoot(format!(
                "cannot dehydrate pinned placeholder '{rel_path}'"
            )));
        }
        if !state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
            return Err(TmError::SyncRoot(format!(
                "cannot dehydrate placeholder '{rel_path}' because it is not in sync"
            )));
        }
        let res = unsafe {
            CfDehydratePlaceholder(
                oplock.win32_handle(),
                0,
                -1,
                CF_DEHYDRATE_FLAG_NONE,
                None,
            )
        };
        drop(oplock);
        res.map_err(|e| {
            TmError::SyncRoot(format!("CfDehydratePlaceholder('{rel_path}') failed: {e}"))
        })
    }

    #[cfg(not(windows))]
    pub fn dehydrate_placeholder(&self, _rel_path: &str) -> Result<()> {
        Err(TmError::Configuration("CfApi requires Windows".into()))
    }

    /// Stops the dirty watcher and disconnects from `cldflt.sys` cleanly.
    ///
    /// Keeps `connection_key` and `ctx_ptr` alive if `CfDisconnectSyncRoot` fails so `Drop`
    /// intentionally leaks `ctx_ptr` instead of causing a use-after-free in `cldflt.sys` callbacks.
    pub fn disconnect(&mut self) -> Result<()> {
        if let Some(mut watcher) = self.watcher.take() {
            watcher.stop();
        }
        #[cfg(windows)]
        {
            if let Some(key) = self.connection_key {
                unsafe { windows::Win32::Storage::CloudFilters::CfDisconnectSyncRoot(key) }
                    .map_err(|e| TmError::SyncRoot(format!("CfDisconnectSyncRoot failed: {e}")))?;
                self.connection_key = None;
            }
            if !self.ctx_ptr.is_null() {
                unsafe { drop(Box::from_raw(self.ctx_ptr)) };
                self.ctx_ptr = std::ptr::null_mut();
            }
        }
        Ok(())
    }
}

impl Drop for SyncRootHandle {
    fn drop(&mut self) {
        if let Err(err) = self.disconnect() {
            tracing::error!(
                error = %err,
                "SyncRootHandle::disconnect failed on drop; retaining CallbackCtx to prevent UAF"
            );
        }
    }
}

#[cfg(not(windows))]
pub fn register_sync_root(_config: &SyncRootConfig) -> Result<()> {
    Err(TmError::Configuration(
        "CfRegisterSyncRoot requires Windows".into(),
    ))
}

#[cfg(not(windows))]
pub fn unregister_sync_root_for_provider(_provider_name: &str, _sync_root: &Path) -> Result<()> {
    Err(TmError::Configuration(
        "CfUnregisterSyncRoot requires Windows".into(),
    ))
}

#[cfg(not(windows))]
pub fn unregister_sync_root(_sync_root: &Path) -> Result<()> {
    Err(TmError::Configuration(
        "CfUnregisterSyncRoot requires Windows".into(),
    ))
}

/// Joins `rel` onto `root`, rejecting traversal (`..`), alternate data streams (`:`), NUL bytes,
/// and absolute/root/prefix components.
pub(crate) fn safe_join_rel_path(root: &Path, rel: &str) -> Result<PathBuf> {
    use std::path::Component;

    if rel.contains('\0') {
        return Err(TmError::InvalidPath(format!(
            "relative path contains NUL byte: '{rel}'"
        )));
    }
    let mut p = root.to_path_buf();
    for seg in rel.replace('\\', "/").split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." || seg.contains(':') {
            return Err(TmError::InvalidPath(format!(
                "invalid segment '{seg}' in relative path '{rel}'"
            )));
        }
        for comp in Path::new(seg).components() {
            match comp {
                Component::Normal(os) => p.push(os),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(TmError::InvalidPath(format!(
                        "disallowed path component in '{rel}'"
                    )));
                }
            }
        }
    }
    Ok(p)
}

/// Resolves relative paths for all valid catalog entries, sorting directories before files and
/// shallowest depth first. Skips orphans, parent cycles, and invalid names.
/// Hydrates `[offset, offset + length)` of a placeholder under `sync_root` without holding a
/// `SyncRootHandle` mutex (safe to call from background tasks).
///
/// Uses `CfOpenFileWithOplock(CF_OPEN_FILE_FLAG_NONE)` (the documented CfApi handle-opening API)
/// rather than `CreateFileW(..., FILE_FLAG_OPEN_NO_RECALL | FILE_FLAG_OPEN_REPARSE_POINT)` because
/// `FILE_FLAG_OPEN_NO_RECALL` suppresses disk hydration on Windows 11 `cldflt.sys`.
#[cfg(windows)]
pub fn hydrate_placeholder_at(
    sync_root: &Path,
    rel_path: &str,
    offset: i64,
    length: i64,
) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::{
        CF_HYDRATE_FLAG_NONE, CF_OPEN_FILE_FLAG_NONE, CfCloseHandle,
        CfGetWin32HandleFromProtectedHandle, CfHydratePlaceholder, CfOpenFileWithOplock,
        CfReferenceProtectedHandle, CfReleaseProtectedHandle,
    };
    use windows::core::PCWSTR;

    let abs = safe_join_rel_path(sync_root, rel_path)?;
    let wide = to_wide_win32_path(&abs);
    let protected =
        unsafe { CfOpenFileWithOplock(PCWSTR::from_raw(wide.as_ptr()), CF_OPEN_FILE_FLAG_NONE) }
            .map_err(|e| {
                TmError::SyncRoot(format!(
                    "CfOpenFileWithOplock('{rel_path}') for hydration failed: {e}"
                ))
            })?;
    if !unsafe { CfReferenceProtectedHandle(protected) } {
        unsafe { CfCloseHandle(protected) };
        return Err(TmError::SyncRoot(format!(
            "CfReferenceProtectedHandle('{rel_path}') failed during hydration"
        )));
    }
    let win32 = unsafe { CfGetWin32HandleFromProtectedHandle(protected) };
    let res = unsafe { CfHydratePlaceholder(win32, offset, length, CF_HYDRATE_FLAG_NONE, None) };
    unsafe {
        CfReleaseProtectedHandle(protected);
        CfCloseHandle(protected);
    }
    res.map_err(|e| TmError::SyncRoot(format!("CfHydratePlaceholder('{rel_path}') failed: {e}")))
}

#[cfg(not(windows))]
pub fn hydrate_placeholder_at(
    _sync_root: &Path,
    _rel_path: &str,
    _offset: i64,
    _length: i64,
) -> Result<()> {
    Err(TmError::Configuration("CfApi requires Windows".into()))
}

/// Bounded walk of `sync_root` finding non-ignored, non-echo-suppressed files and directories on
/// disk that are NOT `InSync` placeholders (directories shallowest-first, then files).
///
/// Safe to invoke from `spawn_blocking` without holding a `SyncRootHandle` lock.
pub fn scan_dirty_local_entries_at(
    sync_root: &Path,
    ignore: &IgnoreMatcher,
    echo: &EchoSuppressor,
    max_entries: usize,
) -> Vec<DirtyLocalEntry> {
    let entries = crate::watcher::collect_subtree_entries_sync(sync_root, max_entries);
    let mut out = Vec::new();
    for (abs, is_dir) in entries {
        let Some(rel_path) = crate::watcher::normalize_sync_root_rel_path(sync_root, &abs) else {
            continue;
        };
        if ignore.is_ignored_str(&rel_path) || echo.is_suppressed(&rel_path) {
            continue;
        }
        if crate::watcher::is_in_sync_placeholder(&abs) {
            continue;
        }
        let abs_ext = to_extended_win32_path(&abs);
        let Ok(meta) = std::fs::symlink_metadata(&abs_ext) else {
            continue;
        };
        let mtime_ms = meta
            .modified()
            .map(crate::identity::unix_ms_from_system_time)
            .unwrap_or(0);
        out.push(DirtyLocalEntry {
            rel_path,
            is_dir,
            size: if is_dir { 0 } else { meta.len() },
            mtime_ms,
        });
    }
    out.sort_by_key(|e| (
        !e.is_dir,
        e.rel_path.matches('/').count(),
        e.rel_path.to_lowercase(),
    ));
    out
}

/// Applies the Windows `\\?\` (or `\\?\UNC\`) extended-length path prefix when `raw.len() >= 248`.
pub(crate) fn to_extended_win32_path_str(raw: &str) -> String {
    if raw.starts_with(r"\\?\") || raw.starts_with(r"\\.\") || raw.len() < 248 {
        return raw.to_string();
    }
    let back = raw.replace('/', "\\");
    if let Some(unc) = back.strip_prefix(r"\\") {
        format!(r"\\?\UNC\{unc}")
    } else if back.len() >= 2
        && back.as_bytes()[0].is_ascii_alphabetic()
        && back.as_bytes()[1] == b':'
    {
        format!(r"\\?\{back}")
    } else {
        raw.to_string()
    }
}

/// Returns `path` with `\\?\` applied on Windows when path length >= 248 chars.
pub(crate) fn to_extended_win32_path(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let raw = path.to_string_lossy();
        let ext = to_extended_win32_path_str(&raw);
        if ext.len() == raw.len() {
            path.to_path_buf()
        } else {
            PathBuf::from(ext)
        }
    }
    #[cfg(not(windows))]
    {
        path.to_path_buf()
    }
}

/// Encodes `path` as a NUL-terminated UTF-16 buffer, applying `\\?\` when length >= 248 chars.
#[cfg(windows)]
pub(crate) fn to_wide_win32_path(path: &Path) -> Vec<u16> {
    let ext = to_extended_win32_path(path);
    to_wide_null(&ext.to_string_lossy())
}

/// Clears `FILE_ATTRIBUTE_READONLY` on `path` (and recursively on descendants if a non-symlink dir)
/// so Windows `remove_file`/`remove_dir_all` can delete read-only entries such as `.git/objects/*`.
pub(crate) fn clear_readonly_recursive(path: &Path) {
    let ext = to_extended_win32_path(path);
    let Ok(meta) = std::fs::symlink_metadata(&ext) else {
        return;
    };
    clear_readonly_single(path);
    if !meta.file_type().is_symlink() && meta.is_dir() {
        let mut stack = vec![path.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let dir_ext = to_extended_win32_path(&dir);
            let Ok(rd) = std::fs::read_dir(&dir_ext) else {
                continue;
            };
            for entry in rd.flatten() {
                let child = dir.join(entry.file_name());
                clear_readonly_single(&child);
                if let Ok(ft) = entry.file_type()
                    && !ft.is_symlink()
                    && ft.is_dir()
                {
                    stack.push(child);
                }
            }
        }
    }
}

#[cfg(windows)]
fn clear_readonly_single(path: &Path) {
    use windows::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_READONLY, FILE_FLAGS_AND_ATTRIBUTES, GetFileAttributesW,
        INVALID_FILE_ATTRIBUTES, SetFileAttributesW,
    };
    use windows::core::PCWSTR;

    let wide = to_wide_win32_path(path);
    let attrs = unsafe { GetFileAttributesW(PCWSTR::from_raw(wide.as_ptr())) };
    if attrs != INVALID_FILE_ATTRIBUTES && (attrs & FILE_ATTRIBUTE_READONLY.0) != 0 {
        let cleared = attrs & !FILE_ATTRIBUTE_READONLY.0;
        let _ = unsafe {
            SetFileAttributesW(
                PCWSTR::from_raw(wide.as_ptr()),
                FILE_FLAGS_AND_ATTRIBUTES(cleared),
            )
        };
    }
}

#[cfg(not(windows))]
fn clear_readonly_single(path: &Path) {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        let mut perms = meta.permissions();
        if perms.readonly() {
            perms.set_readonly(false);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
}

/// Checks whether an on-disk placeholder identity matches `expected_node_id`.
#[inline]
pub(crate) fn placeholder_identity_matches(
    actual: Option<crate::identity::PlaceholderIdentity>,
    expected: NodeId,
) -> bool {
    actual.is_some_and(|id| id.node_id == expected)
}

/// Aligns an error/cancel `(offset, len)` range outward to 4 KiB boundaries, clamped to `file_size`,
/// as required by `CfExecute(CF_OPERATION_TYPE_TRANSFER_DATA)`.
pub(crate) const CF_TRANSFER_ALIGN_BYTES: u64 = 4096;

pub(crate) fn align_cf_error_range(offset: u64, len: u64, file_size: u64) -> (u64, u64) {
    if file_size == 0 || offset >= file_size {
        return (0, 0);
    }
    let aligned_start = offset & !(CF_TRANSFER_ALIGN_BYTES - 1);
    let req_end = if len == 0 {
        offset.saturating_add(CF_TRANSFER_ALIGN_BYTES).min(file_size)
    } else {
        offset.saturating_add(len).min(file_size)
    };
    let aligned_end = req_end
        .div_ceil(CF_TRANSFER_ALIGN_BYTES)
        .saturating_mul(CF_TRANSFER_ALIGN_BYTES)
        .min(file_size);
    (aligned_start, aligned_end.saturating_sub(aligned_start))
}

#[cfg(windows)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct PlaceholderPinInfo {
    pub identity: Option<crate::identity::PlaceholderIdentity>,
    pub is_dir: bool,
    pub is_placeholder: bool,
    pub in_sync: bool,
    pub pinned: bool,
    pub unpinned: bool,
    pub recall_on_data_access: bool,
}

#[cfg(windows)]
pub(crate) fn read_placeholder_pin_info(path: &Path) -> Option<PlaceholderPinInfo> {
    use windows::Win32::Foundation::CloseHandle;
    use windows::Win32::Storage::CloudFilters::{
        CF_PLACEHOLDER_BASIC_INFO, CF_PLACEHOLDER_INFO_BASIC, CF_PLACEHOLDER_STATE_IN_SYNC,
        CF_PLACEHOLDER_STATE_PLACEHOLDER, CfGetPlaceholderInfo,
        CfGetPlaceholderStateFromAttributeTag,
    };
    use windows::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_PINNED,
        FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS, FILE_ATTRIBUTE_TAG_INFO, FILE_ATTRIBUTE_UNPINNED,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        FileAttributeTagInfo, GetFileInformationByHandleEx, OPEN_EXISTING,
    };
    use windows::core::PCWSTR;

    let wide = to_wide_win32_path(path);
    let handle = unsafe {
        CreateFileW(
            PCWSTR::from_raw(wide.as_ptr()),
            FILE_READ_ATTRIBUTES.0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_OPEN_NO_RECALL,
            None,
        )
    }
    .ok()?;

    let mut tag_info = FILE_ATTRIBUTE_TAG_INFO::default();
    let tag_ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileAttributeTagInfo,
            (&mut tag_info as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    }
    .is_ok();
    if !tag_ok {
        unsafe {
            let _ = CloseHandle(handle);
        }
        return None;
    }

    let state = unsafe {
        CfGetPlaceholderStateFromAttributeTag(tag_info.FileAttributes, tag_info.ReparseTag)
    };
    let is_placeholder = state.contains(CF_PLACEHOLDER_STATE_PLACEHOLDER);
    let mut identity = None;
    if is_placeholder {
        // Properly aligned buffer large enough for CF_PLACEHOLDER_BASIC_INFO + 256-byte identity.
        let mut buf = [0u64; 48];
        let buf_bytes = size_of_val(&buf) as u32;
        let mut returned = 0u32;
        if unsafe {
            CfGetPlaceholderInfo(
                handle,
                CF_PLACEHOLDER_INFO_BASIC,
                buf.as_mut_ptr().cast(),
                buf_bytes,
                Some(&mut returned),
            )
        }
        .is_ok()
            && (returned as usize) >= std::mem::offset_of!(CF_PLACEHOLDER_BASIC_INFO, FileIdentity)
        {
            let basic = unsafe { &*(buf.as_ptr().cast::<CF_PLACEHOLDER_BASIC_INFO>()) };
            let id_offset = std::mem::offset_of!(CF_PLACEHOLDER_BASIC_INFO, FileIdentity);
            let id_len = basic.FileIdentityLength as usize;
            let raw_bytes = unsafe {
                std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), returned as usize)
            };
            if id_offset.saturating_add(id_len) <= raw_bytes.len() {
                identity =
                    crate::identity::PlaceholderIdentity::decode(&raw_bytes[id_offset..id_offset + id_len]).ok();
            }
        }
    }

    unsafe {
        let _ = CloseHandle(handle);
    }

    Some(PlaceholderPinInfo {
        identity,
        is_dir: (tag_info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY.0) != 0,
        is_placeholder,
        in_sync: state.contains(CF_PLACEHOLDER_STATE_IN_SYNC),
        pinned: (tag_info.FileAttributes & FILE_ATTRIBUTE_PINNED.0) != 0,
        unpinned: (tag_info.FileAttributes & FILE_ATTRIBUTE_UNPINNED.0) != 0,
        recall_on_data_access: (tag_info.FileAttributes & FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS.0)
            != 0
            || (tag_info.FileAttributes & FILE_ATTRIBUTE_OFFLINE.0) != 0,
    })
}

#[cfg(windows)]
pub(crate) fn read_placeholder_identity(path: &Path) -> Option<crate::identity::PlaceholderIdentity> {
    read_placeholder_pin_info(path).and_then(|info| info.identity)
}

/// Clears `CF_IN_SYNC_STATE_IN_SYNC` on a placeholder (e.g. restored from Windows Recycle Bin)
/// so the watcher and dirty scanner treat it as requiring upload.
#[cfg(windows)]
pub(crate) fn clear_in_sync_state(path: &Path) {
    use windows::Win32::Storage::CloudFilters::{
        CF_IN_SYNC_STATE_NOT_IN_SYNC, CF_PLACEHOLDER_STATE_IN_SYNC, CF_SET_IN_SYNC_FLAG_NONE,
        CfGetPlaceholderStateFromAttributeTag, CfSetInSyncState,
    };

    let Ok(handle) = open_no_recall_with_write_dac(path) else {
        return;
    };
    let state =
        unsafe { CfGetPlaceholderStateFromAttributeTag(handle.attrs, handle.reparse_tag) };
    if state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
        let _ = unsafe {
            CfSetInSyncState(
                handle.handle,
                CF_IN_SYNC_STATE_NOT_IN_SYNC,
                CF_SET_IN_SYNC_FLAG_NONE,
                None,
            )
        };
    }
}

#[cfg(windows)]
fn set_pin_state_unspecified_blocking(
    abs: &Path,
    rel: &str,
    echo: &EchoSuppressor,
    require_unpinned: bool,
) -> bool {
    use windows::Win32::Storage::CloudFilters::{
        CF_PIN_STATE_UNSPECIFIED, CF_SET_PIN_FLAG_NONE, CfSetPinState,
    };
    use windows::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_PINNED, FILE_ATTRIBUTE_UNPINNED};

    let Ok(handle) = open_no_recall_for_pin_state(abs) else {
        return false;
    };
    if require_unpinned
        && ((handle.attrs & FILE_ATTRIBUTE_UNPINNED.0) == 0
            || (handle.attrs & FILE_ATTRIBUTE_PINNED.0) != 0)
    {
        return false;
    }
    let _guard = echo.suppress(rel, DEFAULT_ECHO_GRACE);
    unsafe {
        CfSetPinState(
            handle.handle,
            CF_PIN_STATE_UNSPECIFIED,
            CF_SET_PIN_FLAG_NONE,
            None,
        )
    }
    .is_ok()
}

/// Dehydrates an `IN_SYNC` file placeholder via exclusive oplock and clears `FILE_ATTRIBUTE_UNPINNED`
/// (`CF_PIN_STATE_UNSPECIFIED`). Skips locked, dirty (`!IN_SYNC`), or newly re-pinned files cleanly.
/// Returns `Some(after_physical_bytes)` if dehydration ran or the file was already dehydrated.
#[cfg(windows)]
fn dehydrate_and_clear_unpinned_file_blocking(
    abs: &Path,
    rel: &str,
    echo: &EchoSuppressor,
    require_unpinned: bool,
) -> Option<u64> {
    use windows::Win32::Storage::CloudFilters::{
        CF_DEHYDRATE_FLAG_NONE, CF_PIN_STATE_UNSPECIFIED, CF_PLACEHOLDER_STATE_IN_SYNC,
        CF_SET_PIN_FLAG_NONE, CfDehydratePlaceholder, CfGetPlaceholderStateFromAttributeTag,
        CfSetPinState,
    };
    use windows::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_PINNED, FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS,
        FILE_ATTRIBUTE_UNPINNED,
    };

    // Retry briefly on transient Explorer handles BEFORE installing echo suppression so a brief
    // shell lock never poisons echo suppression and drops the debounced watcher retry.
    const RETRY_DELAYS_MS: [u64; 4] = [0, 50, 100, 200];
    let mut oplock = None;
    for delay_ms in RETRY_DELAYS_MS {
        if delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
        match open_exclusive_oplock_with_attrs(abs, true, true) {
            Ok(h) => {
                oplock = Some(h);
                break;
            }
            Err(OpenOplockError::Locked) => continue,
            Err(OpenOplockError::Missing) => return None,
            Err(OpenOplockError::Other(msg)) => {
                tracing::debug!(rel_path = %rel, error = %msg, "skipping unpin dehydration");
                return None;
            }
        }
    }
    let oplock = oplock?;

    // Re-check attributes under the exclusive oplock to avoid TOCTOU races if the user
    // quickly re-pinned the file or another handler already cleared UNPINNED.
    if require_unpinned
        && ((oplock.attrs() & FILE_ATTRIBUTE_UNPINNED.0) == 0
            || (oplock.attrs() & FILE_ATTRIBUTE_PINNED.0) != 0)
    {
        return None;
    }

    let state = unsafe {
        CfGetPlaceholderStateFromAttributeTag(oplock.attrs(), oplock.reparse_tag())
    };
    if !state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
        return None;
    }

    let _guard = echo.suppress(rel, DEFAULT_ECHO_GRACE);

    let recall_set = (oplock.attrs()
        & (FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS.0 | FILE_ATTRIBUTE_OFFLINE.0))
        != 0;
    let already_dehydrated = recall_set && crate::lru::physical_size_on_disk(abs).unwrap_or(1) == 0;
    if already_dehydrated {
        let _ = unsafe {
            CfSetPinState(
                oplock.win32_handle(),
                CF_PIN_STATE_UNSPECIFIED,
                CF_SET_PIN_FLAG_NONE,
                None,
            )
        };
        drop(oplock);
        return Some(0);
    }

    let dehyd_res = unsafe {
        CfDehydratePlaceholder(
            oplock.win32_handle(),
            0,
            -1,
            CF_DEHYDRATE_FLAG_NONE,
            None,
        )
    };
    match dehyd_res {
        Ok(()) => {
            let _ = unsafe {
                CfSetPinState(
                    oplock.win32_handle(),
                    CF_PIN_STATE_UNSPECIFIED,
                    CF_SET_PIN_FLAG_NONE,
                    None,
                )
            };
            drop(oplock);
            Some(crate::lru::physical_size_on_disk(abs).unwrap_or(0))
        }
        Err(err) => {
            tracing::debug!(
                rel_path = %rel,
                error = %err,
                "CfDehydratePlaceholder skipped for unpinned file"
            );
            None
        }
    }
}

/// Shared handler for `FILE_ATTRIBUTE_PINNED` / `FILE_ATTRIBUTE_UNPINNED` transitions invoked by
/// BOTH `SyncRootWatcher` (files + directories, even when `InSync`) and `cf_cb_notify_file_close_completion`.
#[cfg(windows)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_pin_attributes_for_path(
    sync_root: &Path,
    rel_path: &str,
    abs: &Path,
    echo: &EchoSuppressor,
    read_cache: Option<&Arc<ReadAheadCache>>,
    pin_states: &Arc<Mutex<HashMap<NodeId, bool>>>,
    backend: &dyn CfBackendPort,
    backend_arc: Option<Arc<dyn CfBackendPort>>,
) {
    let Some(info) = read_placeholder_pin_info(abs) else {
        return;
    };
    if !info.is_placeholder {
        return;
    }
    let Some(id) = info.identity else {
        return;
    };

    if info.unpinned {
        // User requested "Free up space" — ALWAYS handle even if file was previously unpinned.
        if !info.is_dir {
            let abs_owned = abs.to_path_buf();
            let rel_owned = rel_path.to_string();
            let echo_cloned = echo.clone();
            let after = tokio::task::spawn_blocking(move || {
                dehydrate_and_clear_unpinned_file_blocking(
                    &abs_owned,
                    &rel_owned,
                    &echo_cloned,
                    true,
                )
            })
            .await
            .ok()
            .flatten();
            if let Some(after_bytes) = after {
                {
                    let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                    guard.insert(id.node_id, false);
                }
                let _ = backend.on_pin_state_changed(id.node_id, false).await;
                if let Some(rc) = read_cache {
                    rc.invalidate_node(id.node_id);
                }
                let _ = backend.update_hydrated_bytes(id.node_id, after_bytes).await;
            } else if let Some(latest) = read_placeholder_pin_info(abs)
                && !latest.pinned
            {
                {
                    let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                    guard.insert(id.node_id, false);
                }
                let _ = backend.on_pin_state_changed(id.node_id, false).await;
            }
        } else {
            // Directory "Free up space": dehydrate all IN_SYNC files recursively and clear UNPINNED.
            {
                let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                guard.insert(id.node_id, false);
            }
            let _ = backend.on_pin_state_changed(id.node_id, false).await;

            let sync_root_owned = sync_root.to_path_buf();
            let dir_abs = abs.to_path_buf();
            let dir_rel = rel_path.to_string();
            let echo_cloned = echo.clone();
            let (child_unpinned_ids, dehydrated_files) = tokio::task::spawn_blocking(move || {
                let mut unpinned_ids = Vec::new();
                let mut dehydrated = Vec::new();
                let entries = crate::watcher::collect_subtree_entries_sync(
                    &dir_abs,
                    crate::watcher::MAX_RESCAN_ENTRIES,
                );
                let mut subdirs = Vec::new();
                for (child_abs, child_is_dir) in entries {
                    let Some(child_rel) =
                        crate::watcher::normalize_sync_root_rel_path(&sync_root_owned, &child_abs)
                    else {
                        continue;
                    };
                    if child_is_dir {
                        subdirs.push((child_abs, child_rel));
                        continue;
                    }
                    if let Some(cinfo) = read_placeholder_pin_info(&child_abs)
                        && let Some(cid) = cinfo.identity
                    {
                        unpinned_ids.push(cid.node_id);
                        if cinfo.in_sync
                            && let Some(after_bytes) = dehydrate_and_clear_unpinned_file_blocking(
                                &child_abs,
                                &child_rel,
                                &echo_cloned,
                                false,
                            )
                        {
                            dehydrated.push((cid.node_id, after_bytes));
                        }
                    }
                }
                for (sub_abs, sub_rel) in subdirs {
                    if let Some(sinfo) = read_placeholder_pin_info(&sub_abs)
                        && let Some(sid) = sinfo.identity
                    {
                        unpinned_ids.push(sid.node_id);
                    }
                    let _ = set_pin_state_unspecified_blocking(&sub_abs, &sub_rel, &echo_cloned, false);
                }
                let _ = set_pin_state_unspecified_blocking(&dir_abs, &dir_rel, &echo_cloned, false);
                (unpinned_ids, dehydrated)
            })
            .await
            .unwrap_or_default();

            for child_id in child_unpinned_ids {
                {
                    let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                    guard.insert(child_id, false);
                }
                let _ = backend.on_pin_state_changed(child_id, false).await;
            }
            for (child_id, after_bytes) in dehydrated_files {
                if let Some(rc) = read_cache {
                    rc.invalidate_node(child_id);
                }
                let _ = backend.update_hydrated_bytes(child_id, after_bytes).await;
            }
        }
        return;
    }

    if info.pinned {
        let prev = {
            let mut guard = pin_states.lock().expect("pin_states lock poisoned");
            let prev = guard.get(&id.node_id).copied();
            guard.insert(id.node_id, true);
            prev
        };
        if prev != Some(true) {
            let _ = backend.on_pin_state_changed(id.node_id, true).await;
        }
        if !info.is_dir {
            let abs_ext = to_extended_win32_path(abs);
            let logical_len = std::fs::symlink_metadata(&abs_ext)
                .map(|m| m.len())
                .unwrap_or(0);
            let on_disk = crate::lru::physical_size_on_disk(abs).unwrap_or(logical_len);
            if info.recall_on_data_access || (logical_len > 0 && on_disk < logical_len) {
                let sync_root_owned = sync_root.to_path_buf();
                let abs_owned = abs.to_path_buf();
                let rel_owned = rel_path.to_string();
                let node_id = id.node_id;
                // Acquire EchoGuard BEFORE spawning so concurrent close_completion / watcher
                // callbacks immediately observe echo suppression and cannot double-hydrate.
                let echo_guard = echo.suppress(&rel_owned, DEFAULT_ECHO_GRACE);
                tokio::spawn(async move {
                    let res = tokio::task::spawn_blocking(move || {
                        let _g = echo_guard;
                        let hyd = hydrate_placeholder_at(&sync_root_owned, &rel_owned, 0, -1);
                        let after = crate::lru::physical_size_on_disk(&abs_owned)
                            .unwrap_or(logical_len);
                        (hyd, after, rel_owned)
                    })
                    .await;
                    if let Ok((hyd, after_bytes, rel_for_log)) = res {
                        match hyd {
                            Ok(()) => {
                                if let Some(bk) = backend_arc {
                                    let _ = bk.update_hydrated_bytes(node_id, after_bytes).await;
                                }
                            }
                            Err(err) => {
                                tracing::debug!(
                                    rel_path = %rel_for_log,
                                    error = %err,
                                    "pinned file hydration skipped"
                                );
                            }
                        }
                    }
                });
            } else {
                let _ = backend.update_hydrated_bytes(id.node_id, on_disk).await;
            }
        } else {
            // Directory "Always keep on this device": notify & hydrate nested placeholders recursively.
            let sync_root_owned = sync_root.to_path_buf();
            let dir_abs = abs.to_path_buf();
            let children = tokio::task::spawn_blocking(move || {
                let entries = crate::watcher::collect_subtree_entries_sync(
                    &dir_abs,
                    crate::watcher::MAX_RESCAN_ENTRIES,
                );
                let mut found = Vec::new();
                for (child_abs, child_is_dir) in entries {
                    let Some(child_rel) =
                        crate::watcher::normalize_sync_root_rel_path(&sync_root_owned, &child_abs)
                    else {
                        continue;
                    };
                    if let Some(cinfo) = read_placeholder_pin_info(&child_abs)
                        && let Some(cid) = cinfo.identity
                    {
                        let (needs_hydrate, on_disk, logical_len) = if child_is_dir {
                            (false, 0, 0)
                        } else {
                            let child_ext = to_extended_win32_path(&child_abs);
                            let logical_len = std::fs::symlink_metadata(&child_ext)
                                .map(|m| m.len())
                                .unwrap_or(0);
                            let on_disk =
                                crate::lru::physical_size_on_disk(&child_abs).unwrap_or(logical_len);
                            let needs =
                                cinfo.recall_on_data_access || (logical_len > 0 && on_disk < logical_len);
                            (needs, on_disk, logical_len)
                        };
                        found.push((
                            cid.node_id,
                            child_rel,
                            child_abs,
                            child_is_dir,
                            needs_hydrate,
                            on_disk,
                            logical_len,
                        ));
                    }
                }
                found
            })
            .await
            .unwrap_or_default();

            let mut to_hydrate = Vec::new();
            for (child_id, child_rel, child_abs, child_is_dir, needs_hydrate, on_disk, logical_len) in
                children
            {
                let child_prev = {
                    let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                    let p = guard.get(&child_id).copied();
                    guard.insert(child_id, true);
                    p
                };
                if child_prev != Some(true) {
                    let _ = backend.on_pin_state_changed(child_id, true).await;
                }
                if needs_hydrate {
                    let echo_guard = echo.suppress(&child_rel, DEFAULT_ECHO_GRACE);
                    to_hydrate.push((child_id, child_rel, child_abs, logical_len, echo_guard));
                } else if !child_is_dir {
                    let _ = backend.update_hydrated_bytes(child_id, on_disk).await;
                }
            }
            if !to_hydrate.is_empty() {
                let sync_root_owned = sync_root.to_path_buf();
                tokio::spawn(async move {
                    let hydrated = tokio::task::spawn_blocking(move || {
                        let mut updated = Vec::new();
                        for (child_id, rel, child_abs, logical_len, echo_guard) in to_hydrate {
                            let _g = echo_guard;
                            match hydrate_placeholder_at(&sync_root_owned, &rel, 0, -1) {
                                Ok(()) => {
                                    let after = crate::lru::physical_size_on_disk(&child_abs)
                                        .unwrap_or(logical_len);
                                    updated.push((child_id, after));
                                }
                                Err(err) => {
                                    tracing::debug!(
                                        rel_path = %rel,
                                        error = %err,
                                        "pinned directory child hydration skipped"
                                    );
                                }
                            }
                        }
                        updated
                    })
                    .await
                    .unwrap_or_default();
                    if let Some(bk) = backend_arc {
                        for (child_id, after_bytes) in hydrated {
                            let _ = bk.update_hydrated_bytes(child_id, after_bytes).await;
                        }
                    }
                });
            }
        }
        return;
    }

    // Neither PINNED nor UNPINNED: notify backend if transitioning away from pinned OR on first
    // observation in this session (handles unchecking "Always keep on this device" after restart).
    let cleared_pin = {
        let mut guard = pin_states.lock().expect("pin_states lock poisoned");
        match guard.get(&id.node_id).copied() {
            Some(true) | None => {
                guard.insert(id.node_id, false);
                true
            }
            Some(false) => false,
        }
    };
    if cleared_pin {
        let _ = backend.on_pin_state_changed(id.node_id, false).await;
    }
}

pub(crate) fn build_catalog_rel_paths(
    expected: &[RemoteNodeEntry],
) -> Vec<(String, &RemoteNodeEntry)> {
    let by_id: HashMap<NodeId, &RemoteNodeEntry> = expected
        .iter()
        .filter(|e| !e.node_id.is_nil())
        .map(|e| (e.node_id, e))
        .collect();
    let mut out = Vec::with_capacity(expected.len());

    for entry in expected {
        if entry.node_id.is_nil() {
            continue;
        }
        let mut parts = Vec::new();
        let mut cur = Some(entry);
        let mut seen = std::collections::HashSet::new();
        let mut valid = true;

        while let Some(node) = cur {
            if !seen.insert(node.node_id) {
                valid = false;
                break;
            }
            let name = node.name.trim();
            if name.is_empty()
                || name == "."
                || name == ".."
                || name.contains('/')
                || name.contains('\\')
                || name.contains(':')
                || name.contains('\0')
            {
                valid = false;
                break;
            }
            parts.push(name);
            cur = match node.parent_id {
                None => None,
                Some(pid) if pid.is_nil() => None,
                Some(pid) => match by_id.get(&pid) {
                    Some(parent) if parent.is_dir => Some(*parent),
                    _ => {
                        valid = false;
                        break;
                    }
                },
            };
        }

        if valid && !parts.is_empty() {
            parts.reverse();
            out.push((parts.join("/"), entry));
        }
    }

    out.sort_by_key(|(rel, entry)| (rel.matches('/').count(), !entry.is_dir, rel.to_lowercase()));
    out
}

#[cfg(windows)]
fn guid_from_le_bytes(b: [u8; 16]) -> windows::core::GUID {
    windows::core::GUID::from_values(
        u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
        u16::from_le_bytes([b[4], b[5]]),
        u16::from_le_bytes([b[6], b[7]]),
        [b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]],
    )
}

#[cfg(windows)]
fn to_wide_null(s: &str) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(windows)]
unsafe fn pcwstr_to_string(ptr: windows::core::PCWSTR) -> String {
    if ptr.is_null() {
        return String::new();
    }
    unsafe { ptr.to_string().unwrap_or_default() }
}

#[cfg(windows)]
unsafe fn callback_rel_path(
    sync_root: &Path,
    info: &windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
) -> Option<String> {
    let dos = unsafe { pcwstr_to_string(info.VolumeDosName) };
    let norm = unsafe { pcwstr_to_string(info.NormalizedPath) };
    let full = format!("{dos}{norm}");
    crate::watcher::normalize_sync_root_rel_path(sync_root, Path::new(&full))
}

#[cfg(windows)]
unsafe fn callback_identity(
    info: &windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
) -> Option<crate::identity::PlaceholderIdentity> {
    if info.FileIdentity.is_null() || info.FileIdentityLength == 0 {
        return None;
    }
    let slice = unsafe {
        std::slice::from_raw_parts(
            info.FileIdentity.cast::<u8>(),
            info.FileIdentityLength as usize,
        )
    };
    crate::identity::PlaceholderIdentity::decode(slice).ok()
}

#[cfg(windows)]
pub(crate) enum OpenOplockError {
    Missing,
    Locked,
    Other(String),
}

#[cfg(windows)]
pub(crate) struct ExclusiveOplockHandle {
    protected: windows::Win32::Foundation::HANDLE,
    win32: windows::Win32::Foundation::HANDLE,
    attrs: u32,
    reparse_tag: u32,
    restore_readonly: Option<(Vec<u16>, u32)>,
}

#[cfg(windows)]
impl ExclusiveOplockHandle {
    pub(crate) fn win32_handle(&self) -> windows::Win32::Foundation::HANDLE {
        self.win32
    }

    pub(crate) fn attrs(&self) -> u32 {
        self.attrs
    }

    pub(crate) fn reparse_tag(&self) -> u32 {
        self.reparse_tag
    }
}

#[cfg(windows)]
fn restore_readonly_attribute_only(wide: &[u16]) {
    use windows::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_READONLY, FILE_FLAGS_AND_ATTRIBUTES, GetFileAttributesW,
        INVALID_FILE_ATTRIBUTES, SetFileAttributesW,
    };
    use windows::core::PCWSTR;

    let cur = unsafe { GetFileAttributesW(PCWSTR::from_raw(wide.as_ptr())) };
    if cur != INVALID_FILE_ATTRIBUTES && (cur & FILE_ATTRIBUTE_READONLY.0) == 0 {
        let _ = unsafe {
            SetFileAttributesW(
                PCWSTR::from_raw(wide.as_ptr()),
                FILE_FLAGS_AND_ATTRIBUTES(cur | FILE_ATTRIBUTE_READONLY.0),
            )
        };
    }
}

#[cfg(windows)]
impl Drop for ExclusiveOplockHandle {
    fn drop(&mut self) {
        use windows::Win32::Storage::CloudFilters::{CfCloseHandle, CfReleaseProtectedHandle};
        unsafe {
            CfReleaseProtectedHandle(self.protected);
            CfCloseHandle(self.protected);
        }
        if let Some((wide, _orig_attrs)) = self.restore_readonly.take() {
            restore_readonly_attribute_only(&wide);
        }
    }
}

#[cfg(windows)]
pub(crate) fn open_exclusive_oplock_with_attrs(
    path: &Path,
    write_access: bool,
    clear_readonly_if_needed: bool,
) -> std::result::Result<ExclusiveOplockHandle, OpenOplockError> {
    use windows::Win32::Foundation::ERROR_ACCESS_DENIED;
    use windows::Win32::Storage::CloudFilters::{
        CF_OPEN_FILE_FLAG_EXCLUSIVE, CF_OPEN_FILE_FLAG_WRITE_ACCESS, CfCloseHandle,
        CfGetWin32HandleFromProtectedHandle, CfOpenFileWithOplock, CfReferenceProtectedHandle,
        CfReleaseProtectedHandle,
    };
    use windows::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_TAG_INFO, FILE_FLAGS_AND_ATTRIBUTES,
        FileAttributeTagInfo, GetFileAttributesW, GetFileInformationByHandleEx,
        INVALID_FILE_ATTRIBUTES, SetFileAttributesW,
    };
    use windows::core::PCWSTR;

    let wide = to_wide_win32_path(path);
    let mut flags = CF_OPEN_FILE_FLAG_EXCLUSIVE;
    if write_access {
        flags |= CF_OPEN_FILE_FLAG_WRITE_ACCESS;
    }

    let mut restore_readonly = None;
    let protected = match unsafe { CfOpenFileWithOplock(PCWSTR::from_raw(wide.as_ptr()), flags) } {
        Ok(h) => h,
        Err(err) => {
            let code = (err.code().0 as u32) & 0xFFFF;
            if code == ERROR_ACCESS_DENIED.0 && clear_readonly_if_needed {
                let cur_attrs = unsafe { GetFileAttributesW(PCWSTR::from_raw(wide.as_ptr())) };
                if cur_attrs != INVALID_FILE_ATTRIBUTES
                    && (cur_attrs & FILE_ATTRIBUTE_READONLY.0) != 0
                {
                    let cleared = cur_attrs & !FILE_ATTRIBUTE_READONLY.0;
                    if unsafe {
                        SetFileAttributesW(
                            PCWSTR::from_raw(wide.as_ptr()),
                            FILE_FLAGS_AND_ATTRIBUTES(cleared),
                        )
                    }
                    .is_ok()
                    {
                        restore_readonly = Some((wide.clone(), cur_attrs));
                        match unsafe {
                            CfOpenFileWithOplock(PCWSTR::from_raw(wide.as_ptr()), flags)
                        } {
                            Ok(h2) => h2,
                            Err(err2) => {
                                unsafe {
                                    let _ = SetFileAttributesW(
                                        PCWSTR::from_raw(wide.as_ptr()),
                                        FILE_FLAGS_AND_ATTRIBUTES(cur_attrs),
                                    );
                                }
                                let code2 = (err2.code().0 as u32) & 0xFFFF;
                                return Err(map_open_oplock_err(path, code2, &err2));
                            }
                        }
                    } else {
                        return Err(map_open_oplock_err(path, code, &err));
                    }
                } else {
                    return Err(map_open_oplock_err(path, code, &err));
                }
            } else {
                return Err(map_open_oplock_err(path, code, &err));
            }
        }
    };

    if !unsafe { CfReferenceProtectedHandle(protected) } {
        unsafe { CfCloseHandle(protected) };
        if let Some((w, orig_attrs)) = restore_readonly {
            unsafe {
                let _ = SetFileAttributesW(
                    PCWSTR::from_raw(w.as_ptr()),
                    FILE_FLAGS_AND_ATTRIBUTES(orig_attrs),
                );
            }
        }
        return Err(OpenOplockError::Locked);
    }

    let win32 = unsafe { CfGetWin32HandleFromProtectedHandle(protected) };
    let mut info = FILE_ATTRIBUTE_TAG_INFO::default();
    if let Err(err) = unsafe {
        GetFileInformationByHandleEx(
            win32,
            FileAttributeTagInfo,
            (&mut info as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    } {
        unsafe {
            CfReleaseProtectedHandle(protected);
            CfCloseHandle(protected);
            if let Some((w, orig_attrs)) = restore_readonly {
                let _ = SetFileAttributesW(
                    PCWSTR::from_raw(w.as_ptr()),
                    FILE_FLAGS_AND_ATTRIBUTES(orig_attrs),
                );
            }
        }
        return Err(OpenOplockError::Other(format!(
            "GetFileInformationByHandleEx('{}') failed: {err}",
            path.display()
        )));
    }

    // Preserve original attributes if we temporarily cleared READONLY.
    let attrs = restore_readonly
        .as_ref()
        .map_or(info.FileAttributes, |(_, orig)| *orig);
    Ok(ExclusiveOplockHandle {
        protected,
        win32,
        attrs,
        reparse_tag: info.ReparseTag,
        restore_readonly,
    })
}

#[cfg(windows)]
fn map_open_oplock_err(
    path: &Path,
    code: u32,
    err: &windows::core::Error,
) -> OpenOplockError {
    use windows::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_CLOUD_FILE_IN_USE, ERROR_FILE_NOT_FOUND, ERROR_LOCK_VIOLATION,
        ERROR_OPLOCK_NOT_GRANTED, ERROR_PATH_NOT_FOUND, ERROR_SHARING_VIOLATION,
    };
    if code == ERROR_FILE_NOT_FOUND.0 || code == ERROR_PATH_NOT_FOUND.0 {
        OpenOplockError::Missing
    } else if code == ERROR_SHARING_VIOLATION.0
        || code == ERROR_ACCESS_DENIED.0
        || code == ERROR_LOCK_VIOLATION.0
        || code == ERROR_OPLOCK_NOT_GRANTED.0
        || code == ERROR_CLOUD_FILE_IN_USE.0
    {
        OpenOplockError::Locked
    } else {
        OpenOplockError::Other(format!(
            "CfOpenFileWithOplock('{}') failed: {err}",
            path.display()
        ))
    }
}

#[cfg(windows)]
struct NoRecallHandle {
    handle: windows::Win32::Foundation::HANDLE,
    attrs: u32,
    reparse_tag: u32,
    restore_readonly: Option<(Vec<u16>, u32)>,
}

#[cfg(windows)]
impl Drop for NoRecallHandle {
    fn drop(&mut self) {
        use windows::Win32::Foundation::CloseHandle;
        unsafe {
            let _ = CloseHandle(self.handle);
        }
        if let Some((wide, _orig_attrs)) = self.restore_readonly.take() {
            restore_readonly_attribute_only(&wide);
        }
    }
}

/// Opens a file/directory without recall using `FILE_READ_ATTRIBUTES | WRITE_DAC`, allowing
/// `CfSetInSyncState`/`CfConvertToPlaceholder`/`CfUpdatePlaceholder` on `FILE_ATTRIBUTE_READONLY`
/// files (such as `.git/objects/*`). Falls back to clearing+restoring `FILE_ATTRIBUTE_READONLY` if needed.
#[cfg(windows)]
fn open_no_recall_with_write_dac(path: &Path) -> Result<NoRecallHandle> {
    use windows::Win32::Storage::FileSystem::{FILE_READ_ATTRIBUTES, WRITE_DAC};

    let access = FILE_READ_ATTRIBUTES.0 | WRITE_DAC.0;
    open_no_recall_with_access(path, access)
}

#[cfg(windows)]
fn open_no_recall_for_pin_state(path: &Path) -> Result<NoRecallHandle> {
    use windows::Win32::Storage::FileSystem::{
        FILE_READ_ATTRIBUTES, FILE_WRITE_ATTRIBUTES, WRITE_DAC,
    };

    let access = FILE_READ_ATTRIBUTES.0 | FILE_WRITE_ATTRIBUTES.0 | WRITE_DAC.0;
    open_no_recall_with_access(path, access)
}

#[cfg(windows)]
fn open_no_recall_with_access(path: &Path, access: u32) -> Result<NoRecallHandle> {
    use windows::Win32::Foundation::{CloseHandle, ERROR_ACCESS_DENIED};
    use windows::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_TAG_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAGS_AND_ATTRIBUTES,
        FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FileAttributeTagInfo,
        GetFileAttributesW, GetFileInformationByHandleEx, INVALID_FILE_ATTRIBUTES, OPEN_EXISTING,
        SetFileAttributesW,
    };
    use windows::core::PCWSTR;

    let wide = to_wide_win32_path(path);
    let mut restore_readonly = None;

    let handle = match unsafe {
        CreateFileW(
            PCWSTR::from_raw(wide.as_ptr()),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_OPEN_NO_RECALL,
            None,
        )
    } {
        Ok(h) => h,
        Err(err) => {
            let code = (err.code().0 as u32) & 0xFFFF;
            if code == ERROR_ACCESS_DENIED.0 {
                let cur_attrs = unsafe { GetFileAttributesW(PCWSTR::from_raw(wide.as_ptr())) };
                if cur_attrs != INVALID_FILE_ATTRIBUTES
                    && (cur_attrs & FILE_ATTRIBUTE_READONLY.0) != 0
                {
                    let cleared = cur_attrs & !FILE_ATTRIBUTE_READONLY.0;
                    unsafe {
                        SetFileAttributesW(
                            PCWSTR::from_raw(wide.as_ptr()),
                            FILE_FLAGS_AND_ATTRIBUTES(cleared),
                        )
                    }
                    .map_err(|e| {
                        TmError::SyncRoot(format!(
                            "SetFileAttributesW('{}') failed: {e}",
                            path.display()
                        ))
                    })?;
                    restore_readonly = Some((wide.clone(), cur_attrs));
                    match unsafe {
                        CreateFileW(
                            PCWSTR::from_raw(wide.as_ptr()),
                            access,
                            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                            None,
                            OPEN_EXISTING,
                            FILE_FLAG_BACKUP_SEMANTICS
                                | FILE_FLAG_OPEN_REPARSE_POINT
                                | FILE_FLAG_OPEN_NO_RECALL,
                            None,
                        )
                    } {
                        Ok(h2) => h2,
                        Err(err2) => {
                            unsafe {
                                let _ = SetFileAttributesW(
                                    PCWSTR::from_raw(wide.as_ptr()),
                                    FILE_FLAGS_AND_ATTRIBUTES(cur_attrs),
                                );
                            }
                            return Err(TmError::SyncRoot(format!(
                                "CreateFileW('{}') failed: {err2}",
                                path.display()
                            )));
                        }
                    }
                } else {
                    return Err(TmError::SyncRoot(format!(
                        "CreateFileW('{}') failed: {err}",
                        path.display()
                    )));
                }
            } else {
                return Err(TmError::SyncRoot(format!(
                    "CreateFileW('{}') failed: {err}",
                    path.display()
                )));
            }
        }
    };

    let mut info = FILE_ATTRIBUTE_TAG_INFO::default();
    if let Err(err) = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileAttributeTagInfo,
            (&mut info as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    } {
        unsafe {
            let _ = CloseHandle(handle);
            if let Some((w, orig_attrs)) = restore_readonly {
                let _ = SetFileAttributesW(
                    PCWSTR::from_raw(w.as_ptr()),
                    FILE_FLAGS_AND_ATTRIBUTES(orig_attrs),
                );
            }
        }
        return Err(TmError::SyncRoot(format!(
            "GetFileInformationByHandleEx('{}') failed: {err}",
            path.display()
        )));
    }
    Ok(NoRecallHandle {
        handle,
        attrs: info.FileAttributes,
        reparse_tag: info.ReparseTag,
        restore_readonly,
    })
}

#[cfg(windows)]
macro_rules! cf_op_param_size {
    ($variant_ty:ty) => {
        (std::mem::offset_of!(
            windows::Win32::Storage::CloudFilters::CF_OPERATION_PARAMETERS,
            Anonymous
        ) + size_of::<$variant_ty>()) as u32
    };
}

#[cfg(windows)]
fn cf_transfer_data(
    conn_key: windows::Win32::Storage::CloudFilters::CF_CONNECTION_KEY,
    transfer_key: i64,
    request_key: i64,
    offset: i64,
    data: &[u8],
    status: windows::Win32::Foundation::NTSTATUS,
) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::{
        CF_OPERATION_INFO, CF_OPERATION_PARAMETERS, CF_OPERATION_PARAMETERS_0,
        CF_OPERATION_PARAMETERS_0_0, CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
        CF_OPERATION_TYPE_TRANSFER_DATA, CfExecute,
    };

    let op_info = CF_OPERATION_INFO {
        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
        Type: CF_OPERATION_TYPE_TRANSFER_DATA,
        ConnectionKey: conn_key,
        TransferKey: transfer_key,
        CorrelationVector: std::ptr::null(),
        SyncStatus: std::ptr::null(),
        RequestKey: request_key,
    };
    let mut op_params = CF_OPERATION_PARAMETERS {
        ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_0),
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            TransferData: CF_OPERATION_PARAMETERS_0_0 {
                Flags: CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
                CompletionStatus: status,
                Buffer: if data.is_empty() {
                    std::ptr::null()
                } else {
                    data.as_ptr().cast()
                },
                Offset: offset,
                Length: data.len() as i64,
            },
        },
    };
    unsafe { CfExecute(&op_info, &mut op_params) }
        .map_err(|e| TmError::SyncRoot(format!("CfExecute(TRANSFER_DATA) failed: {e}")))
}

#[cfg(windows)]
fn cf_fail_fetch_data(
    conn_key: windows::Win32::Storage::CloudFilters::CF_CONNECTION_KEY,
    transfer_key: i64,
    request_key: i64,
    offset: u64,
    remaining_len: u64,
    file_size: u64,
    status: windows::Win32::Foundation::NTSTATUS,
) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::{
        CF_OPERATION_INFO, CF_OPERATION_PARAMETERS, CF_OPERATION_PARAMETERS_0,
        CF_OPERATION_PARAMETERS_0_0, CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
        CF_OPERATION_TYPE_TRANSFER_DATA, CfExecute,
    };

    let (aligned_offset, aligned_len) = align_cf_error_range(offset, remaining_len, file_size);
    let op_info = CF_OPERATION_INFO {
        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
        Type: CF_OPERATION_TYPE_TRANSFER_DATA,
        ConnectionKey: conn_key,
        TransferKey: transfer_key,
        CorrelationVector: std::ptr::null(),
        SyncStatus: std::ptr::null(),
        RequestKey: request_key,
    };
    let mut op_params = CF_OPERATION_PARAMETERS {
        ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_0),
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            TransferData: CF_OPERATION_PARAMETERS_0_0 {
                Flags: CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
                CompletionStatus: status,
                Buffer: std::ptr::null(),
                Offset: aligned_offset as i64,
                Length: aligned_len as i64,
            },
        },
    };
    unsafe { CfExecute(&op_info, &mut op_params) }
        .map_err(|e| TmError::SyncRoot(format!("CfExecute(TRANSFER_DATA error) failed: {e}")))
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_fetch_data(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() || params.is_null() {
            return;
        }
        let info = &*info;
        let params = &*params;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        let conn_key = info.ConnectionKey;
        let transfer_key = info.TransferKey;
        let request_key = info.RequestKey;
        let file_size = info.FileSize.max(0) as u64;
        let req = params.Anonymous.FetchData;
        let req_offset = req.RequiredFileOffset.max(0) as u64;
        let req_len = req.RequiredLength.max(0) as u64;

        let Some(identity) = callback_identity(info) else {
            if let Err(err) = cf_fail_fetch_data(
                conn_key,
                transfer_key,
                request_key,
                req_offset,
                req_len,
                file_size,
                windows::Win32::Foundation::STATUS_CLOUD_FILE_UNSUCCESSFUL,
            ) {
                tracing::warn!(error = %err, "CfExecute(TRANSFER_DATA) failed on missing identity");
            }
            return;
        };

        let rel_path = callback_rel_path(&ctx.sync_root, info);
        let sync_root = ctx.sync_root.clone();
        let (aligned_start, aligned_len) =
            crate::readahead::align_range_to_blocks(req_offset, req_len, file_size);
        let cancel_token = ctx.cancels.register(transfer_key, request_key);
        let read_cache = Arc::clone(&ctx.read_cache);
        let backend = Arc::clone(&ctx.backend);
        let cancels = Arc::clone(&ctx.cancels);

        ctx.rt.spawn(async move {
            use windows::Win32::Foundation::{
                STATUS_CLOUD_FILE_REQUEST_CANCELED, STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS,
            };
            use windows::Win32::Storage::CloudFilters::CfReportProviderProgress;

            const STREAM_CHUNK_BYTES: u64 = 1024 * 1024; // 1 MiB slices (4 x 256 KiB blocks)
            const PROGRESS_HEARTBEAT_SECS: u64 = 15; // Keep cldflt.sys 60 s I/O watchdog alive

            if aligned_len == 0 {
                if req_len == 0 {
                    if let Err(err) = cf_transfer_data(
                        conn_key,
                        transfer_key,
                        request_key,
                        req_offset as i64,
                        &[],
                        STATUS_SUCCESS,
                    ) {
                        tracing::warn!(error = %err, "CfExecute(TRANSFER_DATA) failed on 0-byte read");
                    }
                } else if let Err(err) = cf_fail_fetch_data(
                    conn_key,
                    transfer_key,
                    request_key,
                    req_offset,
                    req_len,
                    file_size,
                    STATUS_CLOUD_FILE_UNSUCCESSFUL,
                ) {
                    tracing::warn!(error = %err, "CfExecute(TRANSFER_DATA) failed on out-of-range read");
                }
                cancels.remove(transfer_key, request_key);
                return;
            }
            let mut offset = aligned_start;
            let end = aligned_start.saturating_add(aligned_len);
            let total_progress = aligned_len as i64;
            let mut completed = 0i64;
            let mut ok = true;

            while offset < end {
                let remaining = end - offset;
                if cancel_token.is_cancelled() {
                    if let Err(err) = cf_fail_fetch_data(
                        conn_key,
                        transfer_key,
                        request_key,
                        offset,
                        remaining,
                        file_size,
                        STATUS_CLOUD_FILE_REQUEST_CANCELED,
                    ) {
                        tracing::warn!(node_id = %identity.node_id, offset, error = %err, "CfExecute(TRANSFER_DATA cancel) failed");
                    }
                    ok = false;
                    break;
                }
                let step = remaining.min(STREAM_CHUNK_BYTES);
                let read_fut = read_cache.read_aligned_range(
                    identity.node_id,
                    offset,
                    step,
                    file_size,
                    Some(&cancel_token),
                );
                tokio::pin!(read_fut);
                let mut heartbeat = tokio::time::interval(Duration::from_secs(PROGRESS_HEARTBEAT_SECS));
                heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                heartbeat.tick().await;
                let read_res = loop {
                    tokio::select! {
                        res = &mut read_fut => break res,
                        _ = heartbeat.tick() => {
                            let _ = CfReportProviderProgress(
                                conn_key,
                                transfer_key,
                                total_progress,
                                completed.min(total_progress),
                            );
                        }
                    }
                };
                match read_res {
                    Ok((chunk_off, bytes)) => {
                        if bytes.len() < step as usize {
                            tracing::warn!(
                                node_id = %identity.node_id,
                                offset,
                                expected = step,
                                actual = bytes.len(),
                                "FETCH_DATA received short/empty non-EOF read"
                            );
                            if let Err(err) = cf_fail_fetch_data(
                                conn_key,
                                transfer_key,
                                request_key,
                                offset,
                                remaining,
                                file_size,
                                STATUS_CLOUD_FILE_UNSUCCESSFUL,
                            ) {
                                tracing::warn!(node_id = %identity.node_id, offset, error = %err, "CfExecute(TRANSFER_DATA short read fail) failed");
                            }
                            ok = false;
                            break;
                        }
                        if let Err(err) = cf_transfer_data(
                            conn_key,
                            transfer_key,
                            request_key,
                            chunk_off as i64,
                            &bytes,
                            STATUS_SUCCESS,
                        ) {
                            tracing::warn!(node_id = %identity.node_id, chunk_off, error = %err, "CfExecute(TRANSFER_DATA) failed");
                            ok = false;
                            break;
                        }
                        completed = completed.saturating_add(bytes.len() as i64);
                        let _ = CfReportProviderProgress(
                            conn_key,
                            transfer_key,
                            total_progress,
                            completed.min(total_progress),
                        );
                        offset = chunk_off.saturating_add(bytes.len() as u64);
                    }
                    Err(TmError::Cancelled) => {
                        if let Err(err) = cf_fail_fetch_data(
                            conn_key,
                            transfer_key,
                            request_key,
                            offset,
                            remaining,
                            file_size,
                            STATUS_CLOUD_FILE_REQUEST_CANCELED,
                        ) {
                            tracing::warn!(node_id = %identity.node_id, offset, error = %err, "CfExecute(TRANSFER_DATA cancel) failed");
                        }
                        ok = false;
                        break;
                    }
                    Err(err) => {
                        tracing::warn!(node_id = %identity.node_id, error = %err, "FETCH_DATA failed");
                        if let Err(exec_err) = cf_fail_fetch_data(
                            conn_key,
                            transfer_key,
                            request_key,
                            offset,
                            remaining,
                            file_size,
                            STATUS_CLOUD_FILE_UNSUCCESSFUL,
                        ) {
                            tracing::warn!(node_id = %identity.node_id, offset, error = %exec_err, "CfExecute(TRANSFER_DATA error) failed");
                        }
                        ok = false;
                        break;
                    }
                }
            }

            cancels.remove(transfer_key, request_key);
            if ok {
                let reported_bytes = rel_path
                    .as_deref()
                    .and_then(|r| safe_join_rel_path(&sync_root, r).ok())
                    .and_then(|abs| crate::lru::physical_size_on_disk(&abs).ok())
                    .map(|phys| phys.max(completed.max(0) as u64))
                    .unwrap_or_else(|| completed.max(0) as u64);
                let _ = backend
                    .record_access(identity.node_id, reported_bytes)
                    .await;
            }
        });
    });
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_cancel_fetch_data(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    _params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() {
            return;
        }
        let info = &*info;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        ctx.cancels.cancel(info.TransferKey, info.RequestKey);
    });
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_fetch_placeholders(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() || params.is_null() {
            return;
        }
        let info = &*info;
        let params = &*params;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        let conn_key = info.ConnectionKey;
        let transfer_key = info.TransferKey;
        let request_key = info.RequestKey;
        let parent_id = callback_identity(info).map(|id| id.node_id);
        let pattern = pcwstr_to_string(params.Anonymous.FetchPlaceholders.Pattern);
        let backend = Arc::clone(&ctx.backend);

        ctx.rt.spawn(async move {
            use crate::identity::{PLACEHOLDER_IDENTITY_LEN, PlaceholderIdentity, filetime_from_unix_ms};
            use windows::Win32::Foundation::{S_OK, STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS};
            use windows::Win32::Storage::CloudFilters::{
                CF_FS_METADATA, CF_OPERATION_INFO, CF_OPERATION_PARAMETERS,
                CF_OPERATION_PARAMETERS_0, CF_OPERATION_PARAMETERS_0_4,
                CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_DISABLE_ON_DEMAND_POPULATION,
                CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_NONE,
                CF_OPERATION_TYPE_TRANSFER_PLACEHOLDERS, CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
                CF_PLACEHOLDER_CREATE_INFO, CfExecute,
            };
            use windows::Win32::Storage::FileSystem::{
                FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_BASIC_INFO,
            };
            use windows::core::PCWSTR;

    // Keep `CF_OPERATION_INFO` out of await points because it contains raw pointers.
            let entries = match backend.list_children(parent_id).await {
                Ok(list) => list,
                Err(err) => {
                    tracing::warn!(?parent_id, error = %err, "FETCH_PLACEHOLDERS list_children failed");
                    let op_info = CF_OPERATION_INFO {
                        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
                        Type: CF_OPERATION_TYPE_TRANSFER_PLACEHOLDERS,
                        ConnectionKey: conn_key,
                        TransferKey: transfer_key,
                        CorrelationVector: std::ptr::null(),
                        SyncStatus: std::ptr::null(),
                        RequestKey: request_key,
                    };
                    let mut op_params = CF_OPERATION_PARAMETERS {
                        ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_4),
                        Anonymous: CF_OPERATION_PARAMETERS_0 {
                            TransferPlaceholders: CF_OPERATION_PARAMETERS_0_4 {
                                Flags: CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_NONE,
                                CompletionStatus: STATUS_CLOUD_FILE_UNSUCCESSFUL,
                                PlaceholderTotalCount: 0,
                                PlaceholderArray: std::ptr::null_mut(),
                                PlaceholderCount: 0,
                                EntriesProcessed: 0,
                            },
                        },
                    };
                    let _ = CfExecute(&op_info, &mut op_params);
                    return;
                }
            };

            let op_info = CF_OPERATION_INFO {
                StructSize: size_of::<CF_OPERATION_INFO>() as u32,
                Type: CF_OPERATION_TYPE_TRANSFER_PLACEHOLDERS,
                ConnectionKey: conn_key,
                TransferKey: transfer_key,
                CorrelationVector: std::ptr::null(),
                SyncStatus: std::ptr::null(),
                RequestKey: request_key,
            };

            let filtered: Vec<RemoteNodeEntry> = entries
                .into_iter()
                .filter(|e| matches_cf_pattern(&pattern, &e.name))
                .collect();

            // Keep wide filenames and identity byte arrays pinned in vectors until CfExecute finishes.
            let names: Vec<Vec<u16>> = filtered.iter().map(|e| to_wide_null(&e.name)).collect();
            let ids: Vec<[u8; PLACEHOLDER_IDENTITY_LEN]> = filtered
                .iter()
                .map(|e| PlaceholderIdentity::new(e.node_id, e.is_dir).encode())
                .collect();
            let mut infos: Vec<CF_PLACEHOLDER_CREATE_INFO> = filtered
                .iter()
                .enumerate()
                .map(|(i, e)| CF_PLACEHOLDER_CREATE_INFO {
                    RelativeFileName: PCWSTR::from_raw(names[i].as_ptr()),
                    FsMetadata: CF_FS_METADATA {
                        BasicInfo: FILE_BASIC_INFO {
                            CreationTime: filetime_from_unix_ms(e.created_ms),
                            LastAccessTime: filetime_from_unix_ms(e.mtime_ms),
                            LastWriteTime: filetime_from_unix_ms(e.mtime_ms),
                            ChangeTime: filetime_from_unix_ms(e.mtime_ms),
                            FileAttributes: if e.is_dir {
                                FILE_ATTRIBUTE_DIRECTORY.0
                            } else {
                                FILE_ATTRIBUTE_NORMAL.0
                            },
                        },
                        FileSize: if e.is_dir { 0 } else { e.size as i64 },
                    },
                    FileIdentity: ids[i].as_ptr().cast(),
                    FileIdentityLength: ids[i].len() as u32,
                    Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
                    Result: S_OK,
                    CreateUsn: 0,
                })
                .collect();

            let count = infos.len() as u32;
            let transfer_flags = if is_full_dir_pattern(&pattern) {
                CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_DISABLE_ON_DEMAND_POPULATION
            } else {
                CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_NONE
            };
            let mut op_params = CF_OPERATION_PARAMETERS {
                ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_4),
                Anonymous: CF_OPERATION_PARAMETERS_0 {
                    TransferPlaceholders: CF_OPERATION_PARAMETERS_0_4 {
                        Flags: transfer_flags,
                        CompletionStatus: STATUS_SUCCESS,
                        PlaceholderTotalCount: i64::from(count),
                        PlaceholderArray: if infos.is_empty() {
                            std::ptr::null_mut()
                        } else {
                            infos.as_mut_ptr()
                        },
                        PlaceholderCount: count,
                        EntriesProcessed: 0,
                    },
                },
            };
            if let Err(err) = CfExecute(&op_info, &mut op_params) {
                tracing::warn!(error = %err, "CfExecute(TRANSFER_PLACEHOLDERS) failed");
            }
        });
    });
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_notify_delete(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() || params.is_null() {
            return;
        }
        let info = &*info;
        let params = &*params;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        let conn_key = info.ConnectionKey;
        let transfer_key = info.TransferKey;
        let request_key = info.RequestKey;
        let delete_flags = params.Anonymous.Delete.Flags;
        let is_undelete = delete_flags
            .contains(windows::Win32::Storage::CloudFilters::CF_CALLBACK_DELETE_FLAG_IS_UNDELETE);
        let is_dir = delete_flags
            .contains(windows::Win32::Storage::CloudFilters::CF_CALLBACK_DELETE_FLAG_IS_DIRECTORY);
        let rel_path = callback_rel_path(&ctx.sync_root, info);
        let echo = Arc::clone(&ctx.echo);
        let ignore = Arc::clone(&ctx.ignore);
        let backend = Arc::clone(&ctx.backend);

        ctx.rt.spawn(async move {
            use windows::Win32::Foundation::{STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS};
            use windows::Win32::Storage::CloudFilters::{
                CF_OPERATION_ACK_DELETE_FLAG_NONE, CF_OPERATION_INFO, CF_OPERATION_PARAMETERS,
                CF_OPERATION_PARAMETERS_0, CF_OPERATION_PARAMETERS_0_7,
                CF_OPERATION_TYPE_ACK_DELETE, CfExecute,
            };

            let status = if is_undelete {
                // Clearing delete-disposition is NOT a deletion; ACK cleanly without trashing.
                STATUS_SUCCESS
            } else {
                match rel_path {
                    Some(ref rel) if !echo.is_suppressed(rel) && !ignore.is_ignored_str(rel) => {
                        match backend.on_local_delete(rel, is_dir).await {
                            Ok(()) => STATUS_SUCCESS,
                            Err(err) => {
                                tracing::warn!(rel_path = %rel, error = %err, "NOTIFY_DELETE backend error");
                                STATUS_CLOUD_FILE_UNSUCCESSFUL
                            }
                        }
                    }
                    _ => STATUS_SUCCESS,
                }
            };

            let op_info = CF_OPERATION_INFO {
                StructSize: size_of::<CF_OPERATION_INFO>() as u32,
                Type: CF_OPERATION_TYPE_ACK_DELETE,
                ConnectionKey: conn_key,
                TransferKey: transfer_key,
                CorrelationVector: std::ptr::null(),
                SyncStatus: std::ptr::null(),
                RequestKey: request_key,
            };
            let mut op_params = CF_OPERATION_PARAMETERS {
                ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_7),
                Anonymous: CF_OPERATION_PARAMETERS_0 {
                    AckDelete: CF_OPERATION_PARAMETERS_0_7 {
                        Flags: CF_OPERATION_ACK_DELETE_FLAG_NONE,
                        CompletionStatus: status,
                    },
                },
            };
            let _ = CfExecute(&op_info, &mut op_params);
        });
    });
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_notify_rename(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() || params.is_null() {
            return;
        }
        let info = &*info;
        let params = &*params;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        let conn_key = info.ConnectionKey;
        let transfer_key = info.TransferKey;
        let request_key = info.RequestKey;
        let rename = params.Anonymous.Rename;
        let is_dir = rename
            .Flags
            .contains(windows::Win32::Storage::CloudFilters::CF_CALLBACK_RENAME_FLAG_IS_DIRECTORY);
        let src_in_scope = rename
            .Flags
            .contains(windows::Win32::Storage::CloudFilters::CF_CALLBACK_RENAME_FLAG_SOURCE_IN_SCOPE);
        let dst_in_scope = rename
            .Flags
            .contains(windows::Win32::Storage::CloudFilters::CF_CALLBACK_RENAME_FLAG_TARGET_IN_SCOPE);

        let old_rel = callback_rel_path(&ctx.sync_root, info);
        let dos = pcwstr_to_string(info.VolumeDosName);
        let target_norm = pcwstr_to_string(rename.TargetPath);
        let target_full = format!("{dos}{target_norm}");
        let new_rel = crate::watcher::normalize_sync_root_rel_path(&ctx.sync_root, Path::new(&target_full));

        let echo = Arc::clone(&ctx.echo);
        let ignore = Arc::clone(&ctx.ignore);
        let backend = Arc::clone(&ctx.backend);
        let sync_root = ctx.sync_root.clone();

        ctx.rt.spawn(async move {
            use windows::Win32::Foundation::{STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS};
            use windows::Win32::Storage::CloudFilters::{
                CF_OPERATION_ACK_RENAME_FLAG_NONE, CF_OPERATION_INFO, CF_OPERATION_PARAMETERS,
                CF_OPERATION_PARAMETERS_0, CF_OPERATION_PARAMETERS_0_6,
                CF_OPERATION_TYPE_ACK_RENAME, CfExecute,
            };

            let suppressed = old_rel.as_deref().is_some_and(|p| echo.is_suppressed(p))
                || new_rel.as_deref().is_some_and(|p| echo.is_suppressed(p));

            // Track moves INTO the sync root (e.g. Recycle Bin restore or same-volume drag in)
            // so we process them AFTER ACK_RENAME completes the OS rename.
            let mut moved_into_root: Option<(String, bool)> = None;

            let status = if suppressed {
                STATUS_SUCCESS
            } else {
                let res = match (src_in_scope, dst_in_scope, old_rel, new_rel) {
                    (true, true, Some(old_r), Some(new_r)) => {
                        backend.on_local_rename(&old_r, &new_r).await
                    }
                    (true, false, Some(old_r), _) => backend.on_local_delete(&old_r, is_dir).await,
                    (false, true, _, Some(new_r)) => {
                        if !ignore.is_ignored_str(&new_r) {
                            moved_into_root = Some((new_r, is_dir));
                        }
                        Ok(())
                    }
                    _ => Ok(()),
                };
                match res {
                    Ok(()) => STATUS_SUCCESS,
                    Err(err) => {
                        tracing::warn!(error = %err, "NOTIFY_RENAME backend error");
                        STATUS_CLOUD_FILE_UNSUCCESSFUL
                    }
                }
            };

            let ack_ok = {
                let op_info = CF_OPERATION_INFO {
                    StructSize: size_of::<CF_OPERATION_INFO>() as u32,
                    Type: CF_OPERATION_TYPE_ACK_RENAME,
                    ConnectionKey: conn_key,
                    TransferKey: transfer_key,
                    CorrelationVector: std::ptr::null(),
                    SyncStatus: std::ptr::null(),
                    RequestKey: request_key,
                };
                let mut op_params = CF_OPERATION_PARAMETERS {
                    ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_6),
                    Anonymous: CF_OPERATION_PARAMETERS_0 {
                        AckRename: CF_OPERATION_PARAMETERS_0_6 {
                            Flags: CF_OPERATION_ACK_RENAME_FLAG_NONE,
                            CompletionStatus: status,
                        },
                    },
                };
                CfExecute(&op_info, &mut op_params).is_ok()
            };

            if ack_ok
                && status == STATUS_SUCCESS
                && let Some((new_r, moved_is_dir)) = moved_into_root
                && let Ok(new_abs) = safe_join_rel_path(&sync_root, &new_r)
            {
                // Wait briefly for Windows to finish moving the entry into `new_abs`.
                let new_ext = to_extended_win32_path(&new_abs);
                for _ in 0..40 {
                    if std::fs::symlink_metadata(&new_ext).is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if std::fs::symlink_metadata(&new_ext).is_err() {
                    return;
                }
                if moved_is_dir {
                    let dir_for_clear = new_abs.clone();
                    let _ = tokio::task::spawn_blocking(move || clear_in_sync_state(&dir_for_clear)).await;
                    if let Err(err) = backend.on_local_mkdir(&new_r).await {
                        tracing::warn!(rel_path = %new_r, error = %err, "moved-in dir on_local_mkdir failed");
                    }
                    let nested = crate::watcher::collect_subtree_entries(
                        new_abs.clone(),
                        crate::watcher::MAX_RESCAN_ENTRIES,
                    )
                    .await;
                    let mut nested_dirs = Vec::new();
                    let mut nested_files = Vec::new();
                    for (child_abs, child_is_dir) in nested {
                        let Some(child_rel) =
                            crate::watcher::normalize_sync_root_rel_path(&sync_root, &child_abs)
                        else {
                            continue;
                        };
                        if ignore.is_ignored_str(&child_rel) || echo.is_suppressed(&child_rel) {
                            continue;
                        }
                        if child_is_dir {
                            nested_dirs.push((child_rel, child_abs));
                        } else {
                            nested_files.push((child_rel, child_abs));
                        }
                    }
                    nested_dirs.sort_by_key(|(r, _)| (r.matches('/').count(), r.to_lowercase()));
                    nested_files.sort_by_key(|(r, _)| r.to_lowercase());
                    for (child_rel, child_abs) in nested_dirs {
                        let abs_c = child_abs.clone();
                        let _ = tokio::task::spawn_blocking(move || clear_in_sync_state(&abs_c)).await;
                        if let Err(err) = backend.on_local_mkdir(&child_rel).await {
                            tracing::warn!(rel_path = %child_rel, error = %err, "moved-in nested mkdir failed");
                        }
                    }
                    for (child_rel, child_abs) in nested_files {
                        let abs_c = child_abs.clone();
                        let _ = tokio::task::spawn_blocking(move || clear_in_sync_state(&abs_c)).await;
                        let child_ext = to_extended_win32_path(&child_abs);
                        if let Ok(meta) = std::fs::symlink_metadata(&child_ext)
                            && meta.is_file()
                        {
                            let mtime_ms = meta
                                .modified()
                                .map(crate::identity::unix_ms_from_system_time)
                                .unwrap_or(0);
                            if let Err(err) = backend
                                .on_local_dirty(&child_rel, meta.len(), mtime_ms)
                                .await
                            {
                                tracing::warn!(rel_path = %child_rel, error = %err, "moved-in nested dirty failed");
                            }
                        }
                    }
                } else {
                    let abs_c = new_abs.clone();
                    let _ = tokio::task::spawn_blocking(move || clear_in_sync_state(&abs_c)).await;
                    if let Ok(meta) = std::fs::symlink_metadata(&new_ext)
                        && meta.is_file()
                    {
                        let mtime_ms = meta
                            .modified()
                            .map(crate::identity::unix_ms_from_system_time)
                            .unwrap_or(0);
                        if let Err(err) = backend.on_local_dirty(&new_r, meta.len(), mtime_ms).await {
                            tracing::warn!(rel_path = %new_r, error = %err, "moved-in file dirty upload failed");
                        }
                    }
                }
            }
        });
    });
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_notify_file_close_completion(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() || params.is_null() {
            return;
        }
        let info = &*info;
        let params = &*params;
        if info.CallbackContext.is_null() {
            return;
        }
        let deleted = params.Anonymous.CloseCompletion.Flags.contains(
            windows::Win32::Storage::CloudFilters::CF_CALLBACK_CLOSE_COMPLETION_FLAG_DELETED,
        );
        if deleted {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        let Some(rel) = callback_rel_path(&ctx.sync_root, info) else {
            return;
        };
        if ctx.echo.is_suppressed(&rel) || ctx.ignore.is_ignored_str(&rel) {
            return;
        }
        let Ok(abs) = safe_join_rel_path(&ctx.sync_root, &rel) else {
            return;
        };
        let sync_root = ctx.sync_root.clone();
        let backend = Arc::clone(&ctx.backend);
        let echo = Arc::clone(&ctx.echo);
        let read_cache = Arc::clone(&ctx.read_cache);
        let pin_states = Arc::clone(&ctx.pin_states);

        ctx.rt.spawn(async move {
            handle_pin_attributes_for_path(
                &sync_root,
                &rel,
                &abs,
                &echo,
                Some(&read_cache),
                &pin_states,
                backend.as_ref(),
                Some(Arc::clone(&backend)),
            )
            .await;

            let abs_ext = to_extended_win32_path(&abs);
            if !crate::watcher::is_in_sync_placeholder(&abs)
                && let Ok(meta) = std::fs::symlink_metadata(&abs_ext)
                && meta.is_file()
            {
                let mtime_ms = meta
                    .modified()
                    .map(crate::identity::unix_ms_from_system_time)
                    .unwrap_or(0);
                let _ = backend.on_local_dirty(&rel, meta.len(), mtime_ms).await;
            }
        });
    });
}

/// Vetoes dehydration of dirty (`!IN_SYNC`) placeholders with `STATUS_CLOUD_FILE_NOT_IN_SYNC`
/// so Windows / Explorer "Free up space" can never discard unuploaded local edits.
#[cfg(windows)]
unsafe extern "system" fn cf_cb_notify_dehydrate(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    _params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() {
            return;
        }
        let info = &*info;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        let conn_key = info.ConnectionKey;
        let transfer_key = info.TransferKey;
        let request_key = info.RequestKey;
        let rel_path = callback_rel_path(&ctx.sync_root, info);
        let sync_root = ctx.sync_root.clone();

        ctx.rt.spawn(async move {
            use windows::Win32::Foundation::{STATUS_CLOUD_FILE_NOT_IN_SYNC, STATUS_SUCCESS};
            use windows::Win32::Storage::CloudFilters::{
                CF_OPERATION_ACK_DEHYDRATE_FLAG_NONE, CF_OPERATION_INFO, CF_OPERATION_PARAMETERS,
                CF_OPERATION_PARAMETERS_0, CF_OPERATION_PARAMETERS_0_5,
                CF_OPERATION_TYPE_ACK_DEHYDRATE, CfExecute,
            };

            let status = match rel_path
                .as_deref()
                .and_then(|r| safe_join_rel_path(&sync_root, r).ok())
            {
                Some(abs) if !crate::watcher::is_in_sync_placeholder(&abs) => {
                    tracing::info!(
                        path = %abs.display(),
                        "vetoing dehydration of dirty (!IN_SYNC) file"
                    );
                    STATUS_CLOUD_FILE_NOT_IN_SYNC
                }
                _ => STATUS_SUCCESS,
            };

            let op_info = CF_OPERATION_INFO {
                StructSize: size_of::<CF_OPERATION_INFO>() as u32,
                Type: CF_OPERATION_TYPE_ACK_DEHYDRATE,
                ConnectionKey: conn_key,
                TransferKey: transfer_key,
                CorrelationVector: std::ptr::null(),
                SyncStatus: std::ptr::null(),
                RequestKey: request_key,
            };
            let mut op_params = CF_OPERATION_PARAMETERS {
                ParamSize: cf_op_param_size!(CF_OPERATION_PARAMETERS_0_5),
                Anonymous: CF_OPERATION_PARAMETERS_0 {
                    AckDehydrate: CF_OPERATION_PARAMETERS_0_5 {
                        Flags: CF_OPERATION_ACK_DEHYDRATE_FLAG_NONE,
                        CompletionStatus: status,
                        FileIdentity: std::ptr::null(),
                        FileIdentityLength: 0,
                    },
                },
            };
            let _ = CfExecute(&op_info, &mut op_params);
        });
    });
}

#[cfg(windows)]
unsafe extern "system" fn cf_cb_notify_dehydrate_completion(
    info: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_INFO,
    _params: *const windows::Win32::Storage::CloudFilters::CF_CALLBACK_PARAMETERS,
) {
    let _ = std::panic::catch_unwind(|| unsafe {
        if info.is_null() {
            return;
        }
        let info = &*info;
        if info.CallbackContext.is_null() {
            return;
        }
        let ctx = &*(info.CallbackContext.cast::<CallbackCtx>());
        if let Some(id) = callback_identity(info) {
            ctx.read_cache.invalidate_node(id.node_id);
            let backend = Arc::clone(&ctx.backend);
            let echo = Arc::clone(&ctx.echo);
            let pin_states = Arc::clone(&ctx.pin_states);
            let sync_root = ctx.sync_root.clone();
            let rel_path = callback_rel_path(&ctx.sync_root, info);
            ctx.rt.spawn(async move {
                let _ = backend.update_hydrated_bytes(id.node_id, 0).await;
                if let Some(rel) = rel_path
                    && let Ok(abs) = safe_join_rel_path(&sync_root, &rel)
                    && let Some(pinfo) = read_placeholder_pin_info(&abs)
                    && pinfo.unpinned
                    && !pinfo.pinned
                {
                    let cleared = tokio::task::spawn_blocking(move || {
                        set_pin_state_unspecified_blocking(&abs, &rel, &echo, true)
                    })
                    .await
                    .unwrap_or(false);
                    if cleared {
                        {
                            let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                            guard.insert(id.node_id, false);
                        }
                        let _ = backend.on_pin_state_changed(id.node_id, false).await;
                    }
                }
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_matching_covers_cf_patterns() {
        assert!(matches_cf_pattern("*", "anything.bin"));
        assert!(matches_cf_pattern("*.*", "readme"));
        assert!(matches_cf_pattern("*.pdf", "Report.PDF"));
        assert!(matches_cf_pattern("doc?.txt", "doc1.txt"));
        assert!(!matches_cf_pattern("doc?.txt", "doc10.txt"));
        assert!(!matches_cf_pattern("*.pdf", "report.docx"));
        // Unicode / Vietnamese case-insensitive wildcard matching.
        assert!(matches_cf_pattern("BÁO*.docx", "báo cáo.docx"));
        assert!(matches_cf_pattern("ĐỀ_ÁN_?.pdf", "đề_án_1.pdf"));
    }

    #[test]
    fn cancel_registry_cancels_only_exact_request_key() {
        let reg = CancelRegistry::default();
        let tok1 = reg.register(10, 1);
        let tok2 = reg.register(10, 2);
        // Unknown request_key on the same transfer_key must NOT cancel sibling active reads.
        reg.cancel(10, 99);
        assert!(!tok1.is_cancelled());
        assert!(!tok2.is_cancelled());
        reg.cancel(10, 1);
        assert!(tok1.is_cancelled());
        assert!(!tok2.is_cancelled());
        reg.remove(10, 1);
        reg.remove(10, 2);
    }

    #[test]
    fn full_dir_pattern_detection_matches_cfapi_contract() {
        assert!(is_full_dir_pattern(""));
        assert!(is_full_dir_pattern("*"));
        assert!(is_full_dir_pattern("*.*"));
        assert!(!is_full_dir_pattern("*.txt"));
        assert!(!is_full_dir_pattern("doc?.pdf"));
    }

    #[test]
    fn safe_join_rel_path_rejects_traversal_and_ads() {
        let root = Path::new(r"D:\TeleMount");
        assert!(safe_join_rel_path(root, "docs/file.txt").is_ok());
        assert!(safe_join_rel_path(root, "../evil.txt").is_err());
        assert!(safe_join_rel_path(root, "docs/../../evil.txt").is_err());
        assert!(safe_join_rel_path(root, "file.txt:stream").is_err());
        assert!(safe_join_rel_path(root, "C:/Windows/win.ini").is_err());
        assert!(safe_join_rel_path(root, "a\0b").is_err());
    }

    #[test]
    fn build_catalog_rel_paths_sorts_dirs_first_and_skips_orphans_cycles_invalid() {
        let d_id = NodeId::new();
        let f_id = NodeId::new();
        let orphan_id = NodeId::new();
        let cyc_a = NodeId::new();
        let cyc_b = NodeId::new();
        let bad_id = NodeId::new();

        let entries = vec![
            RemoteNodeEntry {
                node_id: f_id,
                parent_id: Some(d_id),
                name: "report.pdf".into(),
                is_dir: false,
                size: 100,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: d_id,
                parent_id: None,
                name: "Docs".into(),
                is_dir: true,
                size: 0,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: orphan_id,
                parent_id: Some(NodeId::new()),
                name: "orphan.txt".into(),
                is_dir: false,
                size: 1,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: cyc_a,
                parent_id: Some(cyc_b),
                name: "a".into(),
                is_dir: true,
                size: 0,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: cyc_b,
                parent_id: Some(cyc_a),
                name: "b".into(),
                is_dir: true,
                size: 0,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: bad_id,
                parent_id: None,
                name: "../escape".into(),
                is_dir: false,
                size: 1,
                mtime_ms: 0,
                created_ms: 0,
            },
        ];

        let resolved: Vec<String> = build_catalog_rel_paths(&entries)
            .into_iter()
            .map(|(r, _)| r)
            .collect();
        assert_eq!(resolved, vec!["Docs", "Docs/report.pdf"]);
    }

    #[test]
    fn build_catalog_rel_paths_treats_nil_parent_id_as_root() {
        let dir_id = NodeId::new();
        let top_file_id = NodeId::new();
        let nested_file_id = NodeId::new();

        let entries = vec![
            // Synthetic root entry itself must be skipped safely if present.
            RemoteNodeEntry {
                node_id: NodeId::nil(),
                parent_id: None,
                name: "/".into(),
                is_dir: true,
                size: 0,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: top_file_id,
                parent_id: Some(NodeId::nil()),
                name: "readme.md".into(),
                is_dir: false,
                size: 42,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: dir_id,
                parent_id: Some(NodeId::nil()),
                name: "Work".into(),
                is_dir: true,
                size: 0,
                mtime_ms: 0,
                created_ms: 0,
            },
            RemoteNodeEntry {
                node_id: nested_file_id,
                parent_id: Some(dir_id),
                name: "plan.docx".into(),
                is_dir: false,
                size: 128,
                mtime_ms: 0,
                created_ms: 0,
            },
        ];

        let resolved: Vec<String> = build_catalog_rel_paths(&entries)
            .into_iter()
            .map(|(r, _)| r)
            .collect();
        assert_eq!(resolved, vec!["Work", "readme.md", "Work/plan.docx"]);
    }

    #[test]
    fn extended_win32_path_helper_applies_prefix_for_long_paths_only() {
        assert_eq!(
            to_extended_win32_path_str(r"D:\TeleMount\short.txt"),
            r"D:\TeleMount\short.txt"
        );
        let long_drive = format!(r"D:\TeleMount\{}\file.txt", "a".repeat(250));
        assert!(long_drive.len() >= 248);
        assert_eq!(
            to_extended_win32_path_str(&long_drive),
            format!(r"\\?\{long_drive}")
        );
        let long_unc = format!(r"\\server\share\{}\file.txt", "b".repeat(250));
        assert_eq!(
            to_extended_win32_path_str(&long_unc),
            format!(r"\\?\UNC\server\share\{}\file.txt", "b".repeat(250))
        );
        let already = format!(r"\\?\D:\{}", "c".repeat(260));
        assert_eq!(to_extended_win32_path_str(&already), already);
    }

    #[test]
    fn align_cf_error_range_aligns_4k_and_clamps_to_eof() {
        assert_eq!(align_cf_error_range(100, 200, 5000), (0, 4096));
        assert_eq!(align_cf_error_range(4000, 1000, 5000), (0, 5000));
        assert_eq!(align_cf_error_range(4500, 500, 5000), (4096, 904));
        assert_eq!(align_cf_error_range(0, 100, 100), (0, 100));
        assert_eq!(align_cf_error_range(0, 100, 0), (0, 0));
        assert_eq!(align_cf_error_range(6000, 100, 5000), (0, 0));
    }

    #[test]
    fn placeholder_identity_matches_checks_node_id_strictly() {
        let a = NodeId::new();
        let b = NodeId::new();
        let id_a = crate::identity::PlaceholderIdentity::new(a, false);
        assert!(placeholder_identity_matches(Some(id_a), a));
        assert!(!placeholder_identity_matches(Some(id_a), b));
        assert!(!placeholder_identity_matches(None, a));
    }

    #[test]
    fn clear_readonly_recursive_allows_removing_readonly_tree() {
        let base = std::env::temp_dir().join(format!("tm-cfapi-ro-{}", NodeId::new()));
        let obj_dir = base.join(".git/objects/ab");
        std::fs::create_dir_all(&obj_dir).unwrap();
        let ro_file = obj_dir.join("123456");
        std::fs::write(&ro_file, b"packobj").unwrap();
        let mut perms = std::fs::metadata(&ro_file).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&ro_file, perms).unwrap();

        clear_readonly_recursive(&base);
        std::fs::remove_dir_all(&base).expect("readonly tree should remove cleanly");
        assert!(!base.exists());
    }

    #[test]
    fn scan_dirty_local_entries_returns_dirs_first_and_skips_ignored_and_echoed() {
        let base = std::env::temp_dir().join(format!("tm-cfapi-scan-{}", NodeId::new()));
        std::fs::create_dir_all(base.join("a/b")).unwrap();
        std::fs::write(base.join("top.txt"), b"hello").unwrap();
        std::fs::write(base.join("a/b/deep.txt"), b"world").unwrap();
        std::fs::write(base.join("draft.tmp"), b"ignored").unwrap();
        std::fs::write(base.join("echoed.txt"), b"suppressed").unwrap();

        let ignore = IgnoreMatcher::default_trash();
        let echo = EchoSuppressor::new();
        let _g = echo.suppress("echoed.txt", Duration::from_secs(5));

        let entries = scan_dirty_local_entries_at(&base, &ignore, &echo, 100);
        let summary: Vec<(&str, bool)> = entries
            .iter()
            .map(|e| (e.rel_path.as_str(), e.is_dir))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("a", true),
                ("a/b", true),
                ("top.txt", false),
                ("a/b/deep.txt", false),
            ]
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn sync_root_config_wires_cache_limit_and_read_ahead_bytes() {
        let cfg = SyncRootConfig::new(PathBuf::from(r"D:\TeleMount"))
            .with_provider_version("2.3.4")
            .with_cache_limit_bytes(5 * 1024 * 1024 * 1024)
            .with_read_ahead_bytes(8 * 1024 * 1024);
        assert_eq!(cfg.provider_version, "2.3.4");
        assert_eq!(cfg.cache_limit_bytes, 5 * 1024 * 1024 * 1024);
        assert_eq!(cfg.read_ahead_bytes, 8 * 1024 * 1024);
        assert_eq!(cfg.effective_read_ahead_bytes(), 8 * 1024 * 1024);

        let mut cfg_direct = SyncRootConfig::new(PathBuf::from(r"D:\TeleMount"));
        cfg_direct.read_ahead_bytes = 2 * 1024 * 1024;
        assert_eq!(cfg_direct.effective_read_ahead_bytes(), 2 * 1024 * 1024);
    }

    #[test]
    fn winrt_and_cf_idempotent_hresult_helpers_classify_codes() {
        assert!(is_winrt_not_found_hresult(0x8007_0490));
        assert!(is_winrt_not_found_hresult(0x8007_0002));
        assert!(is_winrt_not_found_hresult(0x8007_0003));
        assert!(!is_winrt_not_found_hresult(0x8007_0005)); // E_ACCESSDENIED
        assert!(!is_winrt_not_found_hresult(0x8007_0057)); // E_INVALIDARG

        assert!(is_cf_not_sync_root_hresult(0x8007_0178)); // ERROR_NOT_A_CLOUD_FILE
        assert!(is_cf_not_sync_root_hresult(0x8007_0186)); // ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT
        assert!(is_cf_not_sync_root_hresult(0x8007_0490)); // ERROR_NOT_FOUND
        assert!(is_cf_not_sync_root_hresult(0x8007_0002)); // ERROR_FILE_NOT_FOUND
        assert!(is_cf_not_sync_root_hresult(0x8007_0003)); // ERROR_PATH_NOT_FOUND
        assert!(!is_cf_not_sync_root_hresult(0x8007_0005));

        assert!(is_default_telemount_provider("TeleMount"));
        assert!(is_default_telemount_provider("  telemount "));
        assert!(is_default_telemount_provider(""));
        assert!(!is_default_telemount_provider("TeleMountVerifyProbe"));

        assert_eq!(
            normalize_win_path_for_cmp(r"\\?\D:\AppData\TeleMount\"),
            normalize_win_path_for_cmp("d:/appdata/telemount")
        );
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn winrt_sync_root_register_connect_pin_dehydrate_relocate_and_cleanup() {
        use crate::port::{BoxFuture, DehydrationCandidate};
        use windows::Storage::Provider::{
            StorageProviderHydrationPolicy, StorageProviderPopulationPolicy,
            StorageProviderProtectionMode, StorageProviderSyncRootManager,
        };
        use windows::Storage::StorageFolder;
        use windows::Win32::Storage::CloudFilters::{
            CF_PIN_STATE_PINNED, CF_PIN_STATE_UNPINNED, CF_SET_PIN_FLAG_NONE, CfSetPinState,
        };
        use windows::core::HSTRING;

        if !StorageProviderSyncRootManager::IsSupported().unwrap_or(false) {
            return;
        }

        // Pick a disposable NTFS base directory (prefer D:\ if NTFS, else system temp).
        let base_dir = if crate::drives::validate_ntfs_path(Path::new(r"D:\")).is_ok() {
            PathBuf::from(r"D:\")
        } else if crate::drives::validate_ntfs_path(&std::env::temp_dir()).is_ok() {
            std::env::temp_dir()
        } else {
            return;
        };

        let tag_uuid = uuid::Uuid::now_v7();
        let short = &tag_uuid.simple().to_string()[..10];
        let probe_provider = format!("TeleMountVerify_{short}");
        let probe_provider_id = *tag_uuid.as_bytes();
        let dir1 = base_dir.join(format!("_tm_verify_shell_{short}_a"));
        let dir2 = base_dir.join(format!("_tm_verify_shell_{short}_b"));

        struct ProbeCleanupGuard {
            provider: String,
            dirs: Vec<PathBuf>,
        }
        impl Drop for ProbeCleanupGuard {
            fn drop(&mut self) {
                // First delete any files inside dirs while sync root/provider may still be valid,
                // then unregister WinRT + cldflt, then remove dirs.
                for d in &self.dirs {
                    if let Ok(rd) = std::fs::read_dir(d) {
                        for entry in rd.flatten() {
                            clear_readonly_recursive(&entry.path());
                            let _ = std::fs::remove_file(entry.path());
                        }
                    }
                }
                for d in &self.dirs {
                    let _ = unregister_sync_root_for_provider(&self.provider, d);
                }
                for d in &self.dirs {
                    clear_readonly_recursive(d);
                    let _ = std::fs::remove_dir_all(d);
                }
            }
        }
        let _cleanup = ProbeCleanupGuard {
            provider: probe_provider.clone(),
            dirs: vec![dir1.clone(), dir2.clone()],
        };

        #[derive(Default)]
        struct ProbeBackend {
            files: Mutex<HashMap<NodeId, Vec<u8>>>,
            fetch_calls: Mutex<Vec<(NodeId, u64, u64)>>,
            pin_events: Mutex<Vec<(NodeId, bool)>>,
            hydrated_bytes: Mutex<HashMap<NodeId, u64>>,
        }
        impl CfBackendPort for ProbeBackend {
            fn fetch_range(
                &self,
                node_id: NodeId,
                offset: u64,
                length: u64,
            ) -> BoxFuture<Result<Vec<u8>>> {
                self.fetch_calls
                    .lock()
                    .unwrap()
                    .push((node_id, offset, length));
                let data = self
                    .files
                    .lock()
                    .unwrap()
                    .get(&node_id)
                    .cloned()
                    .unwrap_or_default();
                let start = (offset as usize).min(data.len());
                let end = start.saturating_add(length as usize).min(data.len());
                let slice = data[start..end].to_vec();
                Box::pin(async move { Ok(slice) })
            }
            fn list_children(&self, _p: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn stat_by_path(&self, _r: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
                Box::pin(async { Ok(None) })
            }
            fn on_local_dirty(&self, _r: &str, _s: u64, _m: i64) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_local_mkdir(&self, _r: &str) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_local_rename(&self, _o: &str, _n: &str) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_local_delete(&self, _r: &str, _d: bool) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_pin_state_changed(&self, node_id: NodeId, pinned: bool) -> BoxFuture<Result<()>> {
                self.pin_events.lock().unwrap().push((node_id, pinned));
                Box::pin(async { Ok(()) })
            }
            fn record_access(&self, node_id: NodeId, bytes: u64) -> BoxFuture<Result<()>> {
                self.hydrated_bytes.lock().unwrap().insert(node_id, bytes);
                Box::pin(async { Ok(()) })
            }
            fn update_hydrated_bytes(&self, node_id: NodeId, bytes: u64) -> BoxFuture<Result<()>> {
                self.hydrated_bytes.lock().unwrap().insert(node_id, bytes);
                Box::pin(async { Ok(()) })
            }
            fn lru_dehydration_candidates(
                &self,
            ) -> BoxFuture<Result<Vec<DehydrationCandidate>>> {
                Box::pin(async { Ok(Vec::new()) })
            }
        }

        // Verify `\\?\`-prefixed sync root paths are stripped cleanly before calling WinRT.
        let verbatim_dir1 = PathBuf::from(format!(r"\\?\{}", dir1.display()));
        let mut cfg1 = SyncRootConfig::new(verbatim_dir1);
        cfg1.provider_name = probe_provider.clone();
        cfg1.provider_id = probe_provider_id;
        register_sync_root(&cfg1).expect("WinRT register_sync_root on dir1");

        // Verify WinRT SyncRootManager metadata on dir1.
        let plain_dir1 = crate::sidebar::strip_extended_win32_prefix(&dir1);
        let folder1 = StorageFolder::GetFolderFromPathAsync(&HSTRING::from(&plain_dir1))
            .expect("GetFolderFromPathAsync(dir1)")
            .join()
            .expect("join folder1");
        let info1 = StorageProviderSyncRootManager::GetSyncRootInformationForFolder(&folder1)
            .expect("GetSyncRootInformationForFolder(dir1)");
        let expected_winrt_id = crate::sidebar::winrt_sync_root_id(&probe_provider);
        assert_eq!(info1.Id().unwrap().to_string(), expected_winrt_id);
        assert_eq!(
            info1.DisplayNameResource().unwrap().to_string(),
            probe_provider
        );
        let icon_res = info1.IconResource().unwrap().to_string();
        assert!(icon_res.ends_with(",0"), "unexpected IconResource: {icon_res}");
        assert!(!icon_res.starts_with('"') && !icon_res.starts_with(r"\\?\"));
        assert!(info1.AllowPinning().unwrap());
        assert_eq!(
            info1.HydrationPolicy().unwrap(),
            StorageProviderHydrationPolicy::Partial
        );
        assert_eq!(
            info1.PopulationPolicy().unwrap(),
            StorageProviderPopulationPolicy::Full
        );
        assert_eq!(
            info1.ProtectionMode().unwrap(),
            StorageProviderProtectionMode::Personal
        );
        // Verify post-WinRT CfRegisterSyncRoot updated the root directory to InSync=1 with
        // on-demand population disabled (no FILE_ATTRIBUTE_RECALL_ON_OPEN) while keeping WinRT intact.
        {
            use windows::Win32::Storage::CloudFilters::{
                CF_IN_SYNC_STATE_IN_SYNC, CF_PLACEHOLDER_BASIC_INFO, CF_PLACEHOLDER_INFO_BASIC,
                CfGetPlaceholderInfo,
            };
            use windows::Win32::Storage::FileSystem::{
                CreateFileW, FILE_ATTRIBUTE_RECALL_ON_OPEN, FILE_ATTRIBUTE_TAG_INFO,
                FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT,
                FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
                FileAttributeTagInfo, GetFileInformationByHandleEx, OPEN_EXISTING,
            };
            use windows::core::PCWSTR;

            let wide = to_wide_null(&plain_dir1);
            let h = unsafe {
                CreateFileW(
                    PCWSTR::from_raw(wide.as_ptr()),
                    FILE_READ_ATTRIBUTES.0,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    None,
                    OPEN_EXISTING,
                    FILE_FLAG_BACKUP_SEMANTICS
                        | FILE_FLAG_OPEN_REPARSE_POINT
                        | FILE_FLAG_OPEN_NO_RECALL,
                    None,
                )
            }
            .expect("open sync root dir");
            let mut tag = FILE_ATTRIBUTE_TAG_INFO::default();
            unsafe {
                GetFileInformationByHandleEx(
                    h,
                    FileAttributeTagInfo,
                    (&mut tag as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
                    size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
                )
            }
            .expect("GetFileInformationByHandleEx on root");
            let mut buf = [0u64; 32];
            let mut returned = 0u32;
            unsafe {
                CfGetPlaceholderInfo(
                    h,
                    CF_PLACEHOLDER_INFO_BASIC,
                    buf.as_mut_ptr().cast(),
                    size_of_val(&buf) as u32,
                    Some(&mut returned),
                )
            }
            .expect("CfGetPlaceholderInfo(BASIC) on root");
            unsafe {
                let _ = windows::Win32::Foundation::CloseHandle(h);
            }
            let basic = unsafe { &*(buf.as_ptr().cast::<CF_PLACEHOLDER_BASIC_INFO>()) };
            assert_eq!(
                basic.InSyncState, CF_IN_SYNC_STATE_IN_SYNC,
                "sync root directory should be InSync=1 after post-WinRT CfRegisterSyncRoot update"
            );
            assert_eq!(
                tag.FileAttributes & FILE_ATTRIBUTE_RECALL_ON_OPEN.0,
                0,
                "sync root directory should have on-demand population disabled"
            );
        }

        // Connect SyncRootHandle and exercise placeholder creation, pin hydration, and "Free up space".
        let backend = Arc::new(ProbeBackend::default());
        let cloud_id = NodeId::new();
        let local_id = NodeId::new();
        let payload = vec![0x5Au8; 8192];
        backend
            .files
            .lock()
            .unwrap()
            .insert(cloud_id, payload.clone());

        let mut connect_cfg = cfg1.clone();
        connect_cfg.sync_root = dir1.clone();
        connect_cfg.debounce_ms = 100;
        let port_dyn: Arc<dyn CfBackendPort> = backend.clone();
        let mut handle = SyncRootHandle::connect(&connect_cfg, port_dyn.clone(), Handle::current())
            .expect("CfConnectSyncRoot after WinRT Register");

        // 1) Online-only cloud placeholder -> verify dehydrated state.
        let cloud_entry = RemoteNodeEntry {
            node_id: cloud_id,
            parent_id: None,
            name: "cloud.bin".to_string(),
            is_dir: false,
            size: payload.len() as u64,
            mtime_ms: 1_700_000_000_000,
            created_ms: 1_700_000_000_000,
        };
        handle
            .upsert_remote_placeholder("cloud.bin", &cloud_entry, true)
            .expect("create dehydrated cloud placeholder");
        let cloud_path = dir1.join("cloud.bin");
        let cloud_info = read_placeholder_pin_info(&cloud_path).expect("cloud pin info");
        assert!(cloud_info.is_placeholder && cloud_info.in_sync);
        assert!(cloud_info.recall_on_data_access);
        assert_eq!(physical_size_on_disk(&cloud_path).unwrap(), 0);

        // Wait past upsert's echo suppression window so SyncRootWatcher processes Explorer-like
        // attribute mutations automatically without manual handle_pin_attributes_for_path calls.
        tokio::time::sleep(DEFAULT_ECHO_GRACE + Duration::from_millis(200)).await;

        // 2) Simulate Explorer "Always keep on this device" on cloud.bin -> watcher / CfApi
        //    automatically hydrates & keeps PINNED state.
        {
            let h = open_no_recall_for_pin_state(&cloud_path).expect("open cloud for pin");
            unsafe { CfSetPinState(h.handle, CF_PIN_STATE_PINNED, CF_SET_PIN_FLAG_NONE, None) }
                .expect("CfSetPinState(PINNED)");
        }
        // Wait up to 3 s for automatic watcher + background pin hydration to complete.
        let mut hydrated_ok = false;
        for _ in 0..60 {
            if let Some(pinfo) = read_placeholder_pin_info(&cloud_path)
                && pinfo.pinned
                && !pinfo.recall_on_data_access
                && physical_size_on_disk(&cloud_path).unwrap_or(0) >= payload.len() as u64
                && backend
                    .hydrated_bytes
                    .lock()
                    .unwrap()
                    .get(&cloud_id)
                    .copied()
                    .unwrap_or(0)
                    >= payload.len() as u64
            {
                hydrated_ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            hydrated_ok,
            "pinned placeholder should automatically hydrate via watcher and keep PINNED state (pinfo={:?}, phys={:?})",
            read_placeholder_pin_info(&cloud_path),
            physical_size_on_disk(&cloud_path),
        );
        assert!(
            backend
                .pin_events
                .lock()
                .unwrap()
                .contains(&(cloud_id, true))
        );

        // 3) Hydrated local placeholder (`mark_in_sync`) -> simulate Explorer "Free up space"
        //    and verify SyncRootWatcher automatically dehydrates, clears UNPINNED, and zeroes hydrated_bytes.
        let local_path = dir1.join("local.bin");
        std::fs::write(&local_path, &payload).expect("write local.bin");
        handle
            .mark_in_sync("local.bin", local_id, false)
            .expect("mark_in_sync(local.bin)");
        let local_before = read_placeholder_pin_info(&local_path).expect("local pin info before");
        assert!(local_before.is_placeholder && local_before.in_sync);
        assert!(!local_before.recall_on_data_access);
        assert!(physical_size_on_disk(&local_path).unwrap() >= payload.len() as u64);

        tokio::time::sleep(DEFAULT_ECHO_GRACE + Duration::from_millis(200)).await;

        {
            let h = open_no_recall_for_pin_state(&local_path).expect("open local for unpin");
            unsafe { CfSetPinState(h.handle, CF_PIN_STATE_UNPINNED, CF_SET_PIN_FLAG_NONE, None) }
                .expect("CfSetPinState(UNPINNED)");
        }
        let mut dehydrated_ok = false;
        for _ in 0..60 {
            if let Some(pinfo) = read_placeholder_pin_info(&local_path)
                && pinfo.is_placeholder
                && pinfo.in_sync
                && pinfo.recall_on_data_access
                && !pinfo.unpinned
                && !pinfo.pinned
                && physical_size_on_disk(&local_path).unwrap_or(1) == 0
                && backend.hydrated_bytes.lock().unwrap().get(&local_id).copied() == Some(0)
            {
                dehydrated_ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            dehydrated_ok,
            "Free up space should automatically dehydrate local.bin and clear UNPINNED via watcher (pinfo={:?}, phys={:?}, hydrated={:?})",
            read_placeholder_pin_info(&local_path),
            physical_size_on_disk(&local_path),
            backend.hydrated_bytes.lock().unwrap().get(&local_id).copied(),
        );

        // 4) "Free up space" on an ALREADY-dehydrated placeholder also clears UNPINNED cleanly.
        let pin_states = Arc::new(Mutex::new(HashMap::new()));
        let echo = EchoSuppressor::new();
        {
            let h = open_no_recall_for_pin_state(&local_path).expect("open local for re-unpin");
            unsafe { CfSetPinState(h.handle, CF_PIN_STATE_UNPINNED, CF_SET_PIN_FLAG_NONE, None) }
                .expect("CfSetPinState(UNPINNED) on dehydrated file");
        }
        handle_pin_attributes_for_path(
            &dir1,
            "local.bin",
            &local_path,
            &echo,
            Some(handle.read_cache()),
            &pin_states,
            backend.as_ref(),
            Some(port_dyn),
        )
        .await;
        let local_after2 = read_placeholder_pin_info(&local_path).expect("local pin info 2");
        assert!(!local_after2.unpinned && local_after2.recall_on_data_access);

        // 4b) TOCTOU protection: calling dehydrate_and_clear_unpinned_file_blocking(..., true)
        //     or set_pin_state_unspecified_blocking(..., true) on a PINNED file is a strict no-op.
        let echo_toctou = EchoSuppressor::new();
        assert_eq!(
            dehydrate_and_clear_unpinned_file_blocking(&cloud_path, "cloud.bin", &echo_toctou, true),
            None,
            "require_unpinned must refuse to dehydrate or unpin a PINNED file"
        );
        assert!(
            !set_pin_state_unspecified_blocking(&cloud_path, "cloud.bin", &echo_toctou, true),
            "require_unpinned must refuse to clear pin state on a PINNED file"
        );
        let cloud_still_pinned = read_placeholder_pin_info(&cloud_path).expect("cloud still pinned");
        assert!(
            cloud_still_pinned.pinned && !cloud_still_pinned.recall_on_data_access,
            "PINNED file must remain pinned & hydrated after stale unpin attempt"
        );
        assert!(
            !echo_toctou.is_suppressed("cloud.bin"),
            "no-op unpin check must not install echo suppression"
        );

        // Remove cloud placeholders while provider is still connected so NTFS dir cleanup succeeds cleanly.
        let _ = handle.remove_remote_placeholder("cloud.bin", false);
        let _ = handle.remove_remote_placeholder("local.bin", false);

        handle.disconnect().expect("disconnect probe handle");
        drop(handle);

        // 5) Relocation: registering the same provider on dir2 unregisters dir1 cleanly.
        let mut cfg2 = SyncRootConfig::new(dir2.clone());
        cfg2.provider_name = probe_provider.clone();
        cfg2.provider_id = probe_provider_id;
        register_sync_root(&cfg2).expect("relocate WinRT register_sync_root to dir2");

        let plain_dir2 = crate::sidebar::strip_extended_win32_prefix(&dir2);
        let folder2 = StorageFolder::GetFolderFromPathAsync(&HSTRING::from(&plain_dir2))
            .expect("GetFolderFromPathAsync(dir2)")
            .join()
            .expect("join folder2");
        let info2 = StorageProviderSyncRootManager::GetSyncRootInformationForFolder(&folder2)
            .expect("GetSyncRootInformationForFolder(dir2)");
        assert_eq!(info2.Id().unwrap().to_string(), expected_winrt_id);
        assert!(
            StorageProviderSyncRootManager::GetSyncRootInformationForFolder(&folder1).is_err(),
            "old dir1 should no longer be registered after relocation to dir2"
        );

        // 6) Clean unregister + idempotent second unregister.
        unregister_sync_root_for_provider(&probe_provider, &dir2)
            .expect("unregister probe sync root");
        assert!(
            StorageProviderSyncRootManager::GetSyncRootInformationForId(&HSTRING::from(
                &expected_winrt_id
            ))
            .is_err(),
            "WinRT SyncRootManager entry should be removed after unregister"
        );
        unregister_sync_root_for_provider(&probe_provider, &dir2)
            .expect("second unregister should be idempotent");
    }
}
