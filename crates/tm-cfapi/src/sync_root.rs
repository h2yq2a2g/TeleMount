//! Safe Win32 Cloud Filter API (`cldapi.dll`) Sync Root wrapper, callbacks, and placeholder helpers.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tm_core::{
    DEFAULT_CACHE_LIMIT_BYTES, DEFAULT_CFAPI_DEBOUNCE_MS, DEFAULT_RAM_READ_BUFFER_BYTES,
    IgnoreMatcher, NodeId, Result, TmError,
};
use tokio::runtime::Handle;

use crate::echo::{DEFAULT_ECHO_GRACE, EchoSuppressor};
use crate::lru::SpaceManager;
use crate::port::{CfBackendPort, RemoteNodeEntry};
use crate::readahead::{CancelToken, DEFAULT_PREFETCH_BYTES, ReadAheadCache};
use crate::watcher::SyncRootWatcher;

/// Stable TeleMount Cloud Filter provider GUID bytes (`{51A2C9D0-4E8B-47B3-9F6A-2D1E0C8B7A02}`).
pub const TELEMOUNT_PROVIDER_ID: [u8; 16] = [
    0xD0, 0xC9, 0xA2, 0x51, 0x8B, 0x4E, 0xB3, 0x47, 0x9F, 0x6A, 0x2D, 0x1E, 0x0C, 0x8B, 0x7A, 0x02,
];

/// Configuration for registering and connecting a TeleMount Cloud Filter Sync Root.
#[derive(Debug, Clone)]
pub struct SyncRootConfig {
    pub sync_root: PathBuf,
    pub provider_name: String,
    pub provider_version: String,
    pub provider_id: [u8; 16],
    pub cache_limit_bytes: u64,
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
            prefetch_bytes: DEFAULT_PREFETCH_BYTES,
            ram_cache_bytes: DEFAULT_RAM_READ_BUFFER_BYTES,
            debounce_ms: DEFAULT_CFAPI_DEBOUNCE_MS,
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

/// Simple wildcard matcher for `FETCH_PLACEHOLDERS` patterns (`*`, `?`, case-insensitive).
pub(crate) fn matches_cf_pattern(pattern: &str, name: &str) -> bool {
    if is_full_dir_pattern(pattern) {
        return true;
    }
    let p: Vec<char> = pattern.to_ascii_lowercase().chars().collect();
    let n: Vec<char> = name.to_ascii_lowercase().chars().collect();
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

/// Registers `config.sync_root` with Windows Cloud Filter API after verifying NTFS volume backing.
#[cfg(windows)]
pub fn register_sync_root(config: &SyncRootConfig) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::{
        CF_HARDLINK_POLICY_NONE, CF_HYDRATION_POLICY,
        CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED,
        CF_HYDRATION_POLICY_MODIFIER_STREAMING_ALLOWED, CF_HYDRATION_POLICY_PARTIAL,
        CF_INSYNC_POLICY_PRESERVE_INSYNC_FOR_SYNC_ENGINE, CF_INSYNC_POLICY_TRACK_ALL,
        CF_PLACEHOLDER_MANAGEMENT_POLICY_DEFAULT, CF_POPULATION_POLICY, CF_POPULATION_POLICY_FULL,
        CF_POPULATION_POLICY_MODIFIER_NONE, CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT,
        CF_REGISTER_FLAG_UPDATE, CF_SYNC_POLICIES, CF_SYNC_REGISTRATION, CfRegisterSyncRoot,
    };
    use windows::core::PCWSTR;

    crate::drives::validate_ntfs_path(&config.sync_root)?;
    std::fs::create_dir_all(&config.sync_root)?;

    let root_w = to_wide_null(&config.sync_root.to_string_lossy());
    let name_w = to_wide_null(&config.provider_name);
    let ver_w = to_wide_null(&config.provider_version);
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
            CF_REGISTER_FLAG_UPDATE | CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT,
        )
    }
    .map_err(|e| {
        TmError::SyncRoot(format!(
            "CfRegisterSyncRoot('{}') failed: {e}",
            config.sync_root.display()
        ))
    })
}

/// Unregisters a previously registered Cloud Filter Sync Root.
#[cfg(windows)]
pub fn unregister_sync_root(sync_root: &Path) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::CfUnregisterSyncRoot;
    use windows::core::PCWSTR;

    let root_w = to_wide_null(&sync_root.to_string_lossy());
    unsafe { CfUnregisterSyncRoot(PCWSTR::from_raw(root_w.as_ptr())) }.map_err(|e| {
        TmError::SyncRoot(format!(
            "CfUnregisterSyncRoot('{}') failed: {e}",
            sync_root.display()
        ))
    })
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
    space_manager: Arc<SpaceManager>,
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
            CF_CALLBACK_TYPE_NONE, CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE_COMPLETION,
            CF_CALLBACK_TYPE_NOTIFY_DELETE, CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION,
            CF_CALLBACK_TYPE_NOTIFY_RENAME, CF_CONNECT_FLAG_BLOCK_SELF_IMPLICIT_HYDRATION,
            CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH, CfConnectSyncRoot,
        };
        use windows::core::PCWSTR;

        crate::drives::validate_ntfs_path(&config.sync_root)?;
        std::fs::create_dir_all(&config.sync_root)?;

        let echo = Arc::new(EchoSuppressor::new());
        let ignore = Arc::new(IgnoreMatcher::default_trash());
        let read_cache = Arc::new(ReadAheadCache::with_limits(
            Arc::clone(&backend),
            config.ram_cache_bytes,
            config.prefetch_bytes,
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
                Type: CF_CALLBACK_TYPE_NOTIFY_DEHYDRATE_COMPLETION,
                Callback: Some(cf_cb_notify_dehydrate_completion),
            },
            CF_CALLBACK_REGISTRATION {
                Type: CF_CALLBACK_TYPE_NONE,
                Callback: None,
            },
        ];

        let root_w = to_wide_null(&config.sync_root.to_string_lossy());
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

        let watcher = match SyncRootWatcher::start(
            config.sync_root.clone(),
            Some(config.debounce_ms),
            ignore,
            Arc::clone(&echo),
            backend,
            rt,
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
            space_manager,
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

    /// Creates, converts, or updates a placeholder from remote catalog metadata (echo-suppressed).
    #[cfg(windows)]
    pub fn upsert_remote_placeholder(
        &self,
        rel_path: &str,
        entry: &RemoteNodeEntry,
        dehydrate_if_synced: bool,
    ) -> Result<()> {
        use crate::identity::{PlaceholderIdentity, filetime_from_unix_ms};
        use windows::Win32::Storage::CloudFilters::{
            CF_CONVERT_FLAG_DEHYDRATE, CF_CONVERT_FLAG_MARK_IN_SYNC, CF_FS_METADATA,
            CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC, CF_PLACEHOLDER_CREATE_INFO,
            CF_PLACEHOLDER_STATE_IN_SYNC, CF_PLACEHOLDER_STATE_PLACEHOLDER,
            CF_UPDATE_FLAG_DEHYDRATE, CF_UPDATE_FLAG_MARK_IN_SYNC, CfConvertToPlaceholder,
            CfCreatePlaceholders, CfGetPlaceholderStateFromAttributeTag, CfUpdatePlaceholder,
        };
        use windows::Win32::Storage::FileSystem::{
            FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_PINNED,
            FILE_BASIC_INFO,
        };
        use windows::core::PCWSTR;

        let _guard = if entry.is_dir {
            self.echo.suppress_dir(rel_path, DEFAULT_ECHO_GRACE)
        } else {
            self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE)
        };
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
        std::fs::create_dir_all(parent)?;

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

        if !abs.exists() {
            let parent_w = to_wide_null(&parent.to_string_lossy());
            let name_w = to_wide_null(&file_name);
            let mut info = [CF_PLACEHOLDER_CREATE_INFO {
                RelativeFileName: PCWSTR::from_raw(name_w.as_ptr()),
                FsMetadata: fs_meta,
                FileIdentity: id_bytes.as_ptr().cast(),
                FileIdentityLength: id_bytes.len() as u32,
                Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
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

        if dehydrate_if_synced && !entry.is_dir {
            // Dehydration requires an exclusive oplock handle and !PINNED (plus IN_SYNC if already placeholder).
            let oplock = match open_exclusive_oplock_with_attrs(&abs, true, true) {
                Ok(h) => h,
                Err(OpenOplockError::Missing) => return Ok(()),
                Err(OpenOplockError::Locked) => {
                    return Err(TmError::SyncRoot(format!(
                        "exclusive oplock unavailable for dehydrating '{rel_path}'"
                    )));
                }
                Err(OpenOplockError::Other(msg)) => return Err(TmError::SyncRoot(msg)),
            };
            let state = unsafe {
                CfGetPlaceholderStateFromAttributeTag(oplock.attrs(), oplock.reparse_tag())
            };
            let pinned = (oplock.attrs() & FILE_ATTRIBUTE_PINNED.0) != 0;
            let is_placeholder = state.contains(CF_PLACEHOLDER_STATE_PLACEHOLDER);
            let can_dehydrate =
                !pinned && (!is_placeholder || state.contains(CF_PLACEHOLDER_STATE_IN_SYNC));
            let res = if is_placeholder {
                let mut flags = CF_UPDATE_FLAG_MARK_IN_SYNC;
                if can_dehydrate {
                    flags |= CF_UPDATE_FLAG_DEHYDRATE;
                }
                unsafe {
                    CfUpdatePlaceholder(
                        oplock.win32_handle(),
                        Some(&fs_meta),
                        Some(id_bytes.as_ptr().cast()),
                        id_bytes.len() as u32,
                        None,
                        flags,
                        None,
                        None,
                    )
                }
            } else {
                let mut flags = CF_CONVERT_FLAG_MARK_IN_SYNC;
                if can_dehydrate {
                    flags |= CF_CONVERT_FLAG_DEHYDRATE;
                }
                unsafe {
                    CfConvertToPlaceholder(
                        oplock.win32_handle(),
                        Some(id_bytes.as_ptr().cast()),
                        id_bytes.len() as u32,
                        flags,
                        None,
                        None,
                    )
                }
            };
            drop(oplock);
            return res.map_err(|e| {
                TmError::SyncRoot(format!("upsert placeholder '{rel_path}' failed: {e}"))
            });
        }

        let handle = open_no_recall_with_write_dac(&abs)?;
        let state = unsafe {
            CfGetPlaceholderStateFromAttributeTag(handle.attrs, handle.reparse_tag)
        };
        let res = if state.contains(CF_PLACEHOLDER_STATE_PLACEHOLDER) {
            unsafe {
                CfUpdatePlaceholder(
                    handle.handle,
                    Some(&fs_meta),
                    Some(id_bytes.as_ptr().cast()),
                    id_bytes.len() as u32,
                    None,
                    CF_UPDATE_FLAG_MARK_IN_SYNC,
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
        res.map_err(|e| TmError::SyncRoot(format!("upsert placeholder '{rel_path}' failed: {e}")))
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
    /// Existing hydrated content is preserved (`dehydrate_if_synced = false`). Entries with broken
    /// parent chains, cycles, or invalid path segments are skipped safely.
    pub fn reconcile_catalog_placeholders(&self, expected: &[RemoteNodeEntry]) -> Result<()> {
        let ordered = build_catalog_rel_paths(expected);
        for (rel_path, entry) in ordered {
            let _guard = if entry.is_dir {
                self.echo.suppress_dir(&rel_path, DEFAULT_ECHO_GRACE)
            } else {
                self.echo.suppress(&rel_path, DEFAULT_ECHO_GRACE)
            };
            self.upsert_remote_placeholder(&rel_path, entry, false)?;
        }
        Ok(())
    }

    /// Removes a local placeholder due to a remote deletion (echo-suppressed).
    pub fn remove_remote_placeholder(&self, rel_path: &str, is_dir: bool) -> Result<()> {
        let _guard = if is_dir {
            self.echo.suppress_dir(rel_path, DEFAULT_ECHO_GRACE)
        } else {
            self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE)
        };
        let abs = safe_join_rel_path(&self.sync_root, rel_path)?;
        if !abs.exists() {
            return Ok(());
        }
        if is_dir {
            std::fs::remove_dir_all(&abs)?;
        } else {
            std::fs::remove_file(&abs)?;
        }
        Ok(())
    }

    /// Renames or moves a local placeholder due to a remote rename/move (echo-suppressed).
    pub fn rename_remote_placeholder(&self, old_rel: &str, new_rel: &str) -> Result<()> {
        let old_abs = safe_join_rel_path(&self.sync_root, old_rel)?;
        let new_abs = safe_join_rel_path(&self.sync_root, new_rel)?;
        let is_dir = old_abs.is_dir();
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
        if !old_abs.exists() {
            return Ok(());
        }
        if let Some(parent) = new_abs.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::rename(&old_abs, &new_abs)?;
        Ok(())
    }

    /// Marks an existing file/directory as an `InSync` placeholder (converting first if needed).
    #[cfg(windows)]
    pub fn mark_in_sync(&self, rel_path: &str, node_id: NodeId, is_dir: bool) -> Result<()> {
        use crate::identity::PlaceholderIdentity;
        use windows::Win32::Storage::CloudFilters::{
            CF_CONVERT_FLAG_MARK_IN_SYNC, CF_IN_SYNC_STATE_IN_SYNC,
            CF_PLACEHOLDER_STATE_PLACEHOLDER, CF_SET_IN_SYNC_FLAG_NONE, CfConvertToPlaceholder,
            CfGetPlaceholderStateFromAttributeTag, CfSetInSyncState,
        };

        let _guard = if is_dir {
            self.echo.suppress_dir(rel_path, DEFAULT_ECHO_GRACE)
        } else {
            self.echo.suppress(rel_path, DEFAULT_ECHO_GRACE)
        };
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
        let (handle, _, _) = open_no_recall_with_attrs(&abs, false)?;
        let state = if pinned {
            CF_PIN_STATE_PINNED
        } else {
            CF_PIN_STATE_UNPINNED
        };
        let res = unsafe { CfSetPinState(handle, state, CF_SET_PIN_FLAG_NONE, None) };
        unsafe {
            let _ = windows::Win32::Foundation::CloseHandle(handle);
        }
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
#[cfg(windows)]
pub fn hydrate_placeholder_at(
    sync_root: &Path,
    rel_path: &str,
    offset: i64,
    length: i64,
) -> Result<()> {
    use windows::Win32::Storage::CloudFilters::{CF_HYDRATE_FLAG_NONE, CfHydratePlaceholder};

    let abs = safe_join_rel_path(sync_root, rel_path)?;
    let (handle, _, _) = open_no_recall_with_attrs(&abs, false)?;
    let res = unsafe { CfHydratePlaceholder(handle, offset, length, CF_HYDRATE_FLAG_NONE, None) };
    unsafe {
        let _ = windows::Win32::Foundation::CloseHandle(handle);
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

pub(crate) fn build_catalog_rel_paths(
    expected: &[RemoteNodeEntry],
) -> Vec<(String, &RemoteNodeEntry)> {
    let by_id: HashMap<NodeId, &RemoteNodeEntry> = expected.iter().map(|e| (e.node_id, e)).collect();
    let mut out = Vec::with_capacity(expected.len());

    for entry in expected {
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
impl Drop for ExclusiveOplockHandle {
    fn drop(&mut self) {
        use windows::Win32::Storage::CloudFilters::{CfCloseHandle, CfReleaseProtectedHandle};
        use windows::Win32::Storage::FileSystem::SetFileAttributesW;
        use windows::core::PCWSTR;
        unsafe {
            CfReleaseProtectedHandle(self.protected);
            CfCloseHandle(self.protected);
            if let Some((wide, orig_attrs)) = self.restore_readonly.take() {
                let _ = SetFileAttributesW(
                    PCWSTR::from_raw(wide.as_ptr()),
                    windows::Win32::Storage::FileSystem::FILE_FLAGS_AND_ATTRIBUTES(orig_attrs),
                );
            }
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

    let wide = to_wide_null(&path.to_string_lossy());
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
        use windows::Win32::Storage::FileSystem::{FILE_FLAGS_AND_ATTRIBUTES, SetFileAttributesW};
        use windows::core::PCWSTR;
        unsafe {
            let _ = CloseHandle(self.handle);
            if let Some((wide, orig_attrs)) = self.restore_readonly.take() {
                let _ = SetFileAttributesW(
                    PCWSTR::from_raw(wide.as_ptr()),
                    FILE_FLAGS_AND_ATTRIBUTES(orig_attrs),
                );
            }
        }
    }
}

/// Opens a file/directory without recall using `FILE_READ_ATTRIBUTES | WRITE_DAC`, allowing
/// `CfSetInSyncState`/`CfConvertToPlaceholder`/`CfUpdatePlaceholder` on `FILE_ATTRIBUTE_READONLY`
/// files (such as `.git/objects/*`). Falls back to clearing+restoring `FILE_ATTRIBUTE_READONLY` if needed.
#[cfg(windows)]
fn open_no_recall_with_write_dac(path: &Path) -> Result<NoRecallHandle> {
    use windows::Win32::Foundation::{CloseHandle, ERROR_ACCESS_DENIED};
    use windows::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_TAG_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAGS_AND_ATTRIBUTES,
        FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        FileAttributeTagInfo, GetFileAttributesW, GetFileInformationByHandleEx,
        INVALID_FILE_ATTRIBUTES, OPEN_EXISTING, SetFileAttributesW, WRITE_DAC,
    };
    use windows::core::PCWSTR;

    let access = FILE_READ_ATTRIBUTES.0 | WRITE_DAC.0;
    let wide = to_wide_null(&path.to_string_lossy());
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
fn open_no_recall_with_attrs(
    path: &Path,
    write_access: bool,
) -> Result<(windows::Win32::Foundation::HANDLE, u32, u32)> {
    use windows::Win32::Foundation::{CloseHandle, GENERIC_READ, GENERIC_WRITE};
    use windows::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_TAG_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, FileAttributeTagInfo, GetFileInformationByHandleEx,
        OPEN_EXISTING,
    };
    use windows::core::PCWSTR;

    let access = if write_access {
        GENERIC_READ.0 | GENERIC_WRITE.0
    } else {
        GENERIC_READ.0
    };
    let wide = to_wide_null(&path.to_string_lossy());
    let handle = unsafe {
        CreateFileW(
            PCWSTR::from_raw(wide.as_ptr()),
            access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_OPEN_NO_RECALL,
            None,
        )
    }
    .map_err(|e| TmError::SyncRoot(format!("CreateFileW('{}') failed: {e}", path.display())))?;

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
        }
        return Err(TmError::SyncRoot(format!(
            "GetFileInformationByHandleEx('{}') failed: {err}",
            path.display()
        )));
    }
    Ok((handle, info.FileAttributes, info.ReparseTag))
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
                Buffer: std::ptr::null(),
                Offset: offset as i64,
                Length: remaining_len as i64,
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
                windows::Win32::Foundation::STATUS_CLOUD_FILE_UNSUCCESSFUL,
            ) {
                tracing::warn!(error = %err, "CfExecute(TRANSFER_DATA) failed on missing identity");
            }
            return;
        };

        let (aligned_start, aligned_len) =
            crate::readahead::align_range_to_blocks(req_offset, req_len, file_size);
        let cancel_token = ctx.cancels.register(transfer_key, request_key);
        let read_cache = Arc::clone(&ctx.read_cache);
        let backend = Arc::clone(&ctx.backend);
        let cancels = Arc::clone(&ctx.cancels);

        ctx.rt.spawn(async move {
            use windows::Win32::Foundation::{
                STATUS_CANCELLED, STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS,
            };
            use windows::Win32::Storage::CloudFilters::CfReportProviderProgress;

            const STREAM_CHUNK_BYTES: u64 = 1024 * 1024; // 1 MiB slices (4 x 256 KiB blocks)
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
                        STATUS_CANCELLED,
                    ) {
                        tracing::warn!(node_id = %identity.node_id, offset, error = %err, "CfExecute(TRANSFER_DATA cancel) failed");
                    }
                    ok = false;
                    break;
                }
                let step = remaining.min(STREAM_CHUNK_BYTES);
                match read_cache
                    .read_aligned_range(identity.node_id, offset, step, file_size, Some(&cancel_token))
                    .await
                {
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
                            STATUS_CANCELLED,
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
                let _ = backend
                    .record_access(identity.node_id, completed.max(0) as u64)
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
        let is_dir = params
            .Anonymous
            .Delete
            .Flags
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

            let status = match rel_path {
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
        let backend = Arc::clone(&ctx.backend);

        ctx.rt.spawn(async move {
            use windows::Win32::Foundation::{STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_SUCCESS};
            use windows::Win32::Storage::CloudFilters::{
                CF_OPERATION_ACK_RENAME_FLAG_NONE, CF_OPERATION_INFO, CF_OPERATION_PARAMETERS,
                CF_OPERATION_PARAMETERS_0, CF_OPERATION_PARAMETERS_0_6,
                CF_OPERATION_TYPE_ACK_RENAME, CfExecute,
            };

            let suppressed = old_rel.as_deref().is_some_and(|p| echo.is_suppressed(p))
                || new_rel.as_deref().is_some_and(|p| echo.is_suppressed(p));

            let status = if suppressed {
                STATUS_SUCCESS
            } else {
                let res = match (src_in_scope, dst_in_scope, old_rel, new_rel) {
                    (true, true, Some(old_r), Some(new_r)) => {
                        backend.on_local_rename(&old_r, &new_r).await
                    }
                    (true, false, Some(old_r), _) => backend.on_local_delete(&old_r, is_dir).await,
                    (false, true, _, Some(new_r)) if is_dir => backend.on_local_mkdir(&new_r).await,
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
            let _ = CfExecute(&op_info, &mut op_params);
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
        let identity = callback_identity(info);
        let backend = Arc::clone(&ctx.backend);
        let pin_states = Arc::clone(&ctx.pin_states);

        ctx.rt.spawn(async move {
            use windows::Win32::Storage::FileSystem::{
                FILE_ATTRIBUTE_PINNED, FILE_ATTRIBUTE_UNPINNED, GetFileAttributesW,
                INVALID_FILE_ATTRIBUTES,
            };
            use windows::core::PCWSTR;

            if let Some(id) = identity {
                let wide = to_wide_null(&abs.to_string_lossy());
                let attrs = GetFileAttributesW(PCWSTR::from_raw(wide.as_ptr()));
                if attrs != INVALID_FILE_ATTRIBUTES {
                    let pinned = (attrs & FILE_ATTRIBUTE_PINNED.0) != 0;
                    let explicitly_unpinned = (attrs & FILE_ATTRIBUTE_UNPINNED.0) != 0;
                    let should_persist = {
                        let mut guard = pin_states.lock().expect("pin_states lock poisoned");
                        let prev = guard.get(&id.node_id).copied();
                        if prev == Some(pinned) {
                            false
                        } else if prev.is_none() && !pinned && !explicitly_unpinned {
                            guard.insert(id.node_id, false);
                            false
                        } else {
                            guard.insert(id.node_id, pinned);
                            true
                        }
                    };
                    if should_persist {
                        let _ = backend.on_pin_state_changed(id.node_id, pinned).await;
                    }
                }
            }
            if !crate::watcher::is_in_sync_placeholder(&abs)
                && let Ok(meta) = std::fs::symlink_metadata(&abs)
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
            ctx.rt.spawn(async move {
                let _ = backend.update_hydrated_bytes(id.node_id, 0).await;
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
}
