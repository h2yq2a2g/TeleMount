//! Application runtime state coordinating onboarding, active vault lifecycle, CfApi, and LocalSync.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tauri::{AppHandle, Emitter, Manager};
use tm_cfapi::{
    RemoteNodeEntry, SyncRootConfig, SyncRootHandle, TELEMOUNT_DISPLAY_NAME,
    TELEMOUNT_SYNC_ROOT_ID, register_explorer_sidebar, register_sync_root,
    register_sync_root_manager, unregister_explorer_sidebar, unregister_sync_root,
    unregister_sync_root_manager, validate_ntfs_path,
};
use tm_core::{
    AccountId, AccountRecord, AccountRole, BootstrapPointer, ConflictId, Language, LocalConfig,
    NodeId, OnboardingState, OnboardingStep, Result, TM2B_KEY_SIZE, TM2B_SALT_SIZE, TmError,
};
use tm_crypto::{MasterKeys, dpapi_protect, dpapi_unprotect};
use tm_db::{Database, ROOT_NODE_ID};
use tm_engine::{DbSessionPersistence, RemoteChangeEvent, RemoteChangeHook, StorageEngine};
use tm_localsync::{LocalSyncConfig, LocalSyncManager};
use tm_tg::{ConnectionState, GrammersConfig, GrammersTransport, TgPool, TgTransport};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::adapters::{
    CfSlot, EngineCfPort, EngineLocalSyncPort, LocalSyncSlot, ensure_dir_path_with_ops_and_cf,
    notify_local_sync_paths,
};
use crate::bootstrap::{default_bootstrap_path, load_bootstrap, save_bootstrap, unix_now_ms};
use crate::dto::{AppSettings, TgAuthStep, UpdateInfo};

pub const KV_VAULT_MASTER_KEY_DPAPI: &str = "vault.dpapi_master_key";
pub const KV_VAULT_SALT_HEX: &str = "vault.salt_hex";
pub const KV_GLOBAL_IGNORE_JSON: &str = "localsync.global_ignore_json";
pub const KV_MD_SYNC_ENABLED: &str = "sync.multi_device_enabled";
pub const KV_MD_SYNC_INTERVAL_SECS: &str = "sync.multi_device_interval_secs";
pub const DEFAULT_MD_SYNC_INTERVAL_SECS: u64 = 30;
pub(crate) const AUTH_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// Pending in-flight Telegram login session (QR or Phone + OTP + 2FA).
pub struct PendingAuthSession {
    pub account_id: AccountId,
    pub transport: Arc<GrammersTransport>,
    pub persistence: Arc<DbSessionPersistence>,
    pub role: AccountRole,
    pub label: String,
    pub api_id: i32,
    pub api_hash: String,
    pub phone_hint: Option<String>,
    pub step: TgAuthStep,
    pub password_hint: Option<String>,
    /// Authoritative 64-bit channel metadata captured during `tg_list_channels` /
    /// `tg_create_private_channel` so `tg_select_channel` never relies on a JS round-trip.
    pub known_channels: HashMap<i64, tm_tg::ChannelInfo>,
}

/// Active unlocked vault runtime owning database, storage engine, CfApi handle, and background loops.
pub struct ActiveRuntime {
    pub db: Arc<Database>,
    pub engine: Arc<StorageEngine>,
    pub cf_handle: CfSlot,
    pub cf_port: Arc<EngineCfPort>,
    pub local_sync: Arc<LocalSyncManager>,
    pub sync_root: PathBuf,
    pub data_dir: PathBuf,
    pub bg_handle: Mutex<Option<JoinHandle<()>>>,
    pub periodic_handle: Mutex<Option<JoinHandle<()>>>,
    pub lru_handle: Mutex<Option<JoinHandle<()>>>,
    pub startup_probe_handle: Mutex<Option<JoinHandle<()>>>,
    pub ls_status_handle: Mutex<Option<JoinHandle<()>>>,
}

impl ActiveRuntime {
    pub fn is_sync_root_mounted(&self) -> bool {
        self.cf_handle
            .read()
            .map(|g| g.is_some())
            .unwrap_or(false)
    }

    /// Tears down background tasks (awaiting cancellation), LocalSync watchers, CfApi handle,
    /// and flushes pending data.
    pub async fn shutdown(&self) {
        let handles: Vec<JoinHandle<()>> = [
            self.startup_probe_handle.lock().ok().and_then(|mut g| g.take()),
            self.ls_status_handle.lock().ok().and_then(|mut g| g.take()),
            self.bg_handle.lock().ok().and_then(|mut g| g.take()),
            self.periodic_handle.lock().ok().and_then(|mut g| g.take()),
            self.lru_handle.lock().ok().and_then(|mut g| g.take()),
        ]
        .into_iter()
        .flatten()
        .collect();
        for h in &handles {
            h.abort();
        }
        for h in handles {
            let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
        }
        self.local_sync.stop_watching();
        if let Ok(mut g) = self.cf_handle.write()
            && let Some(mut handle) = g.take()
            && let Err(err) = handle.disconnect()
        {
            warn!(error = %err, "CfApi disconnect failed during shutdown");
        }
        let _ = self.engine.shutdown_flush().await;
    }

    /// Reconciles local CfApi placeholders against the full active SQLite catalog (echo-suppressed).
    pub fn reconcile_catalog_placeholders(&self) -> Result<()> {
        let entries = collect_active_remote_entries(&self.db)?;
        let Ok(guard) = self.cf_handle.read() else {
            return Err(TmError::Internal("cf_handle rwlock poisoned".into()));
        };
        let Some(handle) = guard.as_ref() else {
            return Ok(());
        };
        handle.reconcile_catalog_placeholders(&entries)
    }

    /// Retries any local files left in `Dirty` or `Error` state AND runs a bounded CfApi
    /// `scan_dirty_local_entries()` disk->DB upload pass so files created while paused/offline
    /// or before restart are reliably uploaded.
    pub async fn retry_dirty_nodes(&self) {
        if self.engine.is_paused() {
            return;
        }
        let mut to_retry = Vec::new();
        for st in [tm_core::SyncState::Dirty, tm_core::SyncState::Error] {
            if let Ok(rows) = self.db.list_nodes_by_sync_state(st) {
                to_retry.extend(rows);
            }
        }
        let mut seen_rel = HashSet::new();
        for row in to_retry {
            if self.engine.is_paused() {
                return;
            }
            let Ok(Some(node)) = self.db.get_node(row.node_id) else {
                continue;
            };
            if node.is_dir || node.deleted_at.is_some() {
                continue;
            }
            let Ok(full) = self.db.get_node_path(node.node_id) else {
                continue;
            };
            let rel = full.trim_start_matches('/').to_string();
            if rel.is_empty() {
                continue;
            }
            let abs = self.sync_root.join(rel.replace('/', "\\"));
            let Ok(meta) = std::fs::metadata(&abs) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            let mtime = meta
                .modified()
                .ok()
                .and_then(|st| st.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or_else(unix_now_ms);
            seen_rel.insert(rel.to_lowercase());
            if let Err(err) = self
                .cf_port
                .upload_local_dirty_path(&rel, meta.len(), mtime, true)
                .await
            {
                warn!(node_id = %node.node_id, path = %rel, error = %err, "retry of dirty/error node failed");
            }
        }

        // Bounded disk->DB scan of Sync Root for any brand-new or unconverted local entries.
        let cf_slot = Arc::clone(&self.cf_handle);
        let dirty_entries = tokio::task::spawn_blocking(move || {
            cf_slot
                .read()
                .ok()
                .and_then(|g| g.as_ref().map(|h| h.scan_dirty_local_entries()))
                .unwrap_or_default()
        })
        .await
        .unwrap_or_default();

        for entry in dirty_entries {
            if self.engine.is_paused() {
                break;
            }
            if entry.is_dir {
                let now_ms = unix_now_ms();
                if let Err(err) = ensure_dir_path_with_ops_and_cf(
                    &self.db,
                    &entry.rel_path,
                    now_ms,
                    Some(&self.cf_handle),
                    true,
                ) {
                    warn!(path = %entry.rel_path, error = %err, "dirty scan mkdir failed");
                } else {
                    self.local_sync
                        .notify_remote_paths_changed(std::slice::from_ref(&entry.rel_path));
                }
            } else {
                if seen_rel.contains(&entry.rel_path.to_lowercase()) {
                    continue;
                }
                if let Err(err) = self
                    .cf_port
                    .upload_local_dirty_path(&entry.rel_path, entry.size, entry.mtime_ms, true)
                    .await
                {
                    warn!(path = %entry.rel_path, error = %err, "dirty scan file upload failed");
                }
            }
        }
    }
}

/// Shared Tauri managed application state.
pub struct AppState {
    pub bootstrap_path: PathBuf,
    pub db_handle: RwLock<Option<Arc<Database>>>,
    pub active: RwLock<Option<Arc<ActiveRuntime>>>,
    pub runtime_lock: AsyncMutex<()>,
    pub shutdown_lock: AsyncMutex<()>,
    pub auth_sessions: AsyncMutex<HashMap<String, PendingAuthSession>>,
    pub pending_primary_account: RwLock<Option<AccountId>>,
    pub pending_storage: RwLock<Option<(PathBuf, PathBuf, u64)>>,
    pub pending_language: RwLock<Option<Language>>,
    pub latest_update: RwLock<Option<UpdateInfo>>,
    pub quitting: AtomicBool,
    pub booting: AtomicBool,
    pub app_handle: RwLock<Option<AppHandle>>,
    pub sync_wake: Arc<Notify>,
    pub boot_task: Mutex<Option<tauri::async_runtime::JoinHandle<()>>>,
}

impl AppState {
    /// Creates application state using `%LocalAppData%\TeleMount\bootstrap.json`.
    pub fn new_default() -> Self {
        Self::with_bootstrap_path(default_bootstrap_path())
    }

    /// Creates application state with an explicit bootstrap file path (used by tests).
    pub fn with_bootstrap_path(bootstrap_path: PathBuf) -> Self {
        Self {
            bootstrap_path,
            db_handle: RwLock::new(None),
            active: RwLock::new(None),
            runtime_lock: AsyncMutex::new(()),
            shutdown_lock: AsyncMutex::new(()),
            auth_sessions: AsyncMutex::new(HashMap::new()),
            pending_primary_account: RwLock::new(None),
            pending_storage: RwLock::new(None),
            pending_language: RwLock::new(None),
            latest_update: RwLock::new(None),
            quitting: AtomicBool::new(false),
            booting: AtomicBool::new(false),
            app_handle: RwLock::new(None),
            sync_wake: Arc::new(Notify::new()),
            boot_task: Mutex::new(None),
        }
    }

    pub fn set_app_handle(&self, handle: AppHandle) {
        if let Ok(mut g) = self.app_handle.write() {
            *g = Some(handle);
        }
    }

    pub fn get_app_handle(&self) -> Option<AppHandle> {
        self.app_handle.read().ok().and_then(|g| g.clone())
    }

    pub fn is_quitting(&self) -> bool {
        self.quitting.load(Ordering::Acquire)
    }

    pub fn mark_quitting(&self) {
        self.quitting.store(true, Ordering::Release);
    }

    pub fn is_booting(&self) -> bool {
        self.booting.load(Ordering::Acquire)
    }

    pub fn set_pending_language(&self, language: Language) {
        if let Ok(mut g) = self.pending_language.write() {
            *g = Some(language);
        }
    }

    pub fn pending_language(&self) -> Option<Language> {
        self.pending_language.read().ok().and_then(|g| *g)
    }

    /// Returns the persisted DB language, falling back to pending Step-1 language and then EN.
    pub fn effective_language(&self) -> Language {
        self.open_or_get_db()
            .ok()
            .flatten()
            .and_then(|db| db.load_local_config().ok().flatten())
            .map(|c| c.language)
            .or_else(|| self.pending_language())
            .unwrap_or(Language::En)
    }

    pub fn active_runtime(&self) -> Option<Arc<ActiveRuntime>> {
        self.active.read().ok().and_then(|g| g.clone())
    }

    /// Aborts and awaits any in-flight startup `boot_task` so lifecycle transitions
    /// (`relocate_storage`, `restore_vault_from_snapshot`, `init_new_vault`, `shutdown_gracefully`)
    /// can never be clobbered by a slow background boot.
    pub async fn abort_and_await_boot_task(&self) {
        if let Some(boot) = self.boot_task.lock().ok().and_then(|mut g| g.take()) {
            boot.abort();
            let _ = tokio::time::timeout(Duration::from_secs(2), boot).await;
        }
        self.booting.store(false, Ordering::Release);
    }

    /// Drains all active in-flight Telegram login sessions and shuts down their transports.
    pub async fn cleanup_auth_sessions(&self) {
        let sessions: Vec<PendingAuthSession> = {
            let mut g = self.auth_sessions.lock().await;
            g.drain().map(|(_, s)| s).collect()
        };
        if let Ok(mut g) = self.pending_primary_account.write() {
            *g = None;
        }
        for s in sessions {
            s.transport.shutdown().await;
        }
    }

    /// Flushes and disconnects the active runtime before `update.install` WITHOUT setting
    /// `quitting = true`, so a failed installer launch can cleanly re-activate the vault.
    pub async fn suspend_runtime_for_update(&self) {
        self.abort_and_await_boot_task().await;
        let _rt_guard = self.runtime_lock.lock().await;
        if let Some(rt) = self.active.write().ok().and_then(|mut g| g.take()) {
            rt.shutdown().await;
        }
        self.cleanup_auth_sessions().await;
    }

    pub fn open_or_get_db(&self) -> Result<Option<Arc<Database>>> {
        if let Some(rt) = self.active_runtime() {
            return Ok(Some(Arc::clone(&rt.db)));
        }
        if let Ok(g) = self.db_handle.read()
            && let Some(db) = g.as_ref()
        {
            return Ok(Some(Arc::clone(db)));
        }
        if let Some(ptr) = load_bootstrap(&self.bootstrap_path)? {
            let db_path = ptr.data_dir.join(tm_core::DB_FILE_NAME);
            if db_path.exists() {
                let db = Arc::new(Database::open(&db_path)?);
                if let Ok(mut g) = self.db_handle.write() {
                    *g = Some(Arc::clone(&db));
                }
                return Ok(Some(db));
            }
        }
        Ok(None)
    }

    /// Saves storage paths into `bootstrap.json` (`< 1 KB`) and initializes `<data_dir>\telemount.db`.
    pub fn configure_storage(
        &self,
        sync_root: PathBuf,
        data_dir: PathBuf,
        cache_limit_bytes: u64,
    ) -> Result<Arc<Database>> {
        std::fs::create_dir_all(&sync_root)?;
        std::fs::create_dir_all(&data_dir)?;
        let ptr = BootstrapPointer::new(data_dir.clone(), sync_root.clone(), unix_now_ms());
        save_bootstrap(&self.bootstrap_path, &ptr)?;

        let db_path = data_dir.join(tm_core::DB_FILE_NAME);
        let db = Arc::new(Database::open(&db_path)?);
        let mut cfg = db.load_local_config()?.unwrap_or_else(|| LocalConfig {
            device_name: default_device_name(),
            ..Default::default()
        });
        cfg.sync_root = sync_root.clone();
        cfg.data_dir = data_dir.clone();
        cfg.cache_limit_bytes = cache_limit_bytes;
        if let Some(lang) = self.pending_language() {
            cfg.language = lang;
        }
        db.save_local_config(&cfg)?;

        if let Ok(mut g) = self.pending_storage.write() {
            *g = Some((sync_root, data_dir, cache_limit_bytes));
        }
        if let Ok(mut g) = self.db_handle.write() {
            *g = Some(Arc::clone(&db));
        }
        Ok(db)
    }

    /// Stores the derived `MasterKeys` + `vault_salt` DPAPI-protected inside SQLite.
    pub fn persist_vault_keys(
        db: &Database,
        keys: &MasterKeys,
        vault_salt: &[u8; TM2B_SALT_SIZE],
    ) -> Result<()> {
        let sealed = dpapi_protect(keys.master_key())?;
        db.set_local_kv(KV_VAULT_MASTER_KEY_DPAPI, &hex_encode(&sealed))?;
        db.set_local_kv(KV_VAULT_SALT_HEX, &hex_encode(vault_salt))?;
        Ok(())
    }

    /// Loads DPAPI-protected `MasterKeys` + `vault_salt` from SQLite, if initialized.
    pub fn load_vault_keys(db: &Database) -> Result<Option<(MasterKeys, [u8; TM2B_SALT_SIZE])>> {
        let Some(sealed_hex) = db.get_local_kv(KV_VAULT_MASTER_KEY_DPAPI)? else {
            return Ok(None);
        };
        let Some(salt_hex) = db.get_local_kv(KV_VAULT_SALT_HEX)? else {
            return Ok(None);
        };
        let sealed = hex_decode(&sealed_hex)?;
        let raw_key = dpapi_unprotect(&sealed)?;
        if raw_key.len() != TM2B_KEY_SIZE {
            return Err(TmError::Crypto(format!(
                "unsealed master key has invalid length {}",
                raw_key.len()
            )));
        }
        let mut mk = [0u8; TM2B_KEY_SIZE];
        mk.copy_from_slice(&raw_key);
        let salt_vec = hex_decode(&salt_hex)?;
        if salt_vec.len() != TM2B_SALT_SIZE {
            return Err(TmError::Crypto("invalid vault salt length".into()));
        }
        let mut salt = [0u8; TM2B_SALT_SIZE];
        salt.copy_from_slice(&salt_vec);
        Ok(Some((MasterKeys::from_master_key(mk), salt)))
    }

    /// Attempts to unlock and start the full vault runtime from `bootstrap.json` on startup.
    pub async fn try_auto_activate(&self, rt_handle: Handle) -> Result<bool> {
        self.booting.store(true, Ordering::Release);
        struct BootGuard<'a>(&'a AtomicBool);
        impl Drop for BootGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _boot_guard = BootGuard(&self.booting);

        let _rt_guard = self.runtime_lock.lock().await;
        let Some(ptr) = load_bootstrap(&self.bootstrap_path)? else {
            return Ok(false);
        };
        let db_path = ptr.data_dir.join(tm_core::DB_FILE_NAME);
        if !db_path.exists() {
            return Ok(false);
        }
        let db = Arc::new(Database::open(&db_path)?);
        if let Ok(mut g) = self.db_handle.write() {
            *g = Some(Arc::clone(&db));
        }
        let Some((keys, salt)) = Self::load_vault_keys(&db)? else {
            return Ok(false);
        };
        let Some(primary) = db.get_primary_account()? else {
            return Ok(false);
        };
        if primary.channel_id == 0 {
            return Ok(false);
        }
        self.activate_runtime_locked(db, Arc::new(keys), salt, ptr.sync_root, ptr.data_dir, rt_handle)
            .await?;
        Ok(true)
    }

    /// Starts `TgPool`, `StorageEngine`, `CfApi` Sync Root + Explorer sidebar, `LocalSyncManager`,
    /// and background workers for an initialized vault (serialized via `runtime_lock`).
    pub async fn activate_runtime(
        &self,
        db: Arc<Database>,
        keys: Arc<MasterKeys>,
        vault_salt: [u8; TM2B_SALT_SIZE],
        sync_root: PathBuf,
        data_dir: PathBuf,
        rt_handle: Handle,
    ) -> Result<Arc<ActiveRuntime>> {
        let _rt_guard = self.runtime_lock.lock().await;
        self.activate_runtime_locked(db, keys, vault_salt, sync_root, data_dir, rt_handle)
            .await
    }

    /// Internal runtime activation helper; callers MUST hold `self.runtime_lock`.
    pub(crate) async fn activate_runtime_locked(
        &self,
        db: Arc<Database>,
        keys: Arc<MasterKeys>,
        vault_salt: [u8; TM2B_SALT_SIZE],
        sync_root: PathBuf,
        data_dir: PathBuf,
        rt_handle: Handle,
    ) -> Result<Arc<ActiveRuntime>> {
        if self.is_quitting() {
            return Err(TmError::Paused);
        }
        // Tear down any existing runtime cleanly first.
        if let Some(prev) = self.active.write().ok().and_then(|mut g| g.take()) {
            prev.shutdown().await;
        }
        if self.is_quitting() {
            return Err(TmError::Paused);
        }

        let cfg = db.load_local_config()?.unwrap_or_else(|| LocalConfig {
            sync_root: sync_root.clone(),
            data_dir: data_dir.clone(),
            device_name: default_device_name(),
            ..Default::default()
        });
        let vault_settings = db.load_vault_settings()?;

        let tg_pool = Arc::new(TgPool::new());
        tg_pool.set_rate_limits(cfg.up_limit_kbps, cfg.down_limit_kbps);
        if let Some(ref proxy) = cfg.proxy_url {
            let _ = tg_pool.set_proxy_url(Some(proxy.clone()));
        }

        // Attach enabled transports immediately in `Connecting` state WITHOUT blocking cold boot
        // on sequential 15s x N Telegram auth probes; concurrent probing runs in the background.
        let mut probe_targets: Vec<(AccountRecord, Arc<dyn TgTransport>)> = Vec::new();
        for acc in db.list_accounts()? {
            if !acc.enabled {
                continue;
            }
            if self.is_quitting() {
                tg_pool.shutdown_all().await;
                return Err(TmError::Paused);
            }
            match connect_account_transport(&db, &acc, cfg.proxy_url.clone()).await {
                Ok(tr) => {
                    tg_pool.insert(acc.account_id, acc.role, Arc::clone(&tr));
                    probe_targets.push((acc, tr));
                }
                Err(err) => {
                    warn!(account_id = %acc.account_id, error = %err, "failed to attach account transport on startup");
                    crate::append_startup_log(
                        "WARN",
                        &format!("account {} transport init failed: {err}", acc.account_id),
                    );
                }
            }
        }
        if self.is_quitting() {
            tg_pool.shutdown_all().await;
            return Err(TmError::Paused);
        }

        // Seed already-known unresolved conflict IDs so startup does not re-toast old conflicts.
        let initial_conflicts: HashSet<ConflictId> = db
            .list_sync_conflicts(true)
            .unwrap_or_default()
            .into_iter()
            .map(|c| c.conflict_id)
            .collect();
        let notified_conflicts = Arc::new(Mutex::new(initial_conflicts));

        let cf_slot: CfSlot = Arc::new(RwLock::new(None));
        let local_sync_slot: LocalSyncSlot = Arc::new(RwLock::new(None));

        let cf_slot_hook = Arc::clone(&cf_slot);
        let db_hook = Arc::clone(&db);
        let sync_root_hook = sync_root.clone();
        let ls_slot_hook = Arc::clone(&local_sync_slot);
        let app_hook = self.get_app_handle();
        let notified_hook = Arc::clone(&notified_conflicts);
        let remote_hook: RemoteChangeHook = Arc::new(move |evt| {
            let check_conflicts = matches!(evt, RemoteChangeEvent::FileUpdated { .. });
            handle_remote_change_event(
                &cf_slot_hook,
                &db_hook,
                &sync_root_hook,
                &ls_slot_hook,
                evt,
            );
            if check_conflicts {
                emit_new_conflicts(&db_hook, app_hook.as_ref(), &notified_hook);
            }
        });

        let engine = Arc::new(StorageEngine::new(
            Arc::clone(&db),
            keys,
            vault_salt,
            tg_pool,
            &data_dir,
            Some(remote_hook),
        )?);

        // Register & connect Windows Cloud Filter API Sync Root (non-fatal fallback when not NTFS).
        if let Err(err) = std::fs::create_dir_all(&sync_root) {
            warn!(error = %err, "failed to create sync root directory");
        }
        let cf_port = Arc::new(
            EngineCfPort::new(Arc::clone(&engine), sync_root.clone())
                .with_cf_slot(Arc::clone(&cf_slot))
                .with_local_sync_slot(Arc::clone(&local_sync_slot)),
        );
        let cf_cfg = SyncRootConfig::new(sync_root.clone())
            .with_cache_limit_bytes(cfg.cache_limit_bytes)
            .with_read_ahead_bytes(vault_settings.read_ahead_bytes);
        let cf_handle = match register_sync_root(&cf_cfg).and_then(|()| {
            let _ = register_sync_root_manager(
                TELEMOUNT_SYNC_ROOT_ID,
                TELEMOUNT_DISPLAY_NAME,
                &sync_root,
                None,
            );
            let _ = register_explorer_sidebar(&sync_root, None);
            let port_dyn: Arc<dyn tm_cfapi::CfBackendPort> = cf_port.clone();
            SyncRootHandle::connect(&cf_cfg, port_dyn, rt_handle.clone())
        }) {
            Ok(h) => {
                info!(sync_root = %sync_root.display(), "CfApi Sync Root mounted");
                Some(h)
            }
            Err(err) => {
                warn!(sync_root = %sync_root.display(), error = %err, "CfApi mount unavailable; continuing in engine-only mode");
                crate::append_startup_log(
                    "WARN",
                    &format!(
                        "CfApi mount unavailable at '{}': {err}",
                        sync_root.display()
                    ),
                );
                None
            }
        };
        let cf_mounted = cf_handle.is_some();
        if let Ok(mut g) = cf_slot.write() {
            *g = cf_handle;
        }

        // Start event-driven Local Folder Sync (`ReadDirectoryChangesW`).
        let ls_cfg =
            LocalSyncConfig::new(sync_root.clone(), data_dir.clone(), cfg.device_name.clone());
        let ls_port = Arc::new(
            EngineLocalSyncPort::new(Arc::clone(&engine))
                .with_cf_slot(Arc::clone(&cf_slot))
                .with_app_handle(self.get_app_handle()),
        );
        let local_sync = Arc::new(LocalSyncManager::new(ls_port, ls_cfg));
        if let Ok(mut g) = local_sync_slot.write() {
            *g = Some(Arc::clone(&local_sync));
        }

        if let Ok(Some(raw)) = db.get_local_kv(KV_GLOBAL_IGNORE_JSON)
            && let Ok(patterns) = serde_json::from_str::<Vec<String>>(&raw)
            && let Err(err) = local_sync.set_global_ignore_patterns(&patterns)
        {
            warn!(error = %err, "failed to apply global ignore patterns on startup");
        }
        for mut pair in db.list_local_sync_pairs()? {
            if let Err(err) = local_sync.register_persisted_pair(pair.clone()) {
                warn!(
                    pair_id = %pair.pair_id,
                    path = %pair.local_path.display(),
                    error = %err,
                    "persisted local sync pair invalid/overlapping on startup; marking disabled in DB"
                );
                pair.enabled = false;
                pair.last_error = Some(err.to_string());
                let _ = db.upsert_local_sync_pair(&pair);
            }
        }
        if cfg.sync_paused {
            local_sync.pause();
        }
        if let Err(err) = local_sync.start_watching(rt_handle.clone()) {
            warn!(error = %err, "failed to start local sync watcher");
        }

        // Persist LocalSync `last_scan_at` / `last_error` / `enabled` transitions back into SQLite.
        let mut ls_rx = local_sync.subscribe_status();
        let db_ls_persist = Arc::clone(&db);
        let ls_status_handle = tokio::spawn(async move {
            while ls_rx.changed().await.is_ok() {
                let snap = ls_rx.borrow().clone();
                let db_clone = Arc::clone(&db_ls_persist);
                let _ = tokio::task::spawn_blocking(move || {
                    persist_local_sync_snapshot(&db_clone, &snap);
                })
                .await;
            }
        });

        // Background flush loop (packs, outbox, mirrors, pending deletes, retention).
        let bg_handle = engine.spawn_background_loop(Duration::from_secs(10));

        // Periodic multi-device OpLog pull & connection recovery loop woken immediately by `self.sync_wake`.
        let periodic_engine = Arc::clone(&engine);
        let periodic_db = Arc::clone(&db);
        let periodic_app = self.get_app_handle();
        let periodic_notified = Arc::clone(&notified_conflicts);
        let periodic_wake = Arc::clone(&self.sync_wake);
        let periodic_cf = Arc::clone(&cf_slot);
        let periodic_ls = Arc::clone(&local_sync);
        let periodic_handle = tokio::spawn(async move {
            loop {
                let interval =
                    load_md_sync_interval(&periodic_db).unwrap_or(DEFAULT_MD_SYNC_INTERVAL_SECS);
                tokio::select! {
                    _ = periodic_wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(interval.max(10))) => {}
                }
                let before = snapshot_pool_connectivity(periodic_engine.tg_pool());
                reconcile_pool_connections(&periodic_db, &periodic_engine).await;
                if !periodic_engine.is_paused()
                    && load_md_sync_enabled(&periodic_db).unwrap_or(true)
                    && periodic_engine.tg_pool().primary().is_some()
                    && let Ok(rep) = periodic_engine.pull_remote_ops().await
                {
                    if rep.ops_applied > 0 {
                        periodic_ls.notify_remote_paths_changed(&[]);
                    }
                    if rep.conflicts_detected > 0 {
                        emit_new_conflicts(
                            &periodic_db,
                            periodic_app.as_ref(),
                            &periodic_notified,
                        );
                    }
                }
                let after = snapshot_pool_connectivity(periodic_engine.tg_pool());
                if after != before {
                    emit_dashboard_event(periodic_app.as_ref(), &periodic_engine, &periodic_cf);
                    if let Some(app) = periodic_app.as_ref()
                        && let Some(st) = app.try_state::<Arc<AppState>>()
                    {
                        crate::tray::refresh_tray_menu(app, &st);
                    }
                }
            }
        });

        // Periodic LRU cache limit enforcement for NTFS sparse placeholders.
        let cf_lru = Arc::clone(&cf_slot);
        let db_lru = Arc::clone(&db);
        let lru_handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let limit = db_lru
                    .load_local_config()
                    .ok()
                    .flatten()
                    .map(|c| c.cache_limit_bytes)
                    .unwrap_or(tm_core::DEFAULT_CACHE_LIMIT_BYTES);
                let space = cf_lru.read().ok().and_then(|g| {
                    g.as_ref().map(|h| Arc::clone(h.space_manager()))
                });
                if let Some(sm) = space {
                    sm.set_cache_limit_bytes(limit);
                    let _ = sm.enforce_limit().await;
                }
            }
        });

        let runtime = Arc::new(ActiveRuntime {
            db: Arc::clone(&db),
            engine,
            cf_handle: cf_slot,
            cf_port,
            local_sync,
            sync_root,
            data_dir,
            bg_handle: Mutex::new(Some(bg_handle)),
            periodic_handle: Mutex::new(Some(periodic_handle)),
            lru_handle: Mutex::new(Some(lru_handle)),
            startup_probe_handle: Mutex::new(None),
            ls_status_handle: Mutex::new(Some(ls_status_handle)),
        });

        if self.is_quitting() {
            runtime.shutdown().await;
            return Err(TmError::Paused);
        }

        // Publish `self.active` IMMEDIATELY so UI & Tray never hit cold-boot "not initialized" races.
        if let Ok(mut g) = self.active.write() {
            *g = Some(Arc::clone(&runtime));
        }
        if let Ok(mut g) = self.db_handle.write() {
            *g = Some(Arc::clone(&db));
        }

        let app_for_bg = self.get_app_handle();
        emit_dashboard_event(app_for_bg.as_ref(), &runtime.engine, &runtime.cf_handle);
        if let Some(app) = app_for_bg.as_ref() {
            crate::tray::refresh_tray_menu(app, self);
        }

        // Spawn concurrent background account probe/heal + placeholder reconcile + startup dirty/LocalSync pass.
        let rt_bg = Arc::clone(&runtime);
        let db_bg = Arc::clone(&db);
        let sync_paused_initial = cfg.sync_paused;
        let startup_probe_handle = tokio::spawn(async move {
            // 1) Reconcile CfApi catalog placeholders concurrently with Telegram auth probes.
            let reconcile_fut = async {
                if cf_mounted {
                    let rt_rec = Arc::clone(&rt_bg);
                    if let Err(err) = tokio::task::spawn_blocking(move || {
                        rt_rec.reconcile_catalog_placeholders()
                    })
                    .await
                    .unwrap_or_else(|e| Err(TmError::Internal(format!("reconcile join: {e}"))))
                    {
                        warn!(error = %err, "catalog placeholder reconciliation failed");
                    }
                }
            };

            let probe_fut = async {
                use futures::future::join_all;
                let futs = probe_targets.into_iter().map(|(acc, tr)| {
                    let db_probe = Arc::clone(&db_bg);
                    async move {
                        let authorized = probe_account_auth(&tr, acc.account_id).await;
                        if authorized
                            && acc.channel_id != 0
                            && let Err(err) = tr
                                .resolve_channel(acc.channel_id, acc.channel_access_hash)
                                .await
                            && tm_tg::is_channel_invalid_error(&err)
                            && let Err(heal_err) =
                                heal_account_channel_hash(&db_probe, &acc, &tr).await
                        {
                            warn!(
                                account_id = %acc.account_id,
                                channel_id = acc.channel_id,
                                error = %heal_err,
                                "failed to self-heal corrupted channel_access_hash on startup"
                            );
                        }
                    }
                });
                join_all(futs).await;
            };

            tokio::join!(reconcile_fut, probe_fut);

            emit_dashboard_event(app_for_bg.as_ref(), &rt_bg.engine, &rt_bg.cf_handle);
            if let Some(app) = app_for_bg.as_ref()
                && let Some(st) = app.try_state::<Arc<AppState>>()
            {
                crate::tray::refresh_tray_menu(app, &st);
            }

            // 2) Startup dirty-node retry + CfApi dirty disk scan + initial LocalSync reconcile.
            if !sync_paused_initial && !rt_bg.engine.is_paused() {
                let rt_dirty = Arc::clone(&rt_bg);
                let rt_ls = Arc::clone(&rt_bg);
                let dirty_fut = async move {
                    rt_dirty.retry_dirty_nodes().await;
                };
                let ls_fut = async move {
                    if let Err(err) = rt_ls.local_sync.reconcile_now().await
                        && !matches!(err, TmError::Paused)
                    {
                        warn!(error = %err, "startup local sync reconciliation failed");
                    }
                };
                tokio::join!(dirty_fut, ls_fut);
            }
        });
        if let Ok(mut g) = runtime.startup_probe_handle.lock() {
            *g = Some(startup_probe_handle);
        }

        Ok(runtime)
    }

    /// Computes the current 3-step onboarding readiness state.
    pub fn onboarding_state(&self) -> Result<OnboardingState> {
        let ptr = load_bootstrap(&self.bootstrap_path)?;
        let db = self.open_or_get_db()?;
        let pending = self.pending_storage.read().ok().and_then(|g| g.clone());
        let fallback_lang = self.pending_language().unwrap_or(Language::En);

        let (sync_root, data_dir, cache_limit_bytes, language) = if let Some(ref d) = db {
            if let Some(cfg) = d.load_local_config()? {
                (
                    Some(cfg.sync_root.to_string_lossy().into_owned()),
                    Some(cfg.data_dir.to_string_lossy().into_owned()),
                    cfg.cache_limit_bytes,
                    cfg.language,
                )
            } else if let Some(ref p) = ptr {
                (
                    Some(p.sync_root.to_string_lossy().into_owned()),
                    Some(p.data_dir.to_string_lossy().into_owned()),
                    tm_core::DEFAULT_CACHE_LIMIT_BYTES,
                    fallback_lang,
                )
            } else {
                (None, None, tm_core::DEFAULT_CACHE_LIMIT_BYTES, fallback_lang)
            }
        } else if let Some((sr, dd, lim)) = pending {
            (
                Some(sr.to_string_lossy().into_owned()),
                Some(dd.to_string_lossy().into_owned()),
                lim,
                fallback_lang,
            )
        } else if let Some(ref p) = ptr {
            (
                Some(p.sync_root.to_string_lossy().into_owned()),
                Some(p.data_dir.to_string_lossy().into_owned()),
                tm_core::DEFAULT_CACHE_LIMIT_BYTES,
                fallback_lang,
            )
        } else {
            (None, None, tm_core::DEFAULT_CACHE_LIMIT_BYTES, fallback_lang)
        };

        let has_bootstrap = ptr.is_some();
        let has_sync_root = sync_root.as_deref().is_some_and(|s| !s.is_empty());
        let has_data_dir = data_dir.as_deref().is_some_and(|s| !s.is_empty());
        let primary = match db.as_ref() {
            Some(d) => d.get_primary_account()?,
            None => None,
        };
        let has_primary_account = primary.is_some()
            || self
                .pending_primary_account
                .read()
                .ok()
                .is_some_and(|g| g.is_some());
        let has_channel = primary.as_ref().is_some_and(|a| a.channel_id != 0);
        let has_vault_key = match db.as_ref() {
            Some(d) => d.get_local_kv(KV_VAULT_MASTER_KEY_DPAPI)?.is_some(),
            None => false,
        };

        let step = if !has_sync_root || !has_data_dir {
            OnboardingStep::Storage
        } else if !has_primary_account || !has_channel {
            OnboardingStep::Telegram
        } else if !has_vault_key {
            OnboardingStep::Vault
        } else {
            OnboardingStep::Complete
        };

        Ok(OnboardingState {
            step,
            has_bootstrap,
            has_sync_root,
            has_data_dir,
            has_primary_account,
            has_channel,
            has_vault_key,
            detected_snapshot: None,
            sync_root,
            data_dir,
            cache_limit_bytes,
            language,
        })
    }

    /// Safely relocates `sync_root` and/or `data_dir`:
    /// - Aborts any in-flight `boot_task` and serializes under `runtime_lock`.
    /// - Shuts down active runtime, runs `wal_checkpoint_truncate()` and drops the old DB handle
    ///   in `spawn_blocking`.
    /// - Removes stale destination `-wal`/`-shm` BEFORE copying `telemount.db` + `packs/`,
    ///   verifies the migrated DB opens cleanly, and rewrites `pending_packs.local_path`.
    /// - Updates `bootstrap.json` and unregisters the old Sync Root / SyncRootManager ONLY AFTER
    ///   the copy + DB verification succeeds, restoring the previous runtime on failure!
    pub async fn relocate_storage(
        &self,
        old_sync_root: &Path,
        old_data_dir: &Path,
        new_sync_root: &Path,
        new_data_dir: &Path,
        rt_handle: Handle,
    ) -> Result<()> {
        self.relocate_storage_with_proxy(
            old_sync_root,
            old_data_dir,
            new_sync_root,
            new_data_dir,
            None,
            rt_handle,
        )
        .await
    }

    /// Relocates storage paths and optionally updates `local_config.proxy_url` in the migrated DB
    /// BEFORE re-activating the runtime so combined path + proxy saves start directly on the new proxy.
    pub async fn relocate_storage_with_proxy(
        &self,
        old_sync_root: &Path,
        old_data_dir: &Path,
        new_sync_root: &Path,
        new_data_dir: &Path,
        proxy_override: Option<Option<String>>,
        rt_handle: Handle,
    ) -> Result<()> {
        if new_sync_root.as_os_str().is_empty() || new_data_dir.as_os_str().is_empty() {
            return Err(TmError::InvalidInput(
                "sync_root and data_dir must not be empty".into(),
            ));
        }
        validate_ntfs_path(new_sync_root)?;
        if tm_core::is_path_overlapping(new_sync_root, new_data_dir) {
            return Err(TmError::LoopDetected(
                "data_dir must lie outside sync_root".into(),
            ));
        }

        self.abort_and_await_boot_task().await;
        let _rt_guard = self.runtime_lock.lock().await;

        let sync_changed = !same_storage_path(old_sync_root, new_sync_root);
        let data_changed = !same_storage_path(old_data_dir, new_data_dir);
        if !sync_changed && !data_changed {
            return Ok(());
        }
        let prev_bootstrap = load_bootstrap(&self.bootstrap_path).ok().flatten();
        let was_active = self.active_runtime().is_some();

        // Shut down active runtime first so SQLite + CfApi + LocalSync release all handles.
        if let Some(prev) = self.active.write().ok().and_then(|mut g| g.take()) {
            prev.shutdown().await;
        }

        let old_db_owned = if data_changed {
            self.db_handle.write().ok().and_then(|mut g| g.take())
        } else {
            None
        };

        let old_dd = old_data_dir.to_path_buf();
        let new_sr = new_sync_root.to_path_buf();
        let new_dd = new_data_dir.to_path_buf();

        // Perform WAL truncate checkpoint, DB/packs copy, verification, and pending_packs rewrite
        // inside `spawn_blocking` BEFORE mutating bootstrap.json or unregistering old Sync Root.
        let migration_res: Result<Option<Arc<Database>>> =
            tokio::task::spawn_blocking(move || -> Result<Option<Arc<Database>>> {
                std::fs::create_dir_all(&new_sr)?;
                std::fs::create_dir_all(&new_dd)?;
                if !data_changed {
                    return Ok(None);
                }

                if let Some(old_db) = old_db_owned {
                    let _ = old_db.wal_checkpoint_truncate();
                    drop(old_db);
                }

                let old_db_path = old_dd.join(tm_core::DB_FILE_NAME);
                let new_db_path = new_dd.join(tm_core::DB_FILE_NAME);
                if old_db_path.exists() {
                    // Always remove stale destination WAL/SHM before copying so old WAL frames
                    // can never corrupt the freshly copied database.
                    for suffix in ["-wal", "-shm"] {
                        let dst = new_dd.join(format!("{}{suffix}", tm_core::DB_FILE_NAME));
                        if dst.exists() {
                            let _ = std::fs::remove_file(&dst);
                        }
                    }
                    std::fs::copy(&old_db_path, &new_db_path)?;
                    // Copy WAL/SHM only if non-empty after TRUNCATE checkpoint.
                    for suffix in ["-wal", "-shm"] {
                        let src = old_dd.join(format!("{}{suffix}", tm_core::DB_FILE_NAME));
                        let dst = new_dd.join(format!("{}{suffix}", tm_core::DB_FILE_NAME));
                        if src.exists()
                            && std::fs::metadata(&src).map(|m| m.len()).unwrap_or(0) > 0
                        {
                            std::fs::copy(&src, &dst)?;
                        }
                    }
                }

                let old_packs = old_dd.join(tm_core::PACKS_DIR_NAME);
                let new_packs = new_dd.join(tm_core::PACKS_DIR_NAME);
                if old_packs.is_dir() {
                    copy_dir_recursive(&old_packs, &new_packs)?;
                }

                // Verify migrated DB opens cleanly and rewrite staged pack paths.
                let opened = Arc::new(Database::open(&new_db_path)?);
                let _ = opened.rewrite_pending_pack_paths(&new_packs)?;
                Ok(Some(opened))
            })
            .await
            .map_err(|e| TmError::Internal(format!("relocate_storage task failed: {e}")))?;

        let new_db = match migration_res {
            Ok(Some(opened)) => Some(opened),
            Ok(None) => self.open_or_get_db()?,
            Err(err) => {
                // Rollback: restore previous DB handle and re-activate previous runtime!
                warn!(error = %err, "storage relocation copy/verify failed; restoring previous runtime");
                self.restore_previous_runtime_locked(
                    old_sync_root,
                    old_data_dir,
                    was_active,
                    rt_handle,
                )
                .await;
                return Err(err);
            }
        };

        // Disable any persisted LocalSync pairs that now overlap the relocated protected paths.
        if let Some(ref db) = new_db {
            disable_overlapping_pairs_in_db(db, new_sync_root, new_data_dir);
            if let Ok(Some(mut cfg)) = db.load_local_config() {
                cfg.sync_root = new_sync_root.to_path_buf();
                cfg.data_dir = new_data_dir.to_path_buf();
                if let Some(ref new_proxy) = proxy_override {
                    cfg.proxy_url = new_proxy.clone();
                }
                let _ = db.save_local_config(&cfg);
            }
            if let Ok(mut g) = self.db_handle.write() {
                *g = Some(Arc::clone(db));
            }
        }

        // Only now that migration succeeded: persist bootstrap.json and unregister old Sync Root.
        let ptr = BootstrapPointer::new(
            new_data_dir.to_path_buf(),
            new_sync_root.to_path_buf(),
            unix_now_ms(),
        );
        if let Err(err) = save_bootstrap(&self.bootstrap_path, &ptr) {
            warn!(error = %err, "failed to save relocated bootstrap.json; restoring previous runtime");
            self.restore_previous_runtime_locked(
                old_sync_root,
                old_data_dir,
                was_active,
                rt_handle,
            )
            .await;
            return Err(err);
        }

        if sync_changed && !old_sync_root.as_os_str().is_empty() {
            let _ = unregister_sync_root(old_sync_root);
            let _ = unregister_sync_root_manager(TELEMOUNT_SYNC_ROOT_ID);
            let _ = unregister_explorer_sidebar();
        }

        // Re-activate runtime cleanly if vault keys & primary account are present.
        if let Some(db) = new_db
            && let Some((keys, salt)) = Self::load_vault_keys(&db)?
            && let Some(primary) = db.get_primary_account()?
            && primary.channel_id != 0
            && let Err(err) = self
                .activate_runtime_locked(
                    db,
                    Arc::new(keys),
                    salt,
                    new_sync_root.to_path_buf(),
                    new_data_dir.to_path_buf(),
                    rt_handle.clone(),
                )
                .await
        {
            warn!(error = %err, "failed to activate relocated runtime; rolling back");
            if let Some(old_ptr) = prev_bootstrap {
                let _ = save_bootstrap(&self.bootstrap_path, &old_ptr);
            }
            self.restore_previous_runtime_locked(
                old_sync_root,
                old_data_dir,
                was_active,
                rt_handle,
            )
            .await;
            return Err(err);
        }
        Ok(())
    }

    async fn restore_previous_runtime_locked(
        &self,
        old_sync_root: &Path,
        old_data_dir: &Path,
        was_active: bool,
        rt_handle: Handle,
    ) {
        let old_db_path = old_data_dir.join(tm_core::DB_FILE_NAME);
        if !old_db_path.exists() {
            return;
        }
        let Ok(old_db) = Database::open(&old_db_path).map(Arc::new) else {
            return;
        };
        if let Ok(mut g) = self.db_handle.write() {
            *g = Some(Arc::clone(&old_db));
        }
        if !was_active {
            return;
        }
        if let Ok(Some((keys, salt))) = Self::load_vault_keys(&old_db)
            && let Ok(Some(primary)) = old_db.get_primary_account()
            && primary.channel_id != 0
        {
            let _ = self
                .activate_runtime_locked(
                    old_db,
                    Arc::new(keys),
                    salt,
                    old_sync_root.to_path_buf(),
                    old_data_dir.to_path_buf(),
                    rt_handle,
                )
                .await;
        }
    }

    /// Gracefully shuts down boot task, active background services, and Telegram transports.
    ///
    /// Serialized under `shutdown_lock` so concurrent Quit triggers await completion instead of
    /// returning early and terminating the process mid-flush or mid-WAL-checkpoint.
    pub async fn shutdown_gracefully(&self) {
        let _sd_guard = self.shutdown_lock.lock().await;
        self.mark_quitting();
        self.abort_and_await_boot_task().await;
        let _rt_guard = self.runtime_lock.lock().await;
        if let Some(rt) = self.active.write().ok().and_then(|mut g| g.take()) {
            rt.shutdown().await;
        }
        self.cleanup_auth_sessions().await;
    }
}

pub(crate) fn normalize_path_for_compare(p: &Path) -> String {
    let resolved = if p.is_absolute() {
        std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
    } else {
        p.to_path_buf()
    };
    let s = resolved.to_string_lossy();
    let stripped = s
        .strip_prefix(r"\\?\UNC\")
        .map(|rest| format!(r"\\{rest}"))
        .unwrap_or_else(|| s.strip_prefix(r"\\?\").unwrap_or(&s).to_string());
    let unified = stripped.replace('/', "\\");
    let is_unc = unified.starts_with(r"\\");
    let collapsed = unified
        .split('\\')
        .filter(|seg| !seg.is_empty())
        .collect::<Vec<_>>()
        .join("\\");
    let normalized = if is_unc {
        format!(r"\\{collapsed}")
    } else if collapsed.len() == 2 && collapsed.as_bytes()[1] == b':' {
        format!(r"{collapsed}\")
    } else {
        collapsed
    };
    normalized.to_lowercase()
}

/// Compares two storage paths case-insensitively and ignoring Windows trailing-slash / `\\?\`
/// differences so editing `D:\TeleMountData` -> `d:\telemountdata\` never triggers self-copying.
pub(crate) fn same_storage_path(a: &Path, b: &Path) -> bool {
    normalize_path_for_compare(a) == normalize_path_for_compare(b)
}

pub(crate) fn disable_overlapping_pairs_in_db(
    db: &Database,
    sync_root: &Path,
    data_dir: &Path,
) {
    let Ok(pairs) = db.list_local_sync_pairs() else {
        return;
    };
    for mut pair in pairs {
        let overlaps_sr = !sync_root.as_os_str().is_empty()
            && tm_core::is_path_overlapping(&pair.local_path, sync_root);
        let overlaps_dd = !data_dir.as_os_str().is_empty()
            && tm_core::is_path_overlapping(&pair.local_path, data_dir);
        if overlaps_sr || overlaps_dd {
            let target = if overlaps_sr {
                "Sync Root"
            } else {
                "data directory"
            };
            pair.enabled = false;
            pair.last_error = Some(format!(
                "disabled: '{}' now overlaps TeleMount {target}",
                pair.local_path.display()
            ));
            let _ = db.upsert_local_sync_pair(&pair);
        }
    }
}

pub(crate) fn persist_local_sync_snapshot(
    db: &Database,
    snap: &tm_localsync::LocalSyncStatusSnapshot,
) {
    let Ok(persisted) = db.list_local_sync_pairs() else {
        return;
    };
    for mut pair in persisted {
        if let Some(live) = snap.pairs.iter().find(|p| p.pair_id == pair.pair_id)
            && (pair.enabled != live.enabled
                || pair.last_scan_at != live.last_scan_at
                || pair.last_error != live.last_error)
        {
            pair.enabled = live.enabled;
            pair.last_scan_at = live.last_scan_at;
            pair.last_error = live.last_error.clone();
            let _ = db.upsert_local_sync_pair(&pair);
        }
    }
}

pub async fn connect_account_transport(
    db: &Arc<Database>,
    acc: &AccountRecord,
    proxy_url: Option<String>,
) -> Result<Arc<dyn TgTransport>> {
    let api_hash_bytes = dpapi_unprotect(&acc.dpapi_api_hash)?;
    let api_hash = String::from_utf8(api_hash_bytes.to_vec())
        .map_err(|_| TmError::Crypto("unsealed api_hash is not valid UTF-8".into()))?;
    let mut cfg = GrammersConfig::new(acc.account_id, acc.api_id, api_hash);
    cfg.proxy_url = proxy_url;
    let bridge = Arc::new(DbSessionPersistence::new(Arc::clone(db), acc.account_id));
    let transport = GrammersTransport::connect(cfg, bridge).await?;
    Ok(Arc::new(transport))
}

/// Probes live Telegram authorization bounded by [`AUTH_PROBE_TIMEOUT`], returning `Err` on
/// network/RPC errors or timeout so callers (like live proxy validation) can distinguish
/// connectivity failures from unauthorized sessions.
pub(crate) async fn probe_account_auth_result(
    tr: &Arc<dyn TgTransport>,
    account_id: AccountId,
) -> Result<bool> {
    probe_account_auth_result_with_timeout(tr, account_id, AUTH_PROBE_TIMEOUT).await
}

pub(crate) async fn probe_account_auth_result_with_timeout(
    tr: &Arc<dyn TgTransport>,
    account_id: AccountId,
    timeout: Duration,
) -> Result<bool> {
    match tokio::time::timeout(timeout, tr.is_authorized()).await {
        Ok(Ok(true)) => Ok(true),
        Ok(Ok(false)) => {
            warn!(%account_id, "account session is unauthorized");
            Ok(false)
        }
        Ok(Err(err)) => {
            warn!(%account_id, error = %err, "account auth probe failed");
            Err(err)
        }
        Err(_) => {
            tr.mark_connection_error("connection probe timed out".into());
            warn!(%account_id, timeout_secs = timeout.as_secs(), "account auth probe timed out");
            Err(TmError::Telegram("connection probe timed out".into()))
        }
    }
}

/// Probes live Telegram authorization bounded by [`AUTH_PROBE_TIMEOUT`].
pub(crate) async fn probe_account_auth(tr: &Arc<dyn TgTransport>, account_id: AccountId) -> bool {
    probe_account_auth_with_timeout(tr, account_id, AUTH_PROBE_TIMEOUT).await
}

pub(crate) async fn probe_account_auth_with_timeout(
    tr: &Arc<dyn TgTransport>,
    account_id: AccountId,
    timeout: Duration,
) -> bool {
    matches!(
        probe_account_auth_result_with_timeout(tr, account_id, timeout).await,
        Ok(true)
    )
}

pub(crate) fn snapshot_pool_connectivity(pool: &TgPool) -> Vec<(AccountId, bool)> {
    pool.list_ids()
        .into_iter()
        .map(|id| {
            let connected = pool
                .get(id)
                .is_some_and(|t| t.connection_state().is_connected());
            (id, connected)
        })
        .collect()
}

/// Reconnects a missing enabled primary account and probes non-connected, non-unauthorized
/// enabled accounts already in `tg_pool`.
pub(crate) async fn reconcile_pool_connections(db: &Arc<Database>, engine: &Arc<StorageEngine>) {
    let pool = engine.tg_pool();
    if pool.primary().is_none()
        && let Ok(Some(primary)) = db.get_primary_account()
        && primary.enabled
    {
        let proxy_url = db
            .load_local_config()
            .ok()
            .flatten()
            .and_then(|c| c.proxy_url);
        match connect_account_transport(db, &primary, proxy_url).await {
            Ok(tr) => {
                let is_still_current = || {
                    db.get_account(primary.account_id)
                        .ok()
                        .flatten()
                        .is_some_and(|a| a.enabled && a.role == AccountRole::Primary)
                        && pool.primary().is_none()
                };
                if !is_still_current() {
                    tr.shutdown().await;
                } else {
                    let _ = probe_account_auth(&tr, primary.account_id).await;
                    if is_still_current() {
                        pool.insert(primary.account_id, primary.role, tr);
                    } else {
                        tr.shutdown().await;
                    }
                }
            }
            Err(err) => {
                warn!(account_id = %primary.account_id, error = %err, "periodic primary reconnect failed");
            }
        }
    }

    let accounts = db.list_accounts().unwrap_or_default();
    for acc in accounts {
        if !acc.enabled {
            continue;
        }
        let Some(tr) = pool.get(acc.account_id) else {
            continue;
        };
        let state = tr.connection_state();
        if !state.is_connected()
            && !matches!(
                state,
                ConnectionState::Unauthorized | ConnectionState::Disconnected
            )
        {
            let _ = probe_account_auth(&tr, acc.account_id).await;
        }
    }
}

pub(crate) fn emit_dashboard_event(
    app: Option<&AppHandle>,
    engine: &StorageEngine,
    cf_slot: &CfSlot,
) {
    let Some(app) = app else {
        return;
    };
    let cf_mounted = cf_slot.read().map(|g| g.is_some()).unwrap_or(false);
    if let Ok(ov) = engine.dashboard_overview(cf_mounted) {
        let _ = app.emit(crate::window::EVENT_DASHBOARD, &ov);
    }
}

/// Repairs a stale or JS-precision-corrupted `channel_access_hash` by refreshing accessible
/// channels from Telegram and updating the latest DB row without clobbering `dpapi_session`.
pub async fn heal_account_channel_hash(
    db: &Arc<Database>,
    acc: &AccountRecord,
    tr: &Arc<dyn TgTransport>,
) -> Result<Option<AccountRecord>> {
    if acc.channel_id == 0 {
        return Ok(None);
    }
    let channels = tr.list_channels().await?;
    let Some(fresh) = channels
        .into_iter()
        .find(|c| c.channel_id == acc.channel_id)
    else {
        return Ok(None);
    };
    if fresh.access_hash == acc.channel_access_hash {
        return Ok(None);
    }
    let mut healed = db
        .get_account(acc.account_id)?
        .unwrap_or_else(|| acc.clone());
    healed.channel_access_hash = fresh.access_hash;
    if !fresh.title.is_empty() {
        healed.channel_title = fresh.title;
    }
    db.upsert_account(&healed)?;
    info!(
        account_id = %healed.account_id,
        channel_id = healed.channel_id,
        "self-healed channel_access_hash in database"
    );
    Ok(Some(healed))
}

pub fn load_app_settings(db: &Database) -> Result<AppSettings> {
    let mut config = db.load_local_config()?.unwrap_or_else(|| LocalConfig {
        device_name: default_device_name(),
        ..Default::default()
    });
    // Always overlay catalog-level `vault_settings` so restored snapshots are respected.
    config.vault = db.load_vault_settings()?;
    let multi_device_sync_enabled = load_md_sync_enabled(db).unwrap_or(true);
    let multi_device_sync_interval_secs =
        load_md_sync_interval(db).unwrap_or(DEFAULT_MD_SYNC_INTERVAL_SECS);
    Ok(AppSettings {
        config,
        multi_device_sync_enabled,
        multi_device_sync_interval_secs,
    })
}

pub fn load_md_sync_enabled(db: &Database) -> Result<bool> {
    Ok(db
        .get_local_kv(KV_MD_SYNC_ENABLED)?
        .map(|s| s != "false" && s != "0")
        .unwrap_or(true))
}

pub fn load_md_sync_interval(db: &Database) -> Result<u64> {
    Ok(db
        .get_local_kv(KV_MD_SYNC_INTERVAL_SECS)?
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(DEFAULT_MD_SYNC_INTERVAL_SECS))
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

pub(crate) fn collect_active_remote_entries(db: &Database) -> Result<Vec<RemoteNodeEntry>> {
    let mut out = Vec::new();
    let mut stack = vec![ROOT_NODE_ID];
    while let Some(pid) = stack.pop() {
        for node in db.list_children(pid)? {
            // Map `Some(ROOT_NODE_ID)` -> `None` so `build_catalog_rel_paths` recognizes top-level
            // nodes without requiring synthetic `ROOT_NODE_ID` in the entry list.
            let parent_id = node.parent_id.filter(|id| *id != ROOT_NODE_ID);
            if node.is_dir {
                stack.push(node.node_id);
                out.push(RemoteNodeEntry {
                    node_id: node.node_id,
                    parent_id,
                    name: node.name,
                    is_dir: true,
                    size: 0,
                    mtime_ms: node.updated_at,
                    created_ms: node.created_at,
                });
            } else {
                let size = node
                    .current_version_id
                    .and_then(|vid| db.get_version(vid).ok().flatten())
                    .map(|v| v.plain_size)
                    .unwrap_or(0);
                out.push(RemoteNodeEntry {
                    node_id: node.node_id,
                    parent_id,
                    name: node.name,
                    is_dir: false,
                    size,
                    mtime_ms: node.updated_at,
                    created_ms: node.created_at,
                });
            }
        }
    }
    Ok(out)
}

fn emit_new_conflicts(
    db: &Arc<Database>,
    app: Option<&AppHandle>,
    notified: &Arc<Mutex<HashSet<ConflictId>>>,
) {
    let Some(app) = app else {
        return;
    };
    let Ok(conflicts) = db.list_sync_conflicts(true) else {
        return;
    };
    let Ok(mut seen) = notified.lock() else {
        return;
    };
    for conflict in conflicts {
        if seen.insert(conflict.conflict_id) {
            let _ = app.emit(crate::window::EVENT_CONFLICT, &conflict);
            use tauri_plugin_notification::NotificationExt;
            let _ = app
                .notification()
                .builder()
                .title("TeleMount Conflict")
                .body(format!(
                    "Conflict detected on '{}' — both copies were preserved.",
                    conflict.file_name
                ))
                .show();
        }
    }
}

fn handle_remote_change_event(
    cf_slot: &CfSlot,
    db: &Arc<Database>,
    sync_root: &Path,
    local_sync_slot: &LocalSyncSlot,
    evt: RemoteChangeEvent,
) {
    let mut changed_paths: Vec<String> = Vec::new();
    match &evt {
        RemoteChangeEvent::DirCreated { rel_path, .. }
        | RemoteChangeEvent::Restored { rel_path, .. }
        | RemoteChangeEvent::FileUpdated { rel_path, .. }
        | RemoteChangeEvent::SoftDeleted { rel_path, .. }
        | RemoteChangeEvent::HardDeleted { rel_path, .. } => {
            if !rel_path.is_empty() {
                changed_paths.push(rel_path.clone());
            }
        }
        RemoteChangeEvent::MovedOrRenamed {
            old_rel_path,
            new_rel_path,
            ..
        } => {
            if !old_rel_path.is_empty() {
                changed_paths.push(old_rel_path.clone());
            }
            if !new_rel_path.is_empty() {
                changed_paths.push(new_rel_path.clone());
            }
        }
    }

    if let Ok(guard) = cf_slot.read()
        && let Some(handle) = guard.as_ref()
    {
        match evt {
            RemoteChangeEvent::DirCreated { node, rel_path } => {
                if !rel_path.is_empty() {
                    let entry = RemoteNodeEntry {
                        node_id: node.node_id,
                        parent_id: node.parent_id.filter(|id| *id != ROOT_NODE_ID),
                        name: node.name,
                        is_dir: true,
                        size: 0,
                        mtime_ms: node.updated_at,
                        created_ms: node.created_at,
                    };
                    if let Err(err) = handle.upsert_remote_placeholder(&rel_path, &entry, false) {
                        warn!(path = %rel_path, error = %err, "failed to upsert remote dir placeholder");
                    }
                }
            }
            RemoteChangeEvent::Restored { node, rel_path } => {
                if !rel_path.is_empty() {
                    let size = if node.is_dir {
                        0
                    } else {
                        node.current_version_id
                            .and_then(|vid| db.get_version(vid).ok().flatten())
                            .map(|v| v.plain_size)
                            .unwrap_or(0)
                    };
                    let entry = RemoteNodeEntry {
                        node_id: node.node_id,
                        parent_id: node.parent_id.filter(|id| *id != ROOT_NODE_ID),
                        name: node.name,
                        is_dir: node.is_dir,
                        size,
                        mtime_ms: node.updated_at,
                        created_ms: node.created_at,
                    };
                    let dehydrate = !node.is_dir;
                    match handle.upsert_remote_placeholder(&rel_path, &entry, dehydrate) {
                        Ok(()) => {
                            if dehydrate {
                                let abs = sync_root.join(rel_path.replace('/', "\\"));
                                let phys = tm_cfapi::physical_size_on_disk(&abs).unwrap_or(0);
                                let _ = db.set_node_hydrated_bytes(node.node_id, phys);
                            }
                        }
                        Err(err) => {
                            warn!(path = %rel_path, error = %err, "failed to upsert restored placeholder");
                        }
                    }
                }
            }
            RemoteChangeEvent::FileUpdated {
                node,
                version,
                rel_path,
            } => {
                if !rel_path.is_empty() {
                    let entry = RemoteNodeEntry {
                        node_id: node.node_id,
                        parent_id: node.parent_id.filter(|id| *id != ROOT_NODE_ID),
                        name: node.name,
                        is_dir: false,
                        size: version.plain_size,
                        mtime_ms: version.mtime,
                        created_ms: node.created_at,
                    };
                    // Dehydrate synced placeholders on remote/restore updates so Explorer never
                    // serves stale hydrated bytes, then sync `local_node_state.hydrated_bytes`.
                    match handle.upsert_remote_placeholder(&rel_path, &entry, true) {
                        Ok(()) => {
                            let abs = sync_root.join(rel_path.replace('/', "\\"));
                            let phys = tm_cfapi::physical_size_on_disk(&abs).unwrap_or(0);
                            let _ = db.set_node_hydrated_bytes(node.node_id, phys);
                        }
                        Err(err) => {
                            warn!(path = %rel_path, error = %err, "failed to update remote placeholder");
                        }
                    }
                }
            }
            RemoteChangeEvent::MovedOrRenamed {
                node_id,
                old_rel_path,
                new_rel_path,
                ..
            } => {
                if !old_rel_path.is_empty()
                    && !new_rel_path.is_empty()
                    && let Err(err) = handle.rename_remote_placeholder_if_matches(
                        &old_rel_path,
                        &new_rel_path,
                        Some(node_id),
                    )
                {
                    warn!(old = %old_rel_path, new = %new_rel_path, error = %err, "failed to rename remote placeholder");
                }
            }
            RemoteChangeEvent::SoftDeleted {
                node_id,
                rel_path,
                is_dir,
            }
            | RemoteChangeEvent::HardDeleted {
                node_id,
                rel_path,
                is_dir,
            } => {
                if !rel_path.is_empty()
                    && let Err(err) = handle.remove_remote_placeholder_if_matches(
                        &rel_path,
                        is_dir,
                        Some(node_id),
                    )
                {
                    warn!(path = %rel_path, error = %err, "failed to remove remote placeholder");
                }
            }
        }
    }

    // Wake overlapping Bidirectional LocalSync pairs after releasing `cf_slot` read lock.
    notify_local_sync_paths(Some(local_sync_slot), &changed_paths);
}

pub fn ensure_computers_sync_root(db: &Database, label: &str) -> Result<(NodeId, String)> {
    ensure_computers_sync_root_with_cf(db, label, None)
}

pub fn ensure_computers_sync_root_with_cf(
    db: &Database,
    label: &str,
    cf_slot: Option<&CfSlot>,
) -> Result<(NodeId, String)> {
    let device_name = db
        .load_local_config()?
        .map(|c| c.device_name)
        .unwrap_or_else(default_device_name);
    let safe_label: String = label
        .chars()
        .map(|c| {
            if matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
                '-'
            } else {
                c
            }
        })
        .collect();
    let trimmed = safe_label.trim().trim_matches('-');
    let final_label = if trimmed.is_empty() { "Folder" } else { trimmed };
    let display = format!("/Computers/{device_name}/{final_label}");
    let now_ms = unix_now_ms();
    let node = ensure_dir_path_with_ops_and_cf(db, &display, now_ms, cf_slot, false)?;
    Ok((node.node_id, display))
}

pub fn default_device_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "Windows-PC".to_string())
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

pub fn hex_decode(s: &str) -> Result<Vec<u8>> {
    let trimmed = s.trim();
    if !trimmed.len().is_multiple_of(2) {
        return Err(TmError::InvalidFormat("hex string has odd length".into()));
    }
    let bytes = trimmed.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for &[hi_b, lo_b] in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(hi_b)?;
        let lo = hex_nibble(lo_b)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(TmError::InvalidFormat("invalid hex digit".into())),
    }
}
