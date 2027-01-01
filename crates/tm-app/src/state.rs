//! Application runtime state coordinating onboarding, active vault lifecycle, CfApi, and LocalSync.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tauri::{AppHandle, Emitter};
use tm_cfapi::{
    RemoteNodeEntry, SyncRootConfig, SyncRootHandle, register_explorer_sidebar, register_sync_root,
    unregister_explorer_sidebar, unregister_sync_root, validate_ntfs_path,
};
use tm_core::{
    AccountId, AccountRecord, AccountRole, BootstrapPointer, ConflictId, Language, LocalConfig,
    NodeId, OnboardingState, OnboardingStep, Result, TM2B_KEY_SIZE, TM2B_SALT_SIZE, TmError,
};
use tm_crypto::{MasterKeys, dpapi_protect, dpapi_unprotect};
use tm_db::{Database, ROOT_NODE_ID};
use tm_engine::{
    DbSessionPersistence, RemoteChangeEvent, RemoteChangeHook, StorageEngine,
};
use tm_localsync::{LocalSyncConfig, LocalSyncManager};
use tm_tg::{GrammersConfig, GrammersTransport, TgPool, TgTransport};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::adapters::{EngineCfPort, EngineLocalSyncPort};
use crate::bootstrap::{default_bootstrap_path, load_bootstrap, save_bootstrap, unix_now_ms};
use crate::dto::{AppSettings, TgAuthStep, UpdateInfo};

pub const KV_VAULT_MASTER_KEY_DPAPI: &str = "vault.dpapi_master_key";
pub const KV_VAULT_SALT_HEX: &str = "vault.salt_hex";
pub const KV_GLOBAL_IGNORE_JSON: &str = "localsync.global_ignore_json";
pub const KV_MD_SYNC_ENABLED: &str = "sync.multi_device_enabled";
pub const KV_MD_SYNC_INTERVAL_SECS: &str = "sync.multi_device_interval_secs";
pub const DEFAULT_MD_SYNC_INTERVAL_SECS: u64 = 30;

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
}

/// Active unlocked vault runtime owning database, storage engine, CfApi handle, and background loops.
pub struct ActiveRuntime {
    pub db: Arc<Database>,
    pub engine: Arc<StorageEngine>,
    pub cf_handle: Arc<Mutex<Option<SyncRootHandle>>>,
    pub local_sync: Arc<LocalSyncManager>,
    pub sync_root: PathBuf,
    pub data_dir: PathBuf,
    pub bg_handle: Mutex<Option<JoinHandle<()>>>,
    pub periodic_handle: Mutex<Option<JoinHandle<()>>>,
    pub lru_handle: Mutex<Option<JoinHandle<()>>>,
}

impl ActiveRuntime {
    pub fn is_sync_root_mounted(&self) -> bool {
        self.cf_handle
            .lock()
            .map(|g| g.is_some())
            .unwrap_or(false)
    }

    /// Tears down background tasks (awaiting cancellation), LocalSync watchers, CfApi handle,
    /// and flushes pending data.
    pub async fn shutdown(&self) {
        let handles: Vec<JoinHandle<()>> = [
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
        if let Ok(mut g) = self.cf_handle.lock()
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
        let Ok(guard) = self.cf_handle.lock() else {
            return Err(TmError::Internal("cf_handle mutex poisoned".into()));
        };
        let Some(handle) = guard.as_ref() else {
            return Ok(());
        };
        handle.reconcile_catalog_placeholders(&entries)
    }

    /// Retries any local files left in `Dirty` or `Error` state (e.g. paused-time writes or
    /// transient upload failures).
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
        for row in to_retry {
            if self.engine.is_paused() {
                break;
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
            if !abs.is_file() {
                continue;
            }
            let parent_id = node.parent_id.unwrap_or(ROOT_NODE_ID);
            match self
                .engine
                .upload_from_path(parent_id, &node.name, &abs, Some(node.node_id), None)
                .await
            {
                Ok(outcome) => {
                    if let Ok(guard) = self.cf_handle.lock()
                        && let Some(handle) = guard.as_ref()
                    {
                        let _ = handle.mark_in_sync(&rel, outcome.node.node_id, false);
                    }
                }
                Err(err) => {
                    warn!(node_id = %node.node_id, path = %rel, error = %err, "retry of dirty/error node failed");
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
    pub auth_sessions: AsyncMutex<HashMap<String, PendingAuthSession>>,
    pub pending_primary_account: RwLock<Option<AccountId>>,
    pub pending_storage: RwLock<Option<(PathBuf, PathBuf, u64)>>,
    pub latest_update: RwLock<Option<UpdateInfo>>,
    pub quitting: AtomicBool,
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
            auth_sessions: AsyncMutex::new(HashMap::new()),
            pending_primary_account: RwLock::new(None),
            pending_storage: RwLock::new(None),
            latest_update: RwLock::new(None),
            quitting: AtomicBool::new(false),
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
        self.quitting.load(Ordering::Relaxed)
    }

    pub fn mark_quitting(&self) {
        self.quitting.store(true, Ordering::Relaxed);
    }

    pub fn active_runtime(&self) -> Option<Arc<ActiveRuntime>> {
        self.active.read().ok().and_then(|g| g.clone())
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
        self.activate_runtime(db, Arc::new(keys), salt, ptr.sync_root, ptr.data_dir, rt_handle)
            .await?;
        Ok(true)
    }

    /// Starts `TgPool`, `StorageEngine`, `CfApi` Sync Root + Explorer sidebar, `LocalSyncManager`,
    /// and background workers for an initialized vault.
    pub async fn activate_runtime(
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

        let tg_pool = Arc::new(TgPool::new());
        tg_pool.set_rate_limits(cfg.up_limit_kbps, cfg.down_limit_kbps);
        if let Some(ref proxy) = cfg.proxy_url {
            let _ = tg_pool.set_proxy_url(Some(proxy.clone()));
        }

        for acc in db.list_accounts()? {
            if !acc.enabled {
                continue;
            }
            if self.is_quitting() {
                tg_pool.shutdown_all().await;
                return Err(TmError::Paused);
            }
            match connect_account_transport(&db, &acc, cfg.proxy_url.clone()).await {
                Ok(tr) => tg_pool.insert(acc.account_id, acc.role, tr),
                Err(err) => {
                    warn!(account_id = %acc.account_id, error = %err, "failed to reconnect account on startup");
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

        let cf_slot: Arc<Mutex<Option<SyncRootHandle>>> = Arc::new(Mutex::new(None));
        let cf_slot_hook = Arc::clone(&cf_slot);
        let db_hook = Arc::clone(&db);
        let app_hook = self.get_app_handle();
        let notified_hook = Arc::clone(&notified_conflicts);
        let remote_hook: RemoteChangeHook = Arc::new(move |evt| {
            let check_conflicts = matches!(evt, RemoteChangeEvent::FileUpdated { .. });
            handle_remote_change_event(&cf_slot_hook, &db_hook, evt);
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
        let cf_cfg = SyncRootConfig::new(sync_root.clone());
        let cf_handle = match register_sync_root(&cf_cfg).and_then(|()| {
            let _ = register_explorer_sidebar(&sync_root, None);
            let port = Arc::new(
                EngineCfPort::new(Arc::clone(&engine), sync_root.clone())
                    .with_cf_slot(Arc::clone(&cf_slot)),
            );
            SyncRootHandle::connect(&cf_cfg, port, rt_handle.clone())
        }) {
            Ok(h) => {
                info!(sync_root = %sync_root.display(), "CfApi Sync Root mounted");
                Some(h)
            }
            Err(err) => {
                warn!(sync_root = %sync_root.display(), error = %err, "CfApi mount unavailable; continuing in engine-only mode");
                None
            }
        };
        let cf_mounted = cf_handle.is_some();
        if let Ok(mut g) = cf_slot.lock() {
            *g = cf_handle;
        }

        // Start event-driven Local Folder Sync (`ReadDirectoryChangesW`).
        let ls_cfg = LocalSyncConfig::new(sync_root.clone(), data_dir.clone(), cfg.device_name.clone());
        let ls_port = Arc::new(EngineLocalSyncPort::new(Arc::clone(&engine)));
        let local_sync = Arc::new(LocalSyncManager::new(ls_port, ls_cfg));
        if let Ok(Some(raw)) = db.get_local_kv(KV_GLOBAL_IGNORE_JSON)
            && let Ok(patterns) = serde_json::from_str::<Vec<String>>(&raw)
            && let Err(err) = local_sync.set_global_ignore_patterns(&patterns)
        {
            warn!(error = %err, "failed to apply global ignore patterns on startup");
        }
        for pair in db.list_local_sync_pairs()? {
            if let Err(err) = local_sync.add_pair(pair) {
                warn!(error = %err, "failed to register local sync pair on startup");
            }
        }
        if cfg.sync_paused {
            local_sync.pause();
        }
        if let Err(err) = local_sync.start_watching(rt_handle.clone()) {
            warn!(error = %err, "failed to start local sync watcher");
        }

        // Background flush loop (packs, outbox, mirrors, pending deletes, retention).
        let bg_handle = engine.spawn_background_loop(Duration::from_secs(10));

        // Periodic multi-device OpLog pull loop woken immediately by `self.sync_wake`.
        let periodic_engine = Arc::clone(&engine);
        let periodic_db = Arc::clone(&db);
        let periodic_app = self.get_app_handle();
        let periodic_notified = Arc::clone(&notified_conflicts);
        let periodic_wake = Arc::clone(&self.sync_wake);
        let periodic_handle = tokio::spawn(async move {
            loop {
                let interval =
                    load_md_sync_interval(&periodic_db).unwrap_or(DEFAULT_MD_SYNC_INTERVAL_SECS);
                tokio::select! {
                    _ = periodic_wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(interval.max(10))) => {}
                }
                if periodic_engine.is_paused() {
                    continue;
                }
                if !load_md_sync_enabled(&periodic_db).unwrap_or(true) {
                    continue;
                }
                if periodic_engine.tg_pool().primary().is_none() {
                    continue;
                }
                if let Ok(rep) = periodic_engine.pull_remote_ops().await
                    && rep.conflicts_detected > 0
                {
                    emit_new_conflicts(&periodic_db, periodic_app.as_ref(), &periodic_notified);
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
                let space = cf_lru.lock().ok().and_then(|g| {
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
            local_sync,
            sync_root,
            data_dir,
            bg_handle: Mutex::new(Some(bg_handle)),
            periodic_handle: Mutex::new(Some(periodic_handle)),
            lru_handle: Mutex::new(Some(lru_handle)),
        });

        if self.is_quitting() {
            runtime.shutdown().await;
            return Err(TmError::Paused);
        }

        if let Ok(mut g) = self.active.write() {
            *g = Some(Arc::clone(&runtime));
        }
        if let Ok(mut g) = self.db_handle.write() {
            *g = Some(db);
        }

        // Reconcile local CfApi placeholders against the active catalog in the background.
        if cf_mounted {
            let rt_rec = Arc::clone(&runtime);
            tokio::task::spawn_blocking(move || {
                if let Err(err) = rt_rec.reconcile_catalog_placeholders() {
                    warn!(error = %err, "catalog placeholder reconciliation failed");
                }
            });
        }

        // Notify any already-open UI window immediately so startup never stalls on AuthRequired.
        if let Some(app) = self.get_app_handle()
            && let Ok(ov) = runtime.engine.dashboard_overview(cf_mounted)
        {
            let _ = app.emit(crate::window::EVENT_DASHBOARD, &ov);
        }
        Ok(runtime)
    }

    /// Computes the current 3-step onboarding readiness state.
    pub fn onboarding_state(&self) -> Result<OnboardingState> {
        let ptr = load_bootstrap(&self.bootstrap_path)?;
        let db = self.open_or_get_db()?;
        let pending = self.pending_storage.read().ok().and_then(|g| g.clone());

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
                    Language::En,
                )
            } else {
                (None, None, tm_core::DEFAULT_CACHE_LIMIT_BYTES, Language::En)
            }
        } else if let Some((sr, dd, lim)) = pending {
            (
                Some(sr.to_string_lossy().into_owned()),
                Some(dd.to_string_lossy().into_owned()),
                lim,
                Language::En,
            )
        } else if let Some(ref p) = ptr {
            (
                Some(p.sync_root.to_string_lossy().into_owned()),
                Some(p.data_dir.to_string_lossy().into_owned()),
                tm_core::DEFAULT_CACHE_LIMIT_BYTES,
                Language::En,
            )
        } else {
            (None, None, tm_core::DEFAULT_CACHE_LIMIT_BYTES, Language::En)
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

    /// Safely relocates `sync_root` and/or `data_dir`: validates paths, shuts down active
    /// runtime & disconnects old CfApi handle before unregistering, WAL-checkpoints and copies
    /// `telemount.db` + `packs/`, updates `bootstrap.json` unconditionally, and re-activates.
    pub async fn relocate_storage(
        &self,
        old_sync_root: &Path,
        old_data_dir: &Path,
        new_sync_root: &Path,
        new_data_dir: &Path,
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

        let sync_changed = old_sync_root != new_sync_root;
        let data_changed = old_data_dir != new_data_dir;

        // Shut down active runtime first (disconnects old CfApi, stops watcher, WAL checkpoints DB).
        if let Some(prev) = self.active.write().ok().and_then(|mut g| g.take()) {
            prev.shutdown().await;
        }
        if sync_changed && !old_sync_root.as_os_str().is_empty() {
            let _ = unregister_sync_root(old_sync_root);
            let _ = unregister_explorer_sidebar();
        }

        std::fs::create_dir_all(new_sync_root)?;
        std::fs::create_dir_all(new_data_dir)?;

        let new_db = if data_changed {
            // Checkpoint and copy DB + packs/ BEFORE updating bootstrap.json.
            if let Some(old_db) = self.db_handle.write().ok().and_then(|mut g| g.take()) {
                let _ = old_db.wal_checkpoint();
                drop(old_db);
            }
            let old_db_path = old_data_dir.join(tm_core::DB_FILE_NAME);
            let new_db_path = new_data_dir.join(tm_core::DB_FILE_NAME);
            if old_db_path.exists() {
                std::fs::copy(&old_db_path, &new_db_path)?;
                // Copy optional WAL/SHM only if non-empty (checkpoint normally folded them).
                for suffix in ["-wal", "-shm"] {
                    let src = old_data_dir.join(format!("{}{suffix}", tm_core::DB_FILE_NAME));
                    let dst = new_data_dir.join(format!("{}{suffix}", tm_core::DB_FILE_NAME));
                    if src.exists()
                        && std::fs::metadata(&src).map(|m| m.len()).unwrap_or(0) > 0
                        && !dst.exists()
                    {
                        std::fs::copy(&src, &dst)?;
                    }
                }
            }
            let old_packs = old_data_dir.join(tm_core::PACKS_DIR_NAME);
            let new_packs = new_data_dir.join(tm_core::PACKS_DIR_NAME);
            if old_packs.is_dir() {
                copy_dir_recursive(&old_packs, &new_packs)?;
            }
            // Verify migrated DB opens cleanly before rewriting bootstrap.json.
            let opened = Arc::new(Database::open(&new_db_path)?);
            if let Ok(mut g) = self.db_handle.write() {
                *g = Some(Arc::clone(&opened));
            }
            Some(opened)
        } else {
            self.open_or_get_db()?
        };

        // Always update bootstrap.json unconditionally (even when no runtime was active).
        let ptr = BootstrapPointer::new(
            new_data_dir.to_path_buf(),
            new_sync_root.to_path_buf(),
            unix_now_ms(),
        );
        save_bootstrap(&self.bootstrap_path, &ptr)?;

        // Re-activate runtime cleanly if vault keys & primary account are present.
        if let Some(db) = new_db
            && let Some((keys, salt)) = Self::load_vault_keys(&db)?
            && let Some(primary) = db.get_primary_account()?
            && primary.channel_id != 0
        {
            self.activate_runtime(
                db,
                Arc::new(keys),
                salt,
                new_sync_root.to_path_buf(),
                new_data_dir.to_path_buf(),
                rt_handle,
            )
            .await?;
        }
        Ok(())
    }

    /// Gracefully shuts down boot task, active background services, and Telegram transports.
    pub async fn shutdown_gracefully(&self) {
        self.mark_quitting();
        if let Some(boot) = self.boot_task.lock().ok().and_then(|mut g| g.take()) {
            boot.abort();
            let _ = tokio::time::timeout(Duration::from_secs(2), boot).await;
        }
        if let Some(rt) = self.active.write().ok().and_then(|mut g| g.take()) {
            rt.shutdown().await;
        }
        let sessions: Vec<PendingAuthSession> = {
            let mut g = self.auth_sessions.lock().await;
            g.drain().map(|(_, s)| s).collect()
        };
        for s in sessions {
            s.transport.shutdown().await;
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

pub fn load_app_settings(db: &Database) -> Result<AppSettings> {
    let config = db.load_local_config()?.unwrap_or_else(|| LocalConfig {
        device_name: default_device_name(),
        ..Default::default()
    });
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

fn collect_active_remote_entries(db: &Database) -> Result<Vec<RemoteNodeEntry>> {
    let mut out = Vec::new();
    let mut stack = vec![ROOT_NODE_ID];
    while let Some(pid) = stack.pop() {
        for node in db.list_children(pid)? {
            if node.is_dir {
                stack.push(node.node_id);
                out.push(RemoteNodeEntry {
                    node_id: node.node_id,
                    parent_id: node.parent_id,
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
                    parent_id: node.parent_id,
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
    cf_slot: &Arc<Mutex<Option<SyncRootHandle>>>,
    db: &Arc<Database>,
    evt: RemoteChangeEvent,
) {
    let Ok(guard) = cf_slot.lock() else {
        return;
    };
    let Some(handle) = guard.as_ref() else {
        return;
    };
    match evt {
        RemoteChangeEvent::DirCreated { node, rel_path }
        | RemoteChangeEvent::Restored { node, rel_path } => {
            if !rel_path.is_empty() {
                let size = node
                    .current_version_id
                    .and_then(|vid| db.get_version(vid).ok().flatten())
                    .map(|v| v.plain_size)
                    .unwrap_or(0);
                let entry = RemoteNodeEntry {
                    node_id: node.node_id,
                    parent_id: node.parent_id,
                    name: node.name,
                    is_dir: node.is_dir,
                    size,
                    mtime_ms: node.updated_at,
                    created_ms: node.created_at,
                };
                if let Err(err) = handle.upsert_remote_placeholder(&rel_path, &entry, false) {
                    warn!(path = %rel_path, error = %err, "failed to upsert remote placeholder");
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
                    parent_id: node.parent_id,
                    name: node.name,
                    is_dir: false,
                    size: version.plain_size,
                    mtime_ms: version.mtime,
                    created_ms: node.created_at,
                };
                if let Err(err) = handle.upsert_remote_placeholder(&rel_path, &entry, false) {
                    warn!(path = %rel_path, error = %err, "failed to update remote placeholder");
                }
            }
        }
        RemoteChangeEvent::MovedOrRenamed {
            old_rel_path,
            new_rel_path,
            ..
        } => {
            if !old_rel_path.is_empty()
                && !new_rel_path.is_empty()
                && let Err(err) = handle.rename_remote_placeholder(&old_rel_path, &new_rel_path)
            {
                warn!(old = %old_rel_path, new = %new_rel_path, error = %err, "failed to rename remote placeholder");
            }
        }
        RemoteChangeEvent::SoftDeleted {
            rel_path, is_dir, ..
        }
        | RemoteChangeEvent::HardDeleted {
            rel_path, is_dir, ..
        } => {
            if !rel_path.is_empty()
                && let Err(err) = handle.remove_remote_placeholder(&rel_path, is_dir)
            {
                warn!(path = %rel_path, error = %err, "failed to remove remote placeholder");
            }
        }
    }
}

pub fn ensure_computers_sync_root(db: &Database, label: &str) -> Result<(NodeId, String)> {
    let device_name = db
        .load_local_config()?
        .map(|c| c.device_name)
        .unwrap_or_else(default_device_name);
    let safe_label: String = label
        .chars()
        .map(|c| if matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') { '-' } else { c })
        .collect();
    let display = format!("/Computers/{device_name}/{}", safe_label.trim());
    let now_ms = unix_now_ms();
    let node = crate::adapters::ensure_dir_path_with_ops(db, &display, now_ms)?;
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
