//! Onboarding & storage probe Tauri commands.

use std::path::PathBuf;
use std::sync::Arc;

use tauri::{AppHandle, State};
use tm_cfapi::{list_drives as cf_list_drives, suggest_default_paths, validate_ntfs_path};
use tm_core::{
    AccountId, BackupSnapshotInfo, DriveInfo, OnboardingState, SNAPSHOT_FILE_EXT,
    SNAPSHOT_FILE_PREFIX, TmError,
};
use tm_crypto::{MasterKeys, generate_passphrase, generate_salt};
use tm_engine::parse_snapshot_watermark;
use tm_tg::{ChannelRef, ListDocsFilter};

use crate::dto::{
    IpcResult, StorageValidationResult, SuggestedStoragePaths, parse_ipc_id, to_ipc_err,
};
use crate::state::{
    AppState, KV_VAULT_MASTER_KEY_DPAPI, KV_VAULT_SALT_HEX, connect_account_transport,
};
use crate::tray::refresh_tray_menu;

#[tauri::command]
pub fn get_app_version() -> &'static str {
    static LOGGED: std::sync::Once = std::sync::Once::new();
    LOGGED.call_once(|| {
        crate::append_startup_log("INFO", "IPC ready: get_app_version called by UI");
    });
    env!("CARGO_PKG_VERSION")
}

#[tauri::command]
pub fn get_onboarding_state(state: State<'_, Arc<AppState>>) -> IpcResult<OnboardingState> {
    static LOGGED: std::sync::Once = std::sync::Once::new();
    LOGGED.call_once(|| {
        crate::append_startup_log("INFO", "IPC ready: get_onboarding_state called by UI");
    });
    state.onboarding_state().map_err(to_ipc_err)
}

#[tauri::command]
pub fn list_drives() -> IpcResult<Vec<DriveInfo>> {
    cf_list_drives().map_err(to_ipc_err)
}

#[tauri::command]
pub fn suggest_storage_paths() -> IpcResult<SuggestedStoragePaths> {
    let s = suggest_default_paths().map_err(to_ipc_err)?;
    Ok(SuggestedStoragePaths {
        sync_root: s.sync_root.to_string_lossy().into_owned(),
        data_dir: s.data_dir.to_string_lossy().into_owned(),
        recommended_drive: s.drive,
    })
}

#[tauri::command]
pub fn validate_storage_path(path: String) -> StorageValidationResult {
    let trimmed = path.trim();
    let p = PathBuf::from(trimmed);
    let fs_name = tm_cfapi::query_path_filesystem(&p)
        .map(|(_, fs)| fs)
        .unwrap_or_default();
    let free_bytes = cf_list_drives()
        .ok()
        .and_then(|drives| {
            let p_low = trimmed.to_lowercase();
            drives
                .into_iter()
                .find(|d| p_low.starts_with(&d.mount_point.to_lowercase()))
                .map(|d| d.free_bytes)
        })
        .unwrap_or(0);

    match validate_ntfs_path(&p) {
        Ok(()) => StorageValidationResult {
            valid: true,
            is_ntfs: true,
            file_system: if fs_name.is_empty() {
                "NTFS".to_string()
            } else {
                fs_name
            },
            free_bytes,
            message: None,
        },
        Err(err) => StorageValidationResult {
            valid: false,
            is_ntfs: tm_cfapi::is_ntfs_fs_name(&fs_name),
            file_system: fs_name,
            free_bytes,
            message: Some(err.to_string()),
        },
    }
}

#[tauri::command]
pub fn save_storage_config(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    sync_root: String,
    data_dir: String,
    cache_limit_bytes: u64,
) -> IpcResult<OnboardingState> {
    let sr = PathBuf::from(sync_root.trim());
    let dd = PathBuf::from(data_dir.trim());
    if sr.as_os_str().is_empty() || dd.as_os_str().is_empty() {
        return Err(to_ipc_err(TmError::InvalidInput(
            "sync_root and data_dir must not be empty".into(),
        )));
    }
    validate_ntfs_path(&sr).map_err(to_ipc_err)?;
    if tm_core::is_path_overlapping(&sr, &dd) {
        return Err(to_ipc_err(TmError::LoopDetected(
            "data_dir must lie outside sync_root".into(),
        )));
    }
    let _ = state
        .configure_storage(sr, dd, cache_limit_bytes)
        .map_err(to_ipc_err)?;
    refresh_tray_menu(&app, &state);
    state.onboarding_state().map_err(to_ipc_err)
}

#[tauri::command]
pub fn generate_vault_passphrase() -> IpcResult<String> {
    generate_passphrase().map_err(to_ipc_err)
}

#[tauri::command]
pub fn save_recovery_key_file(path: String, content: String) -> IpcResult<()> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(to_ipc_err(TmError::InvalidInput(
            "destination path must not be empty".into(),
        )));
    }
    let dest = PathBuf::from(trimmed);
    if let Some(parent) = dest.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| to_ipc_err(TmError::Io(e)))?;
    }
    let tmp = dest.with_file_name(format!(
        "{}.{}.tmp",
        dest.file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "recovery".into()),
        tm_core::NodeId::new().to_hyphenated()
    ));
    std::fs::write(&tmp, content.as_bytes()).map_err(|e| to_ipc_err(TmError::Io(e)))?;
    if let Err(err) = std::fs::rename(&tmp, &dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(to_ipc_err(TmError::Io(err)));
    }
    Ok(())
}

#[tauri::command]
pub async fn init_new_vault(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    passphrase: String,
) -> IpcResult<OnboardingState> {
    if passphrase.chars().count() < 8 {
        return Err(to_ipc_err(TmError::InvalidInput(
            "vault passphrase must be at least 8 characters".into(),
        )));
    }
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("storage must be configured first".into())))?;
    if db
        .get_local_kv(KV_VAULT_MASTER_KEY_DPAPI)
        .map_err(to_ipc_err)?
        .is_some()
        || db
            .get_local_kv(KV_VAULT_SALT_HEX)
            .map_err(to_ipc_err)?
            .is_some()
    {
        return Err(to_ipc_err(TmError::AlreadyExists(
            "vault keys are already initialized; refusing to overwrite existing vault".into(),
        )));
    }
    let salt = generate_salt().map_err(to_ipc_err)?;
    let keys = Arc::new(MasterKeys::derive(&passphrase, &salt).map_err(to_ipc_err)?);
    AppState::persist_vault_keys(&db, &keys, &salt).map_err(to_ipc_err)?;

    let cfg = db
        .load_local_config()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("local config missing".into())))?;
    let rt_handle = tokio::runtime::Handle::current();
    state
        .activate_runtime(db, keys, salt, cfg.sync_root, cfg.data_dir, rt_handle)
        .await
        .map_err(to_ipc_err)?;
    refresh_tray_menu(&app, &state);
    state.onboarding_state().map_err(to_ipc_err)
}

#[tauri::command]
pub async fn list_channel_snapshots(
    state: State<'_, Arc<AppState>>,
    account_id: Option<String>,
) -> IpcResult<Vec<BackupSnapshotInfo>> {
    let target_aid = match account_id {
        Some(raw) => Some(parse_ipc_id::<AccountId>(&raw, "account_id")?),
        None => None,
    };
    if let Some(rt) = state.active_runtime()
        && target_aid.is_none()
    {
        return rt.engine.list_snapshots().await.map_err(to_ipc_err);
    }

    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    let acc = match target_aid {
        Some(aid) => db.get_account(aid).map_err(to_ipc_err)?,
        None => db.get_primary_account().map_err(to_ipc_err)?,
    }
    .ok_or_else(|| to_ipc_err(TmError::NotFound("Telegram account not found".into())))?;

    if acc.channel_id == 0 {
        return Ok(Vec::new());
    }
    let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
    let filter = ListDocsFilter {
        prefix: Some(SNAPSHOT_FILE_PREFIX.to_string()),
        min_msg_id: 0,
        max_msg_id: 0,
        limit: 0,
    };

    // Reuse live transport from TgPool if available to avoid duplicate MTProto sessions.
    let live_tr = state
        .active_runtime()
        .and_then(|rt| rt.engine.tg_pool().get(acc.account_id));
    let docs = if let Some(tr) = live_tr {
        tr.list_channel_docs(ch, &filter).await.map_err(to_ipc_err)?
    } else {
        let proxy = db
            .load_local_config()
            .map_err(to_ipc_err)?
            .and_then(|c| c.proxy_url);
        let tr = connect_account_transport(&db, &acc, proxy)
            .await
            .map_err(to_ipc_err)?;
        let res = tr.list_channel_docs(ch, &filter).await;
        tr.shutdown().await;
        res.map_err(to_ipc_err)?
    };

    let mut out: Vec<BackupSnapshotInfo> = docs
        .into_iter()
        .filter(|d| d.file_name.ends_with(SNAPSHOT_FILE_EXT))
        .map(|d| BackupSnapshotInfo {
            tg_msg_id: d.msg_id,
            watermark_msg_id: parse_snapshot_watermark(&d.file_name).unwrap_or(0),
            file_name: d.file_name,
            cipher_size: d.size,
            created_at: d.date.saturating_mul(1_000),
            account_id: Some(acc.account_id),
        })
        .collect();
    out.sort_by_key(|s| std::cmp::Reverse(s.tg_msg_id));
    Ok(out)
}

#[tauri::command]
pub async fn restore_vault_from_snapshot(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    tg_msg_id: i64,
    passphrase: String,
    account_id: Option<String>,
) -> IpcResult<OnboardingState> {
    if tg_msg_id <= 0 {
        return Err(to_ipc_err(TmError::InvalidInput(
            "snapshot message ID must be positive".into(),
        )));
    }
    let target_aid = match account_id {
        Some(raw) => Some(parse_ipc_id::<AccountId>(&raw, "account_id")?),
        None => None,
    };

    // Shut down any active runtime FIRST so we never hold a duplicate MTProto session or overwrite
    // catalog tables under live background loops/watchers.
    if let Some(prev) = state.active.write().ok().and_then(|mut g| g.take()) {
        prev.shutdown().await;
    }

    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("storage must be configured first".into())))?;
    let acc = match target_aid {
        Some(aid) => db.get_account(aid).map_err(to_ipc_err)?,
        None => db.get_primary_account().map_err(to_ipc_err)?,
    }
    .ok_or_else(|| to_ipc_err(TmError::NotFound("Telegram account not found".into())))?;
    if acc.channel_id == 0 {
        return Err(to_ipc_err(TmError::Configuration(
            "Telegram account channel is not configured".into(),
        )));
    }

    let cfg = db
        .load_local_config()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("local config missing".into())))?;
    let tr = connect_account_transport(&db, &acc, cfg.proxy_url.clone())
        .await
        .map_err(to_ipc_err)?;
    let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
    let download_res: tm_core::Result<Vec<u8>> = async {
        let meta = tr.refresh_doc_meta(ch, tg_msg_id).await?;
        tr.download_full(ch, &meta.locator()).await
    }
    .await;
    tr.shutdown().await;
    let bytes = download_res.map_err(to_ipc_err)?;

    let report = db
        .import_catalog_snapshot(&bytes, &passphrase)
        .map_err(to_ipc_err)?;
    db.save_watermark_msg_id(report.watermark_msg_id)
        .map_err(to_ipc_err)?;
    let _ = db.delete_sync_applied_above(report.watermark_msg_id);
    AppState::persist_vault_keys(&db, &report.master_keys, &report.vault_salt)
        .map_err(to_ipc_err)?;

    let rt_handle = tokio::runtime::Handle::current();
    let active = state
        .activate_runtime(
            db,
            Arc::new(report.master_keys),
            report.vault_salt,
            cfg.sync_root,
            cfg.data_dir,
            rt_handle,
        )
        .await
        .map_err(to_ipc_err)?;
    let _ = active.engine.pull_remote_ops().await;
    let active_rec = Arc::clone(&active);
    let _ = tokio::task::spawn_blocking(move || active_rec.reconcile_catalog_placeholders()).await;
    refresh_tray_menu(&app, &state);
    state.onboarding_state().map_err(to_ipc_err)
}
