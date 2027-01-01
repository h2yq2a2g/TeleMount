//! Onboarding & storage probe Tauri commands.

use std::path::PathBuf;
use std::sync::Arc;

use tauri::{AppHandle, State};
use tm_cfapi::{list_drives as cf_list_drives, suggest_default_paths, validate_ntfs_path};
use tm_core::{
    AccountId, BackupSnapshotInfo, DriveInfo, OnboardingState, SNAPSHOT_FILE_EXT,
    SNAPSHOT_FILE_PREFIX, TmError,
};
use tm_crypto::{
    MasterKeys, MetadataKind, generate_passphrase, generate_salt, open_metadata_with_passphrase,
};
use tm_engine::parse_snapshot_watermark;
use tm_tg::{ChannelRef, ListDocsFilter};
use tracing::warn;

use crate::dto::{
    IpcResult, StorageValidationResult, SuggestedStoragePaths, parse_ipc_id, to_ipc_err,
};
use crate::state::{
    AppState, KV_VAULT_MASTER_KEY_DPAPI, KV_VAULT_SALT_HEX, connect_account_transport,
    heal_account_channel_hash,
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
pub async fn list_drives() -> IpcResult<Vec<DriveInfo>> {
    tokio::task::spawn_blocking(cf_list_drives)
        .await
        .map_err(|e| to_ipc_err(TmError::Internal(format!("list_drives join: {e}"))))?
        .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn suggest_storage_paths() -> IpcResult<SuggestedStoragePaths> {
    let s = tokio::task::spawn_blocking(suggest_default_paths)
        .await
        .map_err(|e| to_ipc_err(TmError::Internal(format!("suggest_storage_paths join: {e}"))))?
        .map_err(to_ipc_err)?;
    Ok(SuggestedStoragePaths {
        sync_root: s.sync_root.to_string_lossy().into_owned(),
        data_dir: s.data_dir.to_string_lossy().into_owned(),
        recommended_drive: s.drive,
    })
}

#[tauri::command]
pub async fn validate_storage_path(path: String) -> StorageValidationResult {
    tokio::task::spawn_blocking(move || {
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
    })
    .await
    .unwrap_or_else(|e| StorageValidationResult {
        valid: false,
        is_ntfs: false,
        file_system: String::new(),
        free_bytes: 0,
        message: Some(format!("path validation task failed: {e}")),
    })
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
    state.abort_and_await_boot_task().await;
    let _rt_guard = state.runtime_lock.lock().await;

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
    let pass_owned = passphrase.clone();
    let keys = Arc::new(
        tokio::task::spawn_blocking(move || MasterKeys::derive(&pass_owned, &salt))
            .await
            .map_err(|e| to_ipc_err(TmError::Internal(format!("key derivation join: {e}"))))?
            .map_err(to_ipc_err)?,
    );
    AppState::persist_vault_keys(&db, &keys, &salt).map_err(to_ipc_err)?;

    let cfg = match db.load_local_config().map_err(to_ipc_err)? {
        Some(cfg) => cfg,
        None => {
            let _ = db.delete_local_kv(KV_VAULT_MASTER_KEY_DPAPI);
            let _ = db.delete_local_kv(KV_VAULT_SALT_HEX);
            return Err(to_ipc_err(TmError::Configuration("local config missing".into())));
        }
    };
    let rt_handle = tokio::runtime::Handle::current();
    if let Err(err) = state
        .activate_runtime_locked(
            Arc::clone(&db),
            keys,
            salt,
            cfg.sync_root,
            cfg.data_dir,
            rt_handle,
        )
        .await
    {
        // Roll back persisted vault keys on activation failure so retries are not blocked by AlreadyExists.
        let _ = db.delete_local_kv(KV_VAULT_MASTER_KEY_DPAPI);
        let _ = db.delete_local_kv(KV_VAULT_SALT_HEX);
        return Err(to_ipc_err(err));
    }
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
        match rt.engine.list_snapshots().await {
            Ok(list) => return Ok(list),
            Err(err) if tm_tg::is_channel_invalid_error(&err) => {
                if let Ok(Some(acc)) = rt.db.get_primary_account()
                    && let Some(tr) = rt.engine.tg_pool().get(acc.account_id)
                    && let Ok(Some(healed)) = heal_account_channel_hash(&rt.db, &acc, &tr).await
                {
                    let healed_ch = ChannelRef::new(healed.channel_id, healed.channel_access_hash);
                    let filter = ListDocsFilter {
                        prefix: Some(SNAPSHOT_FILE_PREFIX.to_string()),
                        min_msg_id: 0,
                        max_msg_id: 0,
                        limit: 0,
                    };
                    let docs = tr
                        .list_channel_docs(healed_ch, &filter)
                        .await
                        .map_err(to_ipc_err)?;
                    return Ok(docs_to_snapshots(docs, Some(healed.account_id)));
                }
                return Err(to_ipc_err(err));
            }
            Err(err) => return Err(to_ipc_err(err)),
        }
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
        list_docs_with_channel_heal(&db, &acc, &tr, ch, &filter)
            .await
            .map_err(to_ipc_err)?
    } else {
        let proxy = db
            .load_local_config()
            .map_err(to_ipc_err)?
            .and_then(|c| c.proxy_url);
        let tr = connect_account_transport(&db, &acc, proxy)
            .await
            .map_err(to_ipc_err)?;
        let res = list_docs_with_channel_heal(&db, &acc, &tr, ch, &filter).await;
        tr.shutdown().await;
        res.map_err(to_ipc_err)?
    };

    Ok(docs_to_snapshots(docs, Some(acc.account_id)))
}

fn docs_to_snapshots(
    docs: Vec<tm_tg::UploadedDoc>,
    account_id: Option<AccountId>,
) -> Vec<BackupSnapshotInfo> {
    let mut out: Vec<BackupSnapshotInfo> = docs
        .into_iter()
        .filter(|d| d.file_name.ends_with(SNAPSHOT_FILE_EXT))
        .map(|d| BackupSnapshotInfo {
            tg_msg_id: d.msg_id,
            watermark_msg_id: parse_snapshot_watermark(&d.file_name).unwrap_or(0),
            file_name: d.file_name,
            cipher_size: d.size,
            created_at: d.date.saturating_mul(1_000),
            account_id,
        })
        .collect();
    out.sort_by_key(|s| std::cmp::Reverse(s.tg_msg_id));
    out
}

async fn list_docs_with_channel_heal(
    db: &Arc<tm_db::Database>,
    acc: &tm_core::AccountRecord,
    tr: &Arc<dyn tm_tg::TgTransport>,
    ch: ChannelRef,
    filter: &ListDocsFilter,
) -> tm_core::Result<Vec<tm_tg::UploadedDoc>> {
    match tr.list_channel_docs(ch, filter).await {
        Ok(docs) => Ok(docs),
        Err(err) if tm_tg::is_channel_invalid_error(&err) => {
            if let Some(healed) = heal_account_channel_hash(db, acc, tr).await? {
                let healed_ch = ChannelRef::new(healed.channel_id, healed.channel_access_hash);
                return tr.list_channel_docs(healed_ch, filter).await;
            }
            Err(err)
        }
        Err(err) => Err(err),
    }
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

    // STEP 1: Download the `.tm2db` snapshot BEFORE shutting down `state.active` so network errors
    // never leave the running app unmounted/bricked (reusing the live TgPool transport if present).
    let live_tr = state
        .active_runtime()
        .and_then(|rt| rt.engine.tg_pool().get(acc.account_id));
    let (tr, owned_tr) = if let Some(live) = live_tr {
        (live, false)
    } else {
        let tmp = connect_account_transport(&db, &acc, cfg.proxy_url.clone())
            .await
            .map_err(to_ipc_err)?;
        (tmp, true)
    };
    let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
    let download_res: tm_core::Result<Vec<u8>> = async {
        match tr.refresh_doc_meta(ch, tg_msg_id).await {
            Ok(meta) => tr.download_full(ch, &meta.locator()).await,
            Err(err) if tm_tg::is_channel_invalid_error(&err) => {
                if let Some(healed) = heal_account_channel_hash(&db, &acc, &tr).await? {
                    let healed_ch =
                        ChannelRef::new(healed.channel_id, healed.channel_access_hash);
                    let meta = tr.refresh_doc_meta(healed_ch, tg_msg_id).await?;
                    return tr.download_full(healed_ch, &meta.locator()).await;
                }
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
    .await;
    if owned_tr {
        tr.shutdown().await;
    }
    let bytes = download_res.map_err(to_ipc_err)?;

    // STEP 2: Verify passphrase & authenticate/decrypt `.tm2db` in memory BEFORE touching `state.active`!
    let bytes_for_verify = bytes.clone();
    let pass_for_verify = passphrase.clone();
    let (derived_keys, _verified_salt) = tokio::task::spawn_blocking(move || {
        open_metadata_with_passphrase(
            Some(MetadataKind::Snapshot),
            &pass_for_verify,
            &bytes_for_verify,
        )
        .map(|(_, keys, salt, _plain)| (keys, salt))
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("snapshot verify join: {e}"))))?
    .map_err(to_ipc_err)?;

    // STEP 3: Now abort any in-flight boot_task, serialize under `runtime_lock`, and shut down
    // the previous runtime safely while keeping rollback info if DB import or activation fails.
    state.abort_and_await_boot_task().await;
    let _rt_guard = state.runtime_lock.lock().await;

    let prev_keys = AppState::load_vault_keys(&db).ok().flatten();
    let prev_rt = state.active.write().ok().and_then(|mut g| g.take());
    let prev_had_runtime = prev_rt.is_some();
    let prev_paths = prev_rt
        .as_ref()
        .map(|rt| (rt.sync_root.clone(), rt.data_dir.clone()));
    if let Some(prev) = prev_rt {
        prev.shutdown().await;
    }

    let db_import = Arc::clone(&db);
    let restore_channel_id = Some(acc.channel_id);
    let import_res = tokio::task::spawn_blocking(move || {
        db_import.import_catalog_snapshot_with_keys_for_channel(
            &bytes,
            &derived_keys,
            restore_channel_id,
        )
    })
    .await
    .map_err(|e| TmError::Internal(format!("snapshot import join: {e}")))
    .and_then(|r| r);

    let rt_handle = tokio::runtime::Handle::current();
    let report = match import_res {
        Ok(rep) => rep,
        Err(err) => {
            warn!(error = %err, "catalog snapshot import failed; restoring previous runtime");
            if prev_had_runtime
                && let Some((old_keys, old_salt)) = prev_keys
                && let Some((old_sr, old_dd)) = prev_paths
            {
                let _ = state
                    .activate_runtime_locked(
                        Arc::clone(&db),
                        Arc::new(old_keys),
                        old_salt,
                        old_sr,
                        old_dd,
                        rt_handle,
                    )
                    .await;
            }
            return Err(to_ipc_err(err));
        }
    };

    db.save_watermark_msg_id(report.watermark_msg_id)
        .map_err(to_ipc_err)?;
    let _ = db.delete_sync_applied_above(report.watermark_msg_id);
    AppState::persist_vault_keys(&db, &report.master_keys, &report.vault_salt)
        .map_err(to_ipc_err)?;

    let active = match state
        .activate_runtime_locked(
            Arc::clone(&db),
            Arc::new(report.master_keys),
            report.vault_salt,
            cfg.sync_root,
            cfg.data_dir,
            rt_handle.clone(),
        )
        .await
    {
        Ok(rt) => rt,
        Err(err) => {
            warn!(error = %err, "runtime activation failed after snapshot import; restoring previous runtime");
            if prev_had_runtime
                && let Some((old_keys, old_salt)) = prev_keys
                && let Some((old_sr, old_dd)) = prev_paths
            {
                let _ = AppState::persist_vault_keys(&db, &old_keys, &old_salt);
                let _ = state
                    .activate_runtime_locked(
                        Arc::clone(&db),
                        Arc::new(old_keys),
                        old_salt,
                        old_sr,
                        old_dd,
                        rt_handle,
                    )
                    .await;
            }
            return Err(to_ipc_err(err));
        }
    };

    let _ = active.engine.pull_remote_ops().await;
    let active_rec = Arc::clone(&active);
    let _ = tokio::task::spawn_blocking(move || active_rec.reconcile_catalog_placeholders()).await;
    refresh_tray_menu(&app, &state);
    state.onboarding_state().map_err(to_ipc_err)
}
