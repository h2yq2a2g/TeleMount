//! Settings, proxy validation, language, auto-updater, and external URL Tauri commands.

use std::sync::Arc;

use tauri::{AppHandle, State};
use tauri_plugin_autostart::ManagerExt;
use tm_cfapi::validate_ntfs_path;
use tm_core::{AccountId, Language, TmError};
use tm_tg::{TgPool, TgTransport, validate_proxy_url};

use crate::dto::{AppSettings, IpcResult, ProxyValidationResult, UpdateInfo, to_ipc_err};
use crate::state::{
    AppState, KV_MD_SYNC_ENABLED, KV_MD_SYNC_INTERVAL_SECS, load_app_settings,
    persist_local_sync_snapshot, same_storage_path,
};
use crate::tray::refresh_tray_menu;
use crate::updater;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;

fn sanitize_settings_ranges(settings: &mut AppSettings) {
    settings.config.cache_limit_bytes = settings
        .config
        .cache_limit_bytes
        .clamp(GIB, 2048 * GIB);
    settings.config.upload_threads = settings.config.upload_threads.clamp(1, 16);
    settings.config.vault.small_file_threshold_bytes = settings
        .config
        .vault
        .small_file_threshold_bytes
        .clamp(MIB, 512 * MIB);
    settings.config.vault.pack_target_bytes = settings
        .config
        .vault
        .pack_target_bytes
        .clamp(16 * MIB, 1900 * MIB);
    settings.config.vault.pack_idle_secs = settings.config.vault.pack_idle_secs.clamp(1, 300);
    settings.config.vault.large_part_size_bytes = settings
        .config
        .vault
        .large_part_size_bytes
        .clamp(64 * MIB, 1900 * MIB);
    let ratio = settings.config.vault.compact_dead_ratio;
    settings.config.vault.compact_dead_ratio = if ratio.is_finite() {
        ratio.clamp(0.10, 0.90)
    } else {
        0.40
    };
    settings.config.vault.read_ahead_bytes = settings
        .config
        .vault
        .read_ahead_bytes
        .clamp(256 * 1024, 64 * 1024 * 1024);
    settings.config.vault.max_versions = settings.config.vault.max_versions.clamp(1, 100);
    settings.config.vault.version_retention_days =
        settings.config.vault.version_retention_days.clamp(1, 3650);
    settings.config.vault.trash_retention_days =
        settings.config.vault.trash_retention_days.clamp(1, 365);
    settings.config.vault.snapshot_keep_count =
        settings.config.vault.snapshot_keep_count.clamp(1, 50);
    settings.multi_device_sync_interval_secs =
        settings.multi_device_sync_interval_secs.clamp(10, 3600);
}

#[tauri::command]
pub async fn get_settings(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> IpcResult<AppSettings> {
    let state_arc = Arc::clone(&state);
    let mut settings = tokio::task::spawn_blocking(move || -> tm_core::Result<AppSettings> {
        let db = state_arc
            .open_or_get_db()?
            .ok_or_else(|| TmError::Configuration("database not initialized".into()))?;
        load_app_settings(&db)
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("get_settings join: {e}"))))?
    .map_err(to_ipc_err)?;

    // Always overlay live Windows Registry autostart state so Settings stays in sync with Tray / Task Manager.
    settings.config.autostart = app
        .autolaunch()
        .is_enabled()
        .unwrap_or(settings.config.autostart);
    Ok(settings)
}

/// Atomically probes replacement transports for EVERY account in `pool` using `connector`
/// BEFORE swapping any transport into `pool`.
///
/// - If any account fails to connect/probe, every already-staged replacement transport is shut
///   down and `pool` remains completely untouched (zero partial multi-account proxy drift).
/// - When `commit_swap == true`, updates `pool.set_proxy_url(new_proxy)` and swaps all staged
///   transports in place; when `commit_swap == false` (pre-relocation validation), shuts down
///   staged test transports cleanly after proving connectivity.
pub(crate) async fn stage_and_apply_proxy_reconnect<F, Fut>(
    pool: &TgPool,
    new_proxy: Option<String>,
    commit_swap: bool,
    mut connector: F,
) -> tm_core::Result<()>
where
    F: FnMut(AccountId, Option<String>) -> Fut,
    Fut: std::future::Future<Output = tm_core::Result<Arc<dyn TgTransport>>>,
{
    let account_ids = pool.list_ids();
    let mut staged: Vec<(AccountId, Arc<dyn TgTransport>)> = Vec::with_capacity(account_ids.len());
    for account_id in account_ids {
        match connector(account_id, new_proxy.clone()).await {
            Ok(tr) => staged.push((account_id, tr)),
            Err(err) => {
                for (_, staged_tr) in staged {
                    staged_tr.shutdown().await;
                }
                return Err(err);
            }
        }
    }

    if !commit_swap {
        for (_, staged_tr) in staged {
            staged_tr.shutdown().await;
        }
        return Ok(());
    }

    pool.set_proxy_url(new_proxy)?;
    for (account_id, replacement) in staged {
        if let Err(err) = pool
            .reconnect_account(account_id, move |_, _, _| async move { Ok(replacement) })
            .await
        {
            tracing::warn!(%account_id, error = %err, "staged proxy transport swap skipped");
        }
    }
    Ok(())
}

#[tauri::command]
pub async fn save_settings(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    mut settings: AppSettings,
) -> IpcResult<AppSettings> {
    // Normalize, validate, and clamp paths, proxy URL, and numeric fields BEFORE mutating OS/DB state.
    if settings.config.sync_root.as_os_str().is_empty()
        || settings.config.data_dir.as_os_str().is_empty()
    {
        return Err(to_ipc_err(TmError::InvalidInput(
            "sync_root and data_dir must not be empty".into(),
        )));
    }
    let sr_check = settings.config.sync_root.clone();
    tokio::task::spawn_blocking(move || validate_ntfs_path(&sr_check))
        .await
        .map_err(|e| to_ipc_err(TmError::Internal(format!("validate_ntfs_path join: {e}"))))?
        .map_err(to_ipc_err)?;
    if tm_core::is_path_overlapping(&settings.config.sync_root, &settings.config.data_dir) {
        return Err(to_ipc_err(TmError::LoopDetected(
            "data_dir must lie outside sync_root".into(),
        )));
    }
    settings.config.proxy_url = settings
        .config
        .proxy_url
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if let Some(ref proxy) = settings.config.proxy_url {
        let parsed = validate_proxy_url(proxy).map_err(to_ipc_err)?;
        if !parsed.scheme.is_grammers_native() {
            return Err(to_ipc_err(TmError::Configuration(format!(
                "unsupported proxy scheme '{}' for grammers-mtsender 0.12.0; use socks5:// or socks5h://",
                parsed.scheme
            ))));
        }
    }
    sanitize_settings_ranges(&mut settings);

    // Read previous config in a scoped block and DROP `db: Arc<Database>` BEFORE `relocate_storage`
    // so SQLite closes its file handle cleanly during WAL truncate & relocation copy.
    let prev = {
        let db = state
            .open_or_get_db()
            .map_err(to_ipc_err)?
            .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
        db.load_local_config().map_err(to_ipc_err)?
    };

    let prev_proxy = prev.as_ref().and_then(|p| p.proxy_url.clone());
    let proxy_changed = prev_proxy != settings.config.proxy_url;
    let paths_changed = prev
        .as_ref()
        .map(|p| {
            !same_storage_path(&p.sync_root, &settings.config.sync_root)
                || !same_storage_path(&p.data_dir, &settings.config.data_dir)
        })
        .unwrap_or(true);

    // Atomically stage & probe ALL account transports on the new proxy BEFORE mutating `tg_pool`,
    // SQLite, or relocating paths. If any account fails, zero transports are swapped and rollback
    // is 100% atomic across multi-account setups.
    if proxy_changed && let Some(rt) = state.active_runtime() {
        let db_reconn = Arc::clone(&rt.db);
        if let Err(err) = stage_and_apply_proxy_reconnect(
            rt.engine.tg_pool(),
            settings.config.proxy_url.clone(),
            !paths_changed,
            |account_id, proxy_url| {
                let db_acc = Arc::clone(&db_reconn);
                async move {
                    let acc = db_acc
                        .get_account(account_id)?
                        .ok_or_else(|| TmError::NotFound(format!("account {account_id}")))?;
                    let tr =
                        crate::state::connect_account_transport(&db_acc, &acc, proxy_url).await?;
                    match crate::state::probe_account_auth_result(&tr, account_id).await {
                        Ok(_) => Ok(tr),
                        Err(probe_err) => {
                            tr.shutdown().await;
                            Err(probe_err)
                        }
                    }
                }
            },
        )
        .await
        {
            crate::state::emit_dashboard_event(Some(&app), &rt.engine, &rt.cf_handle);
            return Err(to_ipc_err(err));
        }
        crate::state::emit_dashboard_event(Some(&app), &rt.engine, &rt.cf_handle);
    }

    // Apply autostart and propagate errors so DB/UI never drifts from Windows Run registry.
    let auto_mgr = app.autolaunch();
    let auto_res = if settings.config.autostart {
        auto_mgr.enable()
    } else {
        auto_mgr.disable()
    };
    auto_res.map_err(|e| {
        to_ipc_err(TmError::Internal(format!(
            "failed to update Windows autostart setting: {e}"
        )))
    })?;

    // Relocate storage safely BEFORE persisting settings into the migrated DB.
    // Pass `proxy_override` when `proxy_changed` so the relocated runtime starts directly on the
    // new proxy instead of launching transports on the old proxy.
    if paths_changed {
        let old_sr = prev
            .as_ref()
            .map(|p| p.sync_root.as_path())
            .unwrap_or(settings.config.sync_root.as_path());
        let old_dd = prev
            .as_ref()
            .map(|p| p.data_dir.as_path())
            .unwrap_or(settings.config.data_dir.as_path());
        let rt_handle = tokio::runtime::Handle::current();
        let proxy_override = proxy_changed.then(|| settings.config.proxy_url.clone());
        state
            .relocate_storage_with_proxy(
                old_sr,
                old_dd,
                &settings.config.sync_root,
                &settings.config.data_dir,
                proxy_override,
                rt_handle,
            )
            .await
            .map_err(to_ipc_err)?;
    }

    // Persist settings into the current (or newly relocated) database.
    {
        let db = state
            .open_or_get_db()
            .map_err(to_ipc_err)?
            .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
        db.save_local_config(&settings.config).map_err(to_ipc_err)?;
        db.save_vault_settings(&settings.config.vault)
            .map_err(to_ipc_err)?;
        db.set_local_kv(
            KV_MD_SYNC_ENABLED,
            if settings.multi_device_sync_enabled {
                "true"
            } else {
                "false"
            },
        )
        .map_err(to_ipc_err)?;
        db.set_local_kv(
            KV_MD_SYNC_INTERVAL_SECS,
            &settings.multi_device_sync_interval_secs.to_string(),
        )
        .map_err(to_ipc_err)?;
    }
    state.set_pending_language(settings.config.language);

    // Wake periodic multi-device sync loop so interval/enable changes take effect immediately.
    state.sync_wake.notify_one();

    // Apply live rate limits, pause state, cache limit, read-ahead, proxy URL, and protected paths.
    if let Some(rt) = state.active_runtime() {
        let was_paused = rt.engine.is_paused();
        rt.engine
            .tg_pool()
            .set_rate_limits(settings.config.up_limit_kbps, settings.config.down_limit_kbps);
        if settings.config.sync_paused {
            let _ = rt.engine.pause_sync();
            rt.local_sync.pause();
        } else {
            let _ = rt.engine.resume_sync();
            rt.local_sync.resume();
            if was_paused {
                let rt_retry = Arc::clone(&rt);
                tauri::async_runtime::spawn(async move {
                    rt_retry.retry_dirty_nodes().await;
                });
            }
        }
        if paths_changed && proxy_changed {
            let _ = rt
                .engine
                .tg_pool()
                .set_proxy_url(settings.config.proxy_url.clone());
        }
        if let Ok(g) = rt.cf_handle.read()
            && let Some(h) = g.as_ref()
        {
            h.set_cache_limit_bytes(settings.config.cache_limit_bytes);
            h.set_read_ahead_bytes(settings.config.vault.read_ahead_bytes);
        }
        rt.local_sync.update_protected_paths(
            settings.config.sync_root.clone(),
            settings.config.data_dir.clone(),
        );
        persist_local_sync_snapshot(&rt.db, &rt.local_sync.status_snapshot());
        crate::state::emit_dashboard_event(Some(&app), &rt.engine, &rt.cf_handle);
    }

    refresh_tray_menu(&app, &state);
    Ok(settings)
}

#[tauri::command]
pub fn set_language(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    language: Language,
) -> IpcResult<Language> {
    // Always preserve pending Step-1 language in AppState so configure_storage & Tray inherit it.
    state.set_pending_language(language);
    if let Some(db) = state.open_or_get_db().map_err(to_ipc_err)?
        && let Some(mut cfg) = db.load_local_config().map_err(to_ipc_err)?
    {
        cfg.language = language;
        db.save_local_config(&cfg).map_err(to_ipc_err)?;
    }
    refresh_tray_menu(&app, &state);
    Ok(language)
}

#[tauri::command]
pub fn get_latest_update(state: State<'_, Arc<AppState>>) -> IpcResult<Option<UpdateInfo>> {
    Ok(state.latest_update.read().ok().and_then(|g| g.clone()))
}

#[tauri::command]
pub fn validate_proxy(proxy_url: Option<String>) -> ProxyValidationResult {
    let Some(raw) = proxy_url.filter(|s| !s.trim().is_empty()) else {
        return ProxyValidationResult {
            valid: true,
            scheme: None,
            message: None,
        };
    };
    match validate_proxy_url(&raw) {
        Ok(parsed) if parsed.scheme.is_grammers_native() => ProxyValidationResult {
            valid: true,
            scheme: Some(parsed.scheme.as_str().to_string()),
            message: None,
        },
        Ok(parsed) => ProxyValidationResult {
            valid: false,
            scheme: Some(parsed.scheme.as_str().to_string()),
            message: Some(format!(
                "scheme '{}' is not supported by grammers-mtsender 0.12.0; use socks5:// or socks5h://",
                parsed.scheme
            )),
        },
        Err(err) => ProxyValidationResult {
            valid: false,
            scheme: None,
            message: Some(err.to_string()),
        },
    }
}

#[tauri::command]
pub async fn check_for_updates(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> IpcResult<UpdateInfo> {
    Ok(updater::check_for_updates(&app, &state).await)
}

#[tauri::command]
pub async fn install_update(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> IpcResult<()> {
    updater::download_and_install(&app, &state)
        .await
        .map_err(to_ipc_err)
}

#[tauri::command]
pub fn open_external_url(url: String) -> IpcResult<()> {
    let trimmed = url.trim();
    if !trimmed.starts_with("https://") && !trimmed.starts_with("http://") {
        return Err(to_ipc_err(TmError::InvalidInput(
            "only http:// and https:// URLs are permitted".into(),
        )));
    }
    #[cfg(windows)]
    {
        std::process::Command::new("rundll32.exe")
            .args(["url.dll,FileProtocolHandler", trimmed])
            .spawn()
            .map_err(|e| to_ipc_err(TmError::Io(e)))?;
    }
    Ok(())
}
