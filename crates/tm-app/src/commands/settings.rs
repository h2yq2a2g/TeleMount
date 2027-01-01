//! Settings, proxy validation, language, auto-updater, and external URL Tauri commands.

use std::sync::Arc;

use tauri::{AppHandle, State};
use tauri_plugin_autostart::ManagerExt;
use tm_cfapi::validate_ntfs_path;
use tm_core::{Language, TmError};
use tm_tg::validate_proxy_url;

use crate::dto::{AppSettings, IpcResult, ProxyValidationResult, UpdateInfo, to_ipc_err};
use crate::state::{
    AppState, KV_MD_SYNC_ENABLED, KV_MD_SYNC_INTERVAL_SECS, load_app_settings,
};
use crate::tray::refresh_tray_menu;
use crate::updater;

#[tauri::command]
pub fn get_settings(state: State<'_, Arc<AppState>>) -> IpcResult<AppSettings> {
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    load_app_settings(&db).map_err(to_ipc_err)
}

#[tauri::command]
pub async fn save_settings(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    mut settings: AppSettings,
) -> IpcResult<AppSettings> {
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    let prev = db.load_local_config().map_err(to_ipc_err)?;

    // Normalize and validate paths & proxy URL before mutating OS/DB state.
    if settings.config.sync_root.as_os_str().is_empty()
        || settings.config.data_dir.as_os_str().is_empty()
    {
        return Err(to_ipc_err(TmError::InvalidInput(
            "sync_root and data_dir must not be empty".into(),
        )));
    }
    validate_ntfs_path(&settings.config.sync_root).map_err(to_ipc_err)?;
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
    settings.multi_device_sync_interval_secs = settings.multi_device_sync_interval_secs.max(10);

    // Apply autostart FIRST and propagate errors so DB/UI never drifts from Windows Run registry.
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

    let proxy_changed = prev
        .as_ref()
        .map(|p| p.proxy_url != settings.config.proxy_url)
        .unwrap_or(false);
    let paths_changed = prev
        .as_ref()
        .map(|p| p.sync_root != settings.config.sync_root || p.data_dir != settings.config.data_dir)
        .unwrap_or(true);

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

    // Wake periodic multi-device sync loop so interval/enable changes take effect immediately.
    state.sync_wake.notify_one();

    // Relocate storage safely if sync_root or data_dir changed.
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
        state
            .relocate_storage(
                old_sr,
                old_dd,
                &settings.config.sync_root,
                &settings.config.data_dir,
                rt_handle,
            )
            .await
            .map_err(to_ipc_err)?;
    }

    // Apply live rate limits, pause state, cache limit, proxy reconnect, and protected paths.
    if let Some(rt) = state.active_runtime() {
        rt.engine
            .tg_pool()
            .set_rate_limits(settings.config.up_limit_kbps, settings.config.down_limit_kbps);
        if settings.config.sync_paused {
            let _ = rt.engine.pause_sync();
            rt.local_sync.pause();
        } else {
            let _ = rt.engine.resume_sync();
            rt.local_sync.resume();
        }
        rt.engine
            .tg_pool()
            .set_proxy_url(settings.config.proxy_url.clone())
            .map_err(to_ipc_err)?;
        if proxy_changed && !paths_changed {
            let db_reconn = Arc::clone(&rt.db);
            let errs = rt
                .engine
                .tg_pool()
                .reconnect_all(|account_id, _role, proxy_url| {
                    let db_acc = Arc::clone(&db_reconn);
                    async move {
                        let acc = db_acc
                            .get_account(account_id)?
                            .ok_or_else(|| TmError::NotFound(format!("account {account_id}")))?;
                        crate::state::connect_account_transport(&db_acc, &acc, proxy_url).await
                    }
                })
                .await;
            if let Some((_, first_err)) = errs.into_iter().next() {
                return Err(to_ipc_err(first_err));
            }
        }
        if let Ok(g) = rt.cf_handle.lock()
            && let Some(h) = g.as_ref()
        {
            h.space_manager()
                .set_cache_limit_bytes(settings.config.cache_limit_bytes);
        }
        rt.local_sync.update_protected_paths(
            settings.config.sync_root.clone(),
            settings.config.data_dir.clone(),
        );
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
