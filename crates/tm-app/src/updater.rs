//! Tauri v2 updater integration with explicit configuration/error reporting and safe shutdown.

use std::sync::Arc;
use std::time::Duration;

use tauri::{AppHandle, Emitter};
use tauri_plugin_updater::UpdaterExt;
use tm_core::{Result, TmError};
use tracing::warn;

use crate::bootstrap::unix_now_ms;
use crate::dto::UpdateInfo;
use crate::state::AppState;
use crate::window::EVENT_UPDATE;

const AUTO_UPDATE_INTERVAL: Duration = Duration::from_secs(6 * 3600);
const AUTO_UPDATE_INITIAL_DELAY: Duration = Duration::from_secs(60);

/// Checks for available updates via `tauri-plugin-updater` and broadcasts `tm:update`.
pub async fn check_for_updates(app: &AppHandle, state: &AppState) -> UpdateInfo {
    let current = env!("CARGO_PKG_VERSION").to_string();
    let now = unix_now_ms();
    let info = match app.updater() {
        Ok(updater) => match updater.check().await {
            Ok(Some(update)) => UpdateInfo {
                current_version: current,
                latest_version: Some(update.version),
                update_available: true,
                release_notes: update.body,
                published_at: update.date.map(|d| d.to_string()),
                checked_at: now,
                configured: true,
                error: None,
            },
            Ok(None) => UpdateInfo {
                current_version: current.clone(),
                latest_version: Some(current),
                update_available: false,
                release_notes: None,
                published_at: None,
                checked_at: now,
                configured: true,
                error: None,
            },
            Err(err) => {
                warn!(error = %err, "update check failed");
                UpdateInfo {
                    current_version: current,
                    latest_version: None,
                    update_available: false,
                    release_notes: None,
                    published_at: None,
                    checked_at: now,
                    configured: true,
                    error: Some(err.to_string()),
                }
            }
        },
        Err(err) => {
            warn!(error = %err, "updater plugin not configured");
            UpdateInfo {
                current_version: current,
                latest_version: None,
                update_available: false,
                release_notes: None,
                published_at: None,
                checked_at: now,
                configured: false,
                error: Some(err.to_string()),
            }
        }
    };

    if let Ok(mut g) = state.latest_update.write() {
        *g = Some(info.clone());
    }
    let _ = app.emit(EVENT_UPDATE, &info);
    info
}

/// Downloads the latest update first, then gracefully shuts down the daemon before installing
/// so `tauri-plugin-updater`'s exit cannot bypass pack/outbox flush or `CfDisconnectSyncRoot`.
pub async fn download_and_install(app: &AppHandle, state: &AppState) -> Result<()> {
    let updater = app
        .updater()
        .map_err(|e| TmError::Configuration(format!("updater not configured: {e}")))?;
    let update = updater
        .check()
        .await
        .map_err(|e| TmError::Internal(format!("update check failed: {e}")))?
        .ok_or_else(|| TmError::NotFound("no update available".into()))?;
    let bytes = update
        .download(|_chunk, _total| {}, || {})
        .await
        .map_err(|e| TmError::Internal(format!("update download failed: {e}")))?;
    state.shutdown_gracefully().await;
    update
        .install(bytes)
        .map_err(|e| TmError::Internal(format!("update install failed: {e}")))?;
    app.exit(0);
    Ok(())
}

/// Periodically checks GitHub releases in the background when `LocalConfig::auto_update` is enabled.
pub fn spawn_auto_update_loop(app: AppHandle, state: Arc<AppState>) {
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(AUTO_UPDATE_INITIAL_DELAY).await;
        loop {
            if state.is_quitting() {
                break;
            }
            let enabled = state
                .open_or_get_db()
                .ok()
                .flatten()
                .and_then(|db| db.load_local_config().ok().flatten())
                .is_some_and(|c| c.auto_update);
            if enabled {
                let _ = check_for_updates(&app, &state).await;
            }
            tokio::time::sleep(AUTO_UPDATE_INTERVAL).await;
        }
    });
}
