//! Destroy-on-close WebView2 window management and throttled event broadcasting.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tauri::{AppHandle, Emitter, Manager, WebviewUrl, WebviewWindowBuilder, WindowEvent};
use tracing::warn;

use crate::state::AppState;

pub const MAIN_WINDOW_LABEL: &str = "main";
pub const EVENT_TRANSFERS: &str = "tm:transfers";
pub const EVENT_DASHBOARD: &str = "tm:dashboard";
pub const EVENT_CONFLICT: &str = "tm:conflict";
pub const EVENT_UPDATE: &str = "tm:update";

static WINDOW_CREATING: AtomicBool = AtomicBool::new(false);

struct WindowCreatingGuard;

impl Drop for WindowCreatingGuard {
    fn drop(&mut self) {
        WINDOW_CREATING.store(false, Ordering::Release);
    }
}

fn spawn_auth_session_cleanup(app: &AppHandle) {
    if let Some(state) = app.try_state::<Arc<AppState>>() {
        let state_clone = Arc::clone(&state);
        tauri::async_runtime::spawn(async move {
            state_clone.cleanup_auth_sessions().await;
        });
    }
}

/// Focuses the existing main window or creates a fresh WebView2 window on demand.
///
/// Guarded by an `AtomicBool` RAII drop-guard so rapid tray double-clicks or concurrent
/// single-instance wakeups cannot invoke `WebviewWindowBuilder::build()` twice for `"main"`.
pub fn show_or_create_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window(MAIN_WINDOW_LABEL) {
        let _ = win.unminimize();
        let _ = win.show();
        let _ = win.set_focus();
        return;
    }

    if WINDOW_CREATING
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let _guard = WindowCreatingGuard;

    // Re-check after acquiring guard in case another caller just finished building `"main"`.
    if let Some(win) = app.get_webview_window(MAIN_WINDOW_LABEL) {
        let _ = win.unminimize();
        let _ = win.show();
        let _ = win.set_focus();
        return;
    }

    match WebviewWindowBuilder::new(app, MAIN_WINDOW_LABEL, WebviewUrl::App("index.html".into()))
        .title("TeleMount")
        .inner_size(1120.0, 720.0)
        .min_inner_size(900.0, 600.0)
        .center()
        .build()
    {
        Ok(win) => {
            let win_clone = win.clone();
            let app_clone = app.clone();
            win.on_window_event(move |event| match event {
                WindowEvent::CloseRequested { api, .. } => {
                    // Destroy WebView2 completely when closing to tray so RAM drops back to ~15-25 MB,
                    // and drain any abandoned Telegram auth sessions whose Svelte `onDestroy` won't run.
                    api.prevent_close();
                    spawn_auth_session_cleanup(&app_clone);
                    if let Err(err) = win_clone.destroy() {
                        warn!(error = %err, "failed to destroy main WebView2 window on close");
                        crate::append_startup_log(
                            "WARN",
                            &format!("failed to destroy main WebView2 window on close: {err}"),
                        );
                    }
                }
                WindowEvent::Destroyed => {
                    spawn_auth_session_cleanup(&app_clone);
                }
                _ => {}
            });
            let _ = win.set_focus();
        }
        Err(err) => {
            warn!(error = %err, "failed to create main WebView2 window");
            crate::append_startup_log(
                "ERROR",
                &format!("failed to create main WebView2 window: {err}"),
            );
        }
    }
}

/// Emits throttled `tm:transfers` (up to 4 Hz) and `tm:dashboard` (1 Hz) ONLY while the main
/// window exists — zero JSON serialization or CPU overhead while minimized to tray.
pub fn spawn_event_broadcaster(app: AppHandle, state: Arc<AppState>) {
    tauri::async_runtime::spawn(async move {
        let mut tick: u64 = 0;
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if state.is_quitting() {
                break;
            }
            if app.get_webview_window(MAIN_WINDOW_LABEL).is_none() {
                continue;
            }
            let Some(rt) = state.active_runtime() else {
                continue;
            };

            let transfers = rt.engine.tg_pool().aggregate_transfers();
            let _ = app.emit(EVENT_TRANSFERS, &transfers);

            tick = tick.wrapping_add(1);
            if tick.is_multiple_of(4)
                && let Ok(ov) = rt.engine.dashboard_overview(rt.is_sync_root_mounted())
            {
                let _ = app.emit(EVENT_DASHBOARD, &ov);
            }
        }
    });
}
