//! System Tray icon and dynamic EN/VI context menu.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tauri::menu::{CheckMenuItem, Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::AppHandle;
use tauri_plugin_autostart::ManagerExt;
use tm_core::Language;
use tracing::warn;

use crate::state::AppState;
use crate::updater;
use crate::window::show_or_create_main_window;

pub const TRAY_ID: &str = "telemount-tray";

const MENU_OPEN: &str = "open";
const MENU_OPEN_FOLDER: &str = "open_folder";
const MENU_SYNC_NOW: &str = "sync_now";
const MENU_TOGGLE_PAUSE: &str = "toggle_pause";
const MENU_AUTOSTART: &str = "autostart";
const MENU_CHECK_UPDATES: &str = "check_updates";
const MENU_QUIT: &str = "quit";

struct TrayLabels {
    status: &'static str,
    open: &'static str,
    open_folder: &'static str,
    sync_now: &'static str,
    pause_or_resume: &'static str,
    autostart: &'static str,
    check_updates: &'static str,
    quit: &'static str,
}

fn labels_for(lang: Language, active: bool, booting: bool, paused: bool) -> TrayLabels {
    match lang {
        Language::En => TrayLabels {
            status: if !active {
                if booting {
                    "Status: Starting…"
                } else {
                    "Status: Setup required"
                }
            } else if paused {
                "Status: Sync paused"
            } else {
                "Status: Active"
            },
            open: "Open TeleMount",
            open_folder: "Open Sync Folder",
            sync_now: "Sync Now",
            pause_or_resume: if paused { "Resume Sync" } else { "Pause Sync" },
            autostart: "Run at Startup",
            check_updates: "Check for Updates",
            quit: "Quit TeleMount",
        },
        Language::Vi => TrayLabels {
            status: if !active {
                if booting {
                    "Trạng thái: Đang khởi động…"
                } else {
                    "Trạng thái: Cần thiết lập"
                }
            } else if paused {
                "Trạng thái: Đã tạm dừng"
            } else {
                "Trạng thái: Đang hoạt động"
            },
            open: "Mở TeleMount",
            open_folder: "Mở thư mục đồng bộ",
            sync_now: "Đồng bộ ngay",
            pause_or_resume: if paused { "Tiếp tục đồng bộ" } else { "Tạm dừng đồng bộ" },
            autostart: "Khởi động cùng Windows",
            check_updates: "Kiểm tra cập nhật",
            quit: "Thoát TeleMount",
        },
    }
}

pub fn build_tray_menu(app: &AppHandle, state: &AppState) -> tauri::Result<Menu<tauri::Wry>> {
    let lang = state.effective_language();
    let active_rt = state.active_runtime();
    let booting = active_rt.is_none() && state.is_booting();
    let paused = active_rt.as_ref().is_some_and(|rt| rt.engine.is_paused());
    let autostart_enabled = app.autolaunch().is_enabled().unwrap_or(false);
    let l = labels_for(lang, active_rt.is_some(), booting, paused);

    let status_item = MenuItem::with_id(app, "status", l.status, false, None::<&str>)?;
    let open_item = MenuItem::with_id(app, MENU_OPEN, l.open, true, None::<&str>)?;
    let folder_item =
        MenuItem::with_id(app, MENU_OPEN_FOLDER, l.open_folder, active_rt.is_some(), None::<&str>)?;
    let sync_item =
        MenuItem::with_id(app, MENU_SYNC_NOW, l.sync_now, active_rt.is_some(), None::<&str>)?;
    let pause_item = MenuItem::with_id(
        app,
        MENU_TOGGLE_PAUSE,
        l.pause_or_resume,
        active_rt.is_some(),
        None::<&str>,
    )?;
    let autostart_item = CheckMenuItem::with_id(
        app,
        MENU_AUTOSTART,
        l.autostart,
        true,
        autostart_enabled,
        None::<&str>,
    )?;
    let update_item = MenuItem::with_id(app, MENU_CHECK_UPDATES, l.check_updates, true, None::<&str>)?;
    let quit_item = MenuItem::with_id(app, MENU_QUIT, l.quit, true, None::<&str>)?;

    let sep1 = PredefinedMenuItem::separator(app)?;
    let sep2 = PredefinedMenuItem::separator(app)?;
    let sep3 = PredefinedMenuItem::separator(app)?;

    Menu::with_items(
        app,
        &[
            &status_item,
            &sep1,
            &open_item,
            &folder_item,
            &sync_item,
            &pause_item,
            &sep2,
            &autostart_item,
            &update_item,
            &sep3,
            &quit_item,
        ],
    )
}

/// Refreshes the system tray menu after language, pause, or activation changes.
pub fn refresh_tray_menu(app: &AppHandle, state: &AppState) {
    if let Some(tray) = app.tray_by_id(TRAY_ID)
        && let Ok(menu) = build_tray_menu(app, state)
    {
        let _ = tray.set_menu(Some(menu));
    }
}

/// Initializes the TeleMount system tray icon and wires menu + left-click handlers.
pub fn setup_tray(app: &AppHandle, state: Arc<AppState>) -> tauri::Result<()> {
    let menu = build_tray_menu(app, &state)?;
    let mut builder = TrayIconBuilder::with_id(TRAY_ID)
        .menu(&menu)
        .tooltip("TeleMount")
        .show_menu_on_left_click(false);

    if let Some(icon) = app.default_window_icon() {
        builder = builder.icon(icon.clone());
    }

    let state_click = Arc::clone(&state);
    builder
        .on_tray_icon_event(move |tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                let app = tray.app_handle();
                show_or_create_main_window(app);
                refresh_tray_menu(app, &state_click);
            }
        })
        .on_menu_event(move |app, event| {
            let id = event.id().as_ref();
            match id {
                MENU_OPEN => show_or_create_main_window(app),
                MENU_OPEN_FOLDER => {
                    if let Some(rt) = state.active_runtime() {
                        let _ = open_path_in_explorer(&rt.sync_root);
                    }
                }
                MENU_SYNC_NOW => {
                    if let Some(rt) = state.active_runtime() {
                        tauri::async_runtime::spawn(async move {
                            rt.retry_dirty_nodes().await;
                            let _ = rt.engine.sync_now().await;
                            let _ = rt.local_sync.reconcile_now().await;
                        });
                    }
                }
                MENU_TOGGLE_PAUSE => {
                    if let Some(rt) = state.active_runtime() {
                        if rt.engine.is_paused() {
                            let _ = rt.engine.resume_sync();
                            rt.local_sync.resume();
                            let rt_retry = Arc::clone(&rt);
                            tauri::async_runtime::spawn(async move {
                                rt_retry.retry_dirty_nodes().await;
                            });
                        } else {
                            let _ = rt.engine.pause_sync();
                            rt.local_sync.pause();
                        }
                        refresh_tray_menu(app, &state);
                        crate::state::emit_dashboard_event(Some(app), &rt.engine, &rt.cf_handle);
                    }
                }
                MENU_AUTOSTART => {
                    let mgr = app.autolaunch();
                    let next = !mgr.is_enabled().unwrap_or(false);
                    let res = if next { mgr.enable() } else { mgr.disable() };
                    if let Err(err) = res {
                        warn!(error = %err, "failed to toggle autostart");
                    } else if let Ok(Some(db)) = state.open_or_get_db()
                        && let Ok(Some(mut cfg)) = db.load_local_config()
                    {
                        cfg.autostart = next;
                        let _ = db.save_local_config(&cfg);
                    }
                    refresh_tray_menu(app, &state);
                }
                MENU_CHECK_UPDATES => {
                    let app_clone = app.clone();
                    let state_clone = Arc::clone(&state);
                    tauri::async_runtime::spawn(async move {
                        let info = updater::check_for_updates(&app_clone, &state_clone).await;
                        if info.update_available {
                            show_or_create_main_window(&app_clone);
                        } else {
                            use tauri_plugin_notification::NotificationExt;
                            let body = if !info.configured {
                                "Update feed is not configured in this build.".to_string()
                            } else if let Some(err) = info.error {
                                format!("Update check failed: {err}")
                            } else {
                                format!("TeleMount v{} is up to date.", info.current_version)
                            };
                            let _ = app_clone
                                .notification()
                                .builder()
                                .title("TeleMount")
                                .body(body)
                                .show();
                        }
                    });
                }
                MENU_QUIT => {
                    // Ignore duplicate Quit clicks so a second click cannot exit mid-flush/checkpoint.
                    if state.quitting.swap(true, Ordering::AcqRel) {
                        return;
                    }
                    let app_clone = app.clone();
                    let state_clone = Arc::clone(&state);
                    tauri::async_runtime::spawn(async move {
                        state_clone.shutdown_gracefully().await;
                        app_clone.exit(0);
                    });
                }
                _ => {}
            }
        })
        .build(app)?;
    Ok(())
}

/// Opens a folder path in Windows Explorer without invoking a shell.
pub fn open_path_in_explorer(path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        std::process::Command::new("explorer.exe").arg(path).spawn()?;
        Ok(())
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}
