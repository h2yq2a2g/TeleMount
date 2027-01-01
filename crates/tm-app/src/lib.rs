//! Tauri v2 desktop application shell for TeleMount.

pub mod adapters;
pub mod bootstrap;
pub mod commands;
pub mod dto;
pub mod state;
pub mod tray;
pub mod updater;
pub mod window;

#[cfg(test)]
mod tests;

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::ThreadId;

use tauri::RunEvent;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;

use crate::commands::{
    accounts, dashboard, localsync, onboarding, settings, telegram, versions_trash,
};
use crate::state::AppState;
use crate::tray::setup_tray;
use crate::window::{show_or_create_main_window, spawn_event_broadcaster};

static MAIN_THREAD_ID: OnceLock<ThreadId> = OnceLock::new();
static STARTUP_DONE: AtomicBool = AtomicBool::new(false);
static STARTUP_LOG_LOCK: Mutex<()> = Mutex::new(());

const STARTUP_LOG_MAX_BYTES: u64 = 256 * 1024;
const RUNTIME_LOG_MAX_BYTES: u64 = 1024 * 1024;

/// Path to the lightweight startup diagnostic log (`%LocalAppData%\TeleMount\startup.log`).
pub fn startup_log_path() -> PathBuf {
    crate::bootstrap::default_bootstrap_path()
        .parent()
        .map(|p| p.join("startup.log"))
        .unwrap_or_else(|| PathBuf::from("startup.log"))
}

/// Path to the size-capped production tracing log (`%LocalAppData%\TeleMount\telemount.log`).
pub fn runtime_log_path() -> PathBuf {
    crate::bootstrap::default_bootstrap_path()
        .parent()
        .map(|p| p.join("telemount.log"))
        .unwrap_or_else(|| PathBuf::from("telemount.log"))
}

fn rotate_log_if_needed(path: &Path, max_bytes: u64) {
    let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    if size < max_bytes {
        return;
    }
    let old_path = path.with_extension("log.old");
    let _ = std::fs::remove_file(&old_path);
    if std::fs::rename(path, &old_path).is_err() {
        let _ = OpenOptions::new().write(true).truncate(true).open(path);
    }
}

/// Appends a single timestamped line to `startup.log` (size-capped at 256 KiB, never panics).
pub fn append_startup_log(level: &str, message: &str) {
    let _guard = STARTUP_LOG_LOCK.lock();
    let path = startup_log_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    rotate_log_if_needed(&path, STARTUP_LOG_MAX_BYTES);
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(&path) {
        let ts = crate::bootstrap::unix_now_ms();
        let _ = writeln!(file, "[{ts}] [{level}] {message}");
    }
}

struct RollingLogInner {
    path: PathBuf,
    max_bytes: u64,
    file: Option<File>,
    written: u64,
}

impl RollingLogInner {
    fn ensure_open(&mut self) -> Option<&mut File> {
        if self.file.is_none() {
            if let Some(parent) = self.path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            rotate_log_if_needed(&self.path, self.max_bytes);
            if let Ok(f) = OpenOptions::new().create(true).append(true).open(&self.path) {
                self.written = f.metadata().map(|m| m.len()).unwrap_or(0);
                self.file = Some(f);
            }
        }
        self.file.as_mut()
    }

    fn write_bytes(&mut self, buf: &[u8]) {
        if self.written.saturating_add(buf.len() as u64) > self.max_bytes {
            self.file = None;
            rotate_log_if_needed(&self.path, self.max_bytes);
            self.written = 0;
        }
        if let Some(f) = self.ensure_open()
            && f.write_all(buf).is_ok()
        {
            self.written = self.written.saturating_add(buf.len() as u64);
        }
    }

    fn flush(&mut self) {
        if let Some(f) = self.file.as_mut() {
            let _ = f.flush();
        }
    }
}

/// Thread-safe size-capped rolling file writer for `tracing_subscriber`.
#[derive(Clone)]
struct RollingFileMakeWriter {
    inner: Arc<Mutex<RollingLogInner>>,
}

impl RollingFileMakeWriter {
    fn new(path: PathBuf, max_bytes: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RollingLogInner {
                path,
                max_bytes,
                file: None,
                written: 0,
            })),
        }
    }
}

struct RollingFileWriterHandle {
    inner: Arc<Mutex<RollingLogInner>>,
}

impl Write for RollingFileWriterHandle {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Ok(mut guard) = self.inner.lock() {
            guard.write_bytes(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if let Ok(mut guard) = self.inner.lock() {
            guard.flush();
        }
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for RollingFileMakeWriter {
    type Writer = RollingFileWriterHandle;

    fn make_writer(&'a self) -> Self::Writer {
        RollingFileWriterHandle {
            inner: Arc::clone(&self.inner),
        }
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let rolling = RollingFileMakeWriter::new(runtime_log_path(), RUNTIME_LOG_MAX_BYTES);
    #[cfg(debug_assertions)]
    {
        use tracing_subscriber::fmt::writer::MakeWriterExt;
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(rolling.and(std::io::stderr))
            .try_init();
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(rolling)
            .try_init();
    }
}

/// Displays a native Windows error dialog so fatal errors are never silent under `windows_subsystem = "windows"`.
#[cfg(windows)]
fn show_fatal_dialog(title: &str, message: &str) {
    #[link(name = "user32")]
    unsafe extern "system" {
        fn MessageBoxW(
            hwnd: *mut core::ffi::c_void,
            lp_text: *const u16,
            lp_caption: *const u16,
            u_type: u32,
        ) -> i32;
    }
    const MB_OK: u32 = 0x0000_0000;
    const MB_ICONERROR: u32 = 0x0000_0010;
    let title_w: Vec<u16> = title.encode_utf16().chain(std::iter::once(0)).collect();
    let msg_w: Vec<u16> = message.encode_utf16().chain(std::iter::once(0)).collect();
    unsafe {
        let _ = MessageBoxW(core::ptr::null_mut(), msg_w.as_ptr(), title_w.as_ptr(), MB_OK | MB_ICONERROR);
    }
}

#[cfg(not(windows))]
fn show_fatal_dialog(title: &str, message: &str) {
    eprintln!("{title}: {message}");
}

fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let msg = info.to_string();
        append_startup_log("PANIC", &msg);
        // Only show a blocking modal for startup or main-thread fatal panics; log background ones.
        let is_main = MAIN_THREAD_ID
            .get()
            .is_some_and(|id| *id == std::thread::current().id());
        if is_main || !STARTUP_DONE.load(Ordering::Acquire) {
            show_fatal_dialog(
                "TeleMount Startup Error",
                &format!("{msg}\n\nLog: {}", startup_log_path().display()),
            );
        }
    }));
}

/// Removes HKCU Explorer sidebar CLSID, SyncRootManager shell entry, CfApi Sync Root registration,
/// and autostart Run / StartupApproved entries during NSIS uninstallation (`--uninstall-cleanup`).
pub fn run_uninstall_cleanup() {
    append_startup_log("INFO", "running uninstall cleanup");
    let boot_path = crate::bootstrap::default_bootstrap_path();
    if let Ok(Some(ptr)) = crate::bootstrap::load_bootstrap(&boot_path) {
        let _ = tm_cfapi::unregister_sync_root(&ptr.sync_root);
    } else {
        // Still remove TeleMount's WinRT HKLM SyncRootManager entry even if bootstrap.json is absent.
        let _ = tm_cfapi::unregister_sync_root(Path::new(""));
    }
    let _ = tm_cfapi::unregister_sync_root_manager(tm_cfapi::TELEMOUNT_SYNC_ROOT_ID);
    let _ = tm_cfapi::unregister_explorer_sidebar();
    #[cfg(windows)]
    {
        use windows::Win32::System::Registry::{HKEY_CURRENT_USER, RegDeleteKeyValueW};
        use windows::core::PCWSTR;
        let val_name: Vec<u16> = "TeleMount"
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        for key_path in [
            "Software\\Microsoft\\Windows\\CurrentVersion\\Run",
            "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\StartupApproved\\Run",
        ] {
            let subkey: Vec<u16> = key_path
                .encode_utf16()
                .chain(std::iter::once(0))
                .collect();
            unsafe {
                let _ = RegDeleteKeyValueW(
                    HKEY_CURRENT_USER,
                    PCWSTR(subkey.as_ptr()),
                    PCWSTR(val_name.as_ptr()),
                );
            }
        }
    }
}

/// Starts the TeleMount Tauri desktop application.
pub fn run() {
    if std::env::args().any(|a| a == "--uninstall-cleanup") {
        run_uninstall_cleanup();
        return;
    }
    let _ = MAIN_THREAD_ID.set(std::thread::current().id());
    install_panic_hook();
    init_tracing();

    let start_minimized = std::env::args().any(|a| a == "--minimized");
    let app_state = Arc::new(AppState::new_default());
    let state_setup = Arc::clone(&app_state);
    let state_run = Arc::clone(&app_state);

    let builder = tauri::Builder::default()
        .manage(app_state)
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            if !args.iter().any(|a| a == "--minimized") {
                // Defer window creation onto the async runtime so we NEVER invoke WebView2 COM
                // initialization synchronously inside Win32 WM_COPYDATA (avoids RPC_E_CANTCALLOUT_ININPUTSYNCCALL).
                let h = app.clone();
                tauri::async_runtime::spawn(async move {
                    show_or_create_main_window(&h);
                });
            }
        }))
        .plugin(
            tauri_plugin_autostart::Builder::new()
                .arg("--minimized")
                .build(),
        )
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_updater::Builder::new().build())
        .setup(move |app| {
            append_startup_log(
                "INFO",
                &format!(
                    "starting TeleMount v{} (minimized={start_minimized})",
                    env!("CARGO_PKG_VERSION")
                ),
            );
            let handle = app.handle().clone();
            state_setup.set_app_handle(handle.clone());
            if let Err(err) = setup_tray(&handle, Arc::clone(&state_setup)) {
                warn!(error = %err, "failed to initialize system tray");
                append_startup_log("WARN", &format!("tray init failed: {err}"));
            }
            spawn_event_broadcaster(handle.clone(), Arc::clone(&state_setup));
            updater::spawn_auto_update_loop(handle.clone(), Arc::clone(&state_setup));

            // Attempt background vault activation from bootstrap.json (never blocks tray startup).
            let state_boot = Arc::clone(&state_setup);
            let handle_boot = handle.clone();
            let boot_handle = tauri::async_runtime::spawn(async move {
                let rt = tokio::runtime::Handle::current();
                match state_boot.try_auto_activate(rt).await {
                    Ok(true) => {
                        info!("TeleMount vault activated");
                        append_startup_log("INFO", "vault auto-activated");
                        tray::refresh_tray_menu(&handle_boot, &state_boot);
                    }
                    Ok(false) => {
                        info!("TeleMount awaiting onboarding");
                        append_startup_log("INFO", "awaiting onboarding");
                    }
                    Err(err) => {
                        warn!(error = %err, "failed to auto-activate vault on startup");
                        append_startup_log("ERROR", &format!("vault auto-activate failed: {err}"));
                    }
                }
            });
            if let Ok(mut g) = state_setup.boot_task.lock() {
                *g = Some(boot_handle);
            }

            STARTUP_DONE.store(true, Ordering::Release);

            // When launched with `--minimized` (e.g. Windows startup), skip creating WebView2!
            if !start_minimized {
                show_or_create_main_window(&handle);
                append_startup_log("INFO", "main window creation requested");
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            // Onboarding & storage (11)
            onboarding::get_app_version,
            onboarding::get_onboarding_state,
            onboarding::list_drives,
            onboarding::suggest_storage_paths,
            onboarding::validate_storage_path,
            onboarding::save_storage_config,
            onboarding::generate_vault_passphrase,
            onboarding::save_recovery_key_file,
            onboarding::init_new_vault,
            onboarding::list_channel_snapshots,
            onboarding::restore_vault_from_snapshot,
            // Telegram auth & channels (9)
            telegram::tg_start_qr_login,
            telegram::tg_poll_qr_login,
            telegram::tg_send_phone_code,
            telegram::tg_verify_phone_code,
            telegram::tg_verify_2fa_password,
            telegram::tg_list_channels,
            telegram::tg_create_private_channel,
            telegram::tg_select_channel,
            telegram::tg_cancel_auth,
            // Dashboard & conflicts (8)
            dashboard::get_dashboard_overview,
            dashboard::set_sync_paused,
            dashboard::trigger_sync_now,
            dashboard::open_sync_root,
            dashboard::free_unpinned_cache,
            dashboard::list_conflicts,
            dashboard::resolve_conflict,
            dashboard::clear_recent_activity,
            // Versions & Trash (9)
            versions_trash::search_vault_files,
            versions_trash::resolve_node_by_local_path,
            versions_trash::list_file_versions,
            versions_trash::restore_file_version,
            versions_trash::save_version_copy,
            versions_trash::list_trash,
            versions_trash::restore_trash_item,
            versions_trash::delete_trash_item,
            versions_trash::empty_trash,
            // Local folder sync (8)
            localsync::list_local_sync_pairs,
            localsync::add_local_sync_pair,
            localsync::update_local_sync_pair,
            localsync::remove_local_sync_pair,
            localsync::trigger_local_sync_pair,
            localsync::get_default_ignore_patterns,
            localsync::save_global_ignore_patterns,
            localsync::reset_default_ignore_patterns,
            // Accounts, snapshots & maintenance (10)
            accounts::list_accounts,
            accounts::get_mirror_status,
            accounts::sync_all_mirrors,
            accounts::promote_backup_account,
            accounts::remove_account,
            accounts::create_backup_snapshot,
            accounts::compact_packs,
            accounts::scan_orphans,
            accounts::clean_orphans,
            accounts::verify_vault,
            // Settings, language, proxy, updater & external links (8)
            settings::get_settings,
            settings::save_settings,
            settings::set_language,
            settings::validate_proxy,
            settings::get_latest_update,
            settings::check_for_updates,
            settings::install_update,
            settings::open_external_url,
        ]);

    let app = match builder.build(tauri::generate_context!()) {
        Ok(app) => app,
        Err(err) => {
            let msg = format!("error while building TeleMount: {err}");
            append_startup_log("ERROR", &msg);
            show_fatal_dialog(
                "TeleMount Startup Error",
                &format!("{msg}\n\nLog: {}", startup_log_path().display()),
            );
            std::process::exit(1);
        }
    };

    app.run(move |_handle, event| {
        if let RunEvent::ExitRequested { api, code, .. } = event
            && code.is_none()
            && !state_run.is_quitting()
        {
            // Closing/destroying the WebView2 window must keep the tray daemon alive.
            api.prevent_exit();
        }
    });
}
