//! Dashboard, sync controls, cache freeing, and conflict resolution Tauri commands.

use std::sync::Arc;

use tauri::{AppHandle, State};
use tm_core::{ConflictId, ConflictResolution, DashboardOverview, SyncConflict, TmError};

use crate::dto::{FreeCacheResult, IpcResult, parse_ipc_id, to_ipc_err};
use crate::state::AppState;
use crate::tray::{open_path_in_explorer, refresh_tray_menu};

#[tauri::command]
pub fn get_dashboard_overview(state: State<'_, Arc<AppState>>) -> IpcResult<DashboardOverview> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine
        .dashboard_overview(rt.is_sync_root_mounted())
        .map_err(to_ipc_err)
}

#[tauri::command]
pub fn set_sync_paused(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    paused: bool,
) -> IpcResult<bool> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    if paused {
        rt.engine.pause_sync().map_err(to_ipc_err)?;
        rt.local_sync.pause();
    } else {
        rt.engine.resume_sync().map_err(to_ipc_err)?;
        rt.local_sync.resume();
        let rt_retry = Arc::clone(&rt);
        tauri::async_runtime::spawn(async move {
            rt_retry.retry_dirty_nodes().await;
        });
    }
    refresh_tray_menu(&app, &state);
    Ok(paused)
}

#[tauri::command]
pub async fn trigger_sync_now(state: State<'_, Arc<AppState>>) -> IpcResult<()> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.retry_dirty_nodes().await;
    let _ = rt.engine.sync_now().await.map_err(to_ipc_err)?;
    let _ = rt.local_sync.reconcile_now().await;
    Ok(())
}

#[tauri::command]
pub fn open_sync_root(state: State<'_, Arc<AppState>>) -> IpcResult<()> {
    let root = if let Some(rt) = state.active_runtime() {
        rt.sync_root.clone()
    } else if let Some(db) = state.open_or_get_db().map_err(to_ipc_err)?
        && let Some(cfg) = db.load_local_config().map_err(to_ipc_err)?
    {
        cfg.sync_root
    } else {
        return Err(to_ipc_err(TmError::Configuration(
            "sync root is not configured yet".into(),
        )));
    };
    open_path_in_explorer(&root).map_err(|e| to_ipc_err(TmError::Io(e)))
}

#[tauri::command]
pub async fn free_unpinned_cache(state: State<'_, Arc<AppState>>) -> IpcResult<FreeCacheResult> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let space = rt
        .cf_handle
        .lock()
        .ok()
        .and_then(|g| g.as_ref().map(|h| Arc::clone(h.space_manager())));
    let Some(sm) = space else {
        return Ok(FreeCacheResult {
            files_dehydrated: 0,
            bytes_freed: 0,
            skipped_locked: 0,
        });
    };
    let outcome = sm.free_all_unpinned_space().await.map_err(to_ipc_err)?;
    Ok(FreeCacheResult {
        files_dehydrated: outcome.dehydrated_files as u64,
        bytes_freed: outcome.reclaimed_bytes,
        skipped_locked: outcome.skipped_locked as u64,
    })
}

#[tauri::command]
pub fn list_conflicts(state: State<'_, Arc<AppState>>) -> IpcResult<Vec<SyncConflict>> {
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    db.list_sync_conflicts(false).map_err(to_ipc_err)
}

#[tauri::command]
pub fn resolve_conflict(
    state: State<'_, Arc<AppState>>,
    conflict_id: String,
    resolution: ConflictResolution,
) -> IpcResult<()> {
    let cid: ConflictId = parse_ipc_id(&conflict_id, "conflict_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let _ = rt
        .engine
        .resolve_conflict(cid, resolution)
        .map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub fn clear_recent_activity(state: State<'_, Arc<AppState>>) -> IpcResult<()> {
    if let Some(rt) = state.active_runtime() {
        rt.engine.activity().clear();
    }
    Ok(())
}
