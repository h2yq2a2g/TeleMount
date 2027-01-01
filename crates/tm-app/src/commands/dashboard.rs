//! Dashboard, sync controls, cache freeing, and conflict resolution Tauri commands.

use std::sync::Arc;

use tauri::{AppHandle, State};
use tm_core::{
    ActivityKind, ConflictId, ConflictResolution, DashboardOverview, SyncConflict, SyncOp, TmError,
};

use crate::adapters::upsert_cf_placeholder_for_node;
use crate::bootstrap::unix_now_ms;
use crate::dto::{FreeCacheResult, IpcResult, parse_ipc_id, to_ipc_err};
use crate::state::AppState;
use crate::tray::{open_path_in_explorer, refresh_tray_menu};

#[tauri::command]
pub async fn get_dashboard_overview(
    state: State<'_, Arc<AppState>>,
) -> IpcResult<DashboardOverview> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || {
        rt.engine.dashboard_overview(rt.is_sync_root_mounted())
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("dashboard_overview join: {e}"))))?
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
    crate::state::emit_dashboard_event(Some(&app), &rt.engine, &rt.cf_handle);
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
        .read()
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
pub async fn list_conflicts(state: State<'_, Arc<AppState>>) -> IpcResult<Vec<SyncConflict>> {
    let state_arc = Arc::clone(&state);
    tokio::task::spawn_blocking(move || -> tm_core::Result<Vec<SyncConflict>> {
        let db = state_arc
            .open_or_get_db()?
            .ok_or_else(|| TmError::Configuration("database not initialized".into()))?;
        db.list_sync_conflicts(false)
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("list_conflicts join: {e}"))))?
    .map_err(to_ipc_err)
}

pub(crate) fn resolve_conflict_on_engine(
    db: &tm_db::Database,
    engine: &tm_engine::StorageEngine,
    cf_slot: Option<&crate::adapters::CfSlot>,
    local_sync: Option<&tm_localsync::LocalSyncManager>,
    cid: ConflictId,
    resolution: ConflictResolution,
) -> tm_core::Result<()> {
    let conflict = db
        .list_sync_conflicts(false)?
        .into_iter()
        .find(|c| c.conflict_id == cid)
        .ok_or_else(|| TmError::NotFound(format!("conflict {cid}")))?;

    let mut notify_paths = Vec::new();
    if let Ok(full) = db.get_node_path(conflict.node_id) {
        let rel = full.trim_start_matches('/').to_string();
        if !rel.is_empty() {
            notify_paths.push(rel);
        }
    }
    if let Some(copy_id) = conflict.conflict_copy_node_id
        && let Ok(full) = db.get_node_path(copy_id)
    {
        let rel = full.trim_start_matches('/').to_string();
        if !rel.is_empty() {
            notify_paths.push(rel);
        }
    }

    // LocalSync `ModifyVsModify` conflicts store the losing side as a sibling node
    // (`conflict_copy_node_id`) whose version belongs to a different node than `conflict.node_id`.
    // Support promoting that sibling version for BOTH `KeptLocal` (when remote won original name)
    // AND `KeptRemote` (when local won original name).
    let chosen_version_id = match resolution {
        ConflictResolution::KeptLocal => Some(conflict.local_version_id),
        ConflictResolution::KeptRemote => Some(conflict.remote_version_id),
        ConflictResolution::KeptBoth | ConflictResolution::Unresolved => None,
    };
    let is_cross_node_copy = chosen_version_id.is_some_and(|vid| {
        db.get_version(vid)
            .ok()
            .flatten()
            .is_some_and(|v| v.node_id != conflict.node_id)
    });

    if let (true, Some(chosen_vid)) = (is_cross_node_copy, chosen_version_id) {
        let target_node = db
            .get_node(conflict.node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {}", conflict.node_id)))?;
        let copy_ver = db
            .get_version(chosen_vid)?
            .ok_or_else(|| TmError::NotFound(format!("version {chosen_vid}")))?;
        let extents = db.get_version_extents(copy_ver.version_id)?;
        let mut blobs = Vec::new();
        for ext in &extents {
            if let Some(b) = db.get_blob(ext.blob_id)?
                && !blobs.iter().any(|x: &tm_core::Blob| x.blob_id == b.blob_id)
            {
                blobs.push(b);
            }
        }
        let now_ms = unix_now_ms();
        let lamport = db.next_lamport_clock()?;
        let parent_id = target_node.parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
        let device_id = db
            .load_local_config()?
            .map(|c| c.device_id)
            .unwrap_or(copy_ver.device_id);
        let base_version_id = target_node.current_version_id;
        let (updated, new_version) = db.upsert_file_version(
            Some(target_node.node_id),
            parent_id,
            &target_node.name,
            copy_ver.content_hash,
            copy_ver.plain_size,
            now_ms,
            device_id,
            now_ms,
            lamport,
            &blobs,
            &extents,
        )?;
        let new_extents = db.get_version_extents(new_version.version_id)?;
        db.enqueue_sync_op(
            &SyncOp::UpsertFile {
                node: updated.clone(),
                version: new_version,
                extents: new_extents,
                blobs,
                base_version_id,
            },
            now_ms,
        )?;
        upsert_cf_placeholder_for_node(cf_slot, db, updated.node_id, true);
        if let Some(copy_id) = conflict.conflict_copy_node_id
            && db
                .get_node(copy_id)?
                .is_some_and(|n| n.deleted_at.is_none())
        {
            let _ = engine.delete_node(copy_id)?;
        }
        db.resolve_sync_conflict(cid, resolution)?;
        engine.activity().record(
            ActivityKind::Conflict,
            format!("Resolved conflict on {}", conflict.file_name),
            Some(format!("{resolution:?}")),
            Some(conflict.node_id),
        );
    } else {
        // For DeleteVsModify / TypeMismatch conflicts lacking a file version row, mark
        // resolved gracefully if `resolve_conflict` reports missing version.
        match engine.resolve_conflict(cid, resolution) {
            Ok(_) => {}
            Err(TmError::NotFound(_))
                if conflict.local_version_id == conflict.remote_version_id =>
            {
                db.resolve_sync_conflict(cid, resolution)?;
            }
            Err(err) => return Err(err),
        }
    }

    if !notify_paths.is_empty()
        && let Some(ls) = local_sync
    {
        ls.notify_remote_paths_changed(&notify_paths);
    }
    Ok(())
}

#[tauri::command]
pub async fn resolve_conflict(
    state: State<'_, Arc<AppState>>,
    conflict_id: String,
    resolution: ConflictResolution,
) -> IpcResult<()> {
    let cid: ConflictId = parse_ipc_id(&conflict_id, "conflict_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;

    tokio::task::spawn_blocking(move || {
        resolve_conflict_on_engine(
            &rt.db,
            &rt.engine,
            Some(&rt.cf_handle),
            Some(&rt.local_sync),
            cid,
            resolution,
        )
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("resolve_conflict join: {e}"))))?
    .map_err(to_ipc_err)
}

#[tauri::command]
pub fn clear_recent_activity(state: State<'_, Arc<AppState>>) -> IpcResult<()> {
    if let Some(rt) = state.active_runtime() {
        rt.engine.activity().clear();
    }
    Ok(())
}
