//! Version Browser and single Trash Tauri commands.

use std::path::PathBuf;
use std::sync::Arc;

use tauri::State;
use tm_core::{NodeId, TmError, TrashEntry, VersionEntry, VersionId};

use crate::dto::{IpcResult, VaultFileEntry, parse_ipc_id, to_ipc_err};
use crate::state::AppState;

fn build_file_entry(db: &tm_db::Database, node: tm_core::Node) -> VaultFileEntry {
    let rel_path = db
        .get_node_path(node.node_id)
        .unwrap_or_else(|_| format!("/{}", node.name));
    let plain_size = node
        .current_version_id
        .and_then(|vid| db.get_version(vid).ok().flatten())
        .map(|v| v.plain_size)
        .unwrap_or(0);
    let version_count = db
        .list_versions(node.node_id)
        .map(|v| v.len() as u64)
        .unwrap_or(0);
    VaultFileEntry {
        node_id: node.node_id,
        name: node.name,
        rel_path,
        plain_size,
        updated_at: node.updated_at,
        version_count,
    }
}

#[tauri::command]
pub fn search_vault_files(
    state: State<'_, Arc<AppState>>,
    query: String,
    limit: Option<usize>,
) -> IpcResult<Vec<VaultFileEntry>> {
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    let nodes = db
        .search_nodes(query.trim(), false, limit.unwrap_or(60))
        .map_err(to_ipc_err)?;
    Ok(nodes
        .into_iter()
        .filter(|n| !n.is_dir)
        .map(|n| build_file_entry(&db, n))
        .collect())
}

#[tauri::command]
pub fn resolve_node_by_local_path(
    state: State<'_, Arc<AppState>>,
    path: String,
) -> IpcResult<Option<VaultFileEntry>> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let abs = PathBuf::from(path.trim());
    let Some(rel) = tm_cfapi::normalize_sync_root_rel_path(&rt.sync_root, &abs) else {
        return Ok(None);
    };
    let node = rt
        .db
        .resolve_path(&format!("/{rel}"))
        .map_err(to_ipc_err)?;
    Ok(node
        .filter(|n| !n.is_dir)
        .map(|n| build_file_entry(&rt.db, n)))
}

#[tauri::command]
pub fn list_file_versions(
    state: State<'_, Arc<AppState>>,
    node_id: String,
) -> IpcResult<Vec<VersionEntry>> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    rt.engine.list_versions(nid).map_err(to_ipc_err)
}

#[tauri::command]
pub fn restore_file_version(
    state: State<'_, Arc<AppState>>,
    node_id: String,
    version_id: String,
) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let vid: VersionId = parse_ipc_id(&version_id, "version_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let _ = rt.engine.restore_version(nid, vid).map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub async fn save_version_copy(
    state: State<'_, Arc<AppState>>,
    node_id: String,
    version_id: String,
    destination_path: String,
) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let vid: VersionId = parse_ipc_id(&version_id, "version_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let dest = PathBuf::from(destination_path.trim());
    let _ = rt
        .engine
        .download_node_version_to_path(nid, vid, &dest)
        .await
        .map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub fn list_trash(
    state: State<'_, Arc<AppState>>,
    query: Option<String>,
) -> IpcResult<Vec<TrashEntry>> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let q = query.unwrap_or_default().trim().to_ascii_lowercase();
    let entries = rt.engine.list_trash().map_err(to_ipc_err)?;
    if q.is_empty() {
        return Ok(entries);
    }
    Ok(entries
        .into_iter()
        .filter(|e| {
            e.name.to_ascii_lowercase().contains(&q)
                || e.orig_parent_path.to_ascii_lowercase().contains(&q)
        })
        .collect())
}

#[tauri::command]
pub fn restore_trash_item(state: State<'_, Arc<AppState>>, node_id: String) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let _ = rt.engine.restore_from_trash(nid).map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub fn delete_trash_item(state: State<'_, Arc<AppState>>, node_id: String) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let _ = rt.engine.hard_delete(nid).map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub fn empty_trash(state: State<'_, Arc<AppState>>) -> IpcResult<u64> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let res = rt.engine.empty_trash().map_err(to_ipc_err)?;
    Ok(res.removed_items)
}
