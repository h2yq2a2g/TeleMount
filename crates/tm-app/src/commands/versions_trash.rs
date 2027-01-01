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
pub async fn search_vault_files(
    state: State<'_, Arc<AppState>>,
    query: String,
    limit: Option<usize>,
) -> IpcResult<Vec<VaultFileEntry>> {
    let state_arc = Arc::clone(&state);
    tokio::task::spawn_blocking(move || -> tm_core::Result<Vec<VaultFileEntry>> {
        let db = state_arc
            .open_or_get_db()?
            .ok_or_else(|| TmError::Configuration("database not initialized".into()))?;
        // Filter `is_dir = 0` in SQL before enforcing LIMIT so vaults with >= 60 folders never hide files.
        let nodes = db.search_file_nodes(query.trim(), false, limit.unwrap_or(60))?;
        Ok(nodes
            .into_iter()
            .map(|n| build_file_entry(&db, n))
            .collect())
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("search_vault_files join: {e}"))))?
    .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn resolve_node_by_local_path(
    state: State<'_, Arc<AppState>>,
    path: String,
) -> IpcResult<Option<VaultFileEntry>> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || -> tm_core::Result<Option<VaultFileEntry>> {
        let abs = PathBuf::from(path.trim());
        let Some(rel) = tm_cfapi::normalize_sync_root_rel_path(&rt.sync_root, &abs) else {
            return Ok(None);
        };
        let node = rt.db.resolve_path(&format!("/{rel}"))?;
        Ok(node
            .filter(|n| !n.is_dir)
            .map(|n| build_file_entry(&rt.db, n)))
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("resolve_node_by_local_path join: {e}"))))?
    .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn list_file_versions(
    state: State<'_, Arc<AppState>>,
    node_id: String,
) -> IpcResult<Vec<VersionEntry>> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || rt.engine.list_versions(nid))
        .await
        .map_err(|e| to_ipc_err(TmError::Internal(format!("list_file_versions join: {e}"))))?
        .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn restore_file_version(
    state: State<'_, Arc<AppState>>,
    node_id: String,
    version_id: String,
) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let vid: VersionId = parse_ipc_id(&version_id, "version_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || {
        let _ = rt.engine.restore_version(nid, vid)?;
        Ok(())
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("restore_file_version join: {e}"))))?
    .map_err(to_ipc_err)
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
pub async fn list_trash(
    state: State<'_, Arc<AppState>>,
    query: Option<String>,
) -> IpcResult<Vec<TrashEntry>> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || -> tm_core::Result<Vec<TrashEntry>> {
        let q = query.unwrap_or_default().trim().to_lowercase();
        let entries = rt.engine.list_trash()?;
        if q.is_empty() {
            return Ok(entries);
        }
        Ok(entries
            .into_iter()
            .filter(|e| {
                e.name.to_lowercase().contains(&q)
                    || e.orig_parent_path.to_lowercase().contains(&q)
            })
            .collect())
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("list_trash join: {e}"))))?
    .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn restore_trash_item(
    state: State<'_, Arc<AppState>>,
    node_id: String,
) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || {
        let _ = rt.engine.restore_from_trash(nid)?;
        Ok(())
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("restore_trash_item join: {e}"))))?
    .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn delete_trash_item(
    state: State<'_, Arc<AppState>>,
    node_id: String,
) -> IpcResult<()> {
    let nid: NodeId = parse_ipc_id(&node_id, "node_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || {
        let _ = rt.engine.hard_delete(nid)?;
        Ok(())
    })
    .await
    .map_err(|e| to_ipc_err(TmError::Internal(format!("delete_trash_item join: {e}"))))?
    .map_err(to_ipc_err)
}

#[tauri::command]
pub async fn empty_trash(state: State<'_, Arc<AppState>>) -> IpcResult<u64> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    tokio::task::spawn_blocking(move || Ok(rt.engine.empty_trash()?.removed_items))
        .await
        .map_err(|e| to_ipc_err(TmError::Internal(format!("empty_trash join: {e}"))))?
        .map_err(to_ipc_err)
}
