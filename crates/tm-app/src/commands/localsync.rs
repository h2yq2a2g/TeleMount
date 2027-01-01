//! Event-driven Local Folder Sync Tauri commands.

use std::path::PathBuf;
use std::sync::Arc;

use tauri::State;
use tm_core::{
    DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS, SyncFolderMode, SyncFolderPair, SyncPairId, TmError,
};
use tracing::warn;

use crate::dto::{IpcResult, parse_ipc_id, to_ipc_err};
use crate::state::{
    AppState, KV_GLOBAL_IGNORE_JSON, ensure_computers_sync_root_with_cf,
    persist_local_sync_snapshot,
};

#[tauri::command]
pub fn list_local_sync_pairs(state: State<'_, Arc<AppState>>) -> IpcResult<Vec<SyncFolderPair>> {
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    let mut pairs = db.list_local_sync_pairs().map_err(to_ipc_err)?;
    if let Some(rt) = state.active_runtime() {
        let snap = rt.local_sync.status_snapshot();
        for pair in &mut pairs {
            if let Some(live) = snap.pairs.iter().find(|p| p.pair_id == pair.pair_id) {
                pair.enabled = live.enabled;
                pair.last_scan_at = live.last_scan_at;
                pair.last_error = live.last_error.clone();
            }
        }
    }
    Ok(pairs)
}

#[tauri::command]
pub fn add_local_sync_pair(
    state: State<'_, Arc<AppState>>,
    label: String,
    local_path: String,
    remote_display_path: String,
    mode: SyncFolderMode,
    ignore_patterns: Vec<String>,
) -> IpcResult<SyncFolderPair> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    // Validate path & ignore globs before persisting or mutating watcher.
    let _ = tm_core::IgnoreMatcher::new(&ignore_patterns).map_err(to_ipc_err)?;
    let local = PathBuf::from(local_path.trim());
    rt.local_sync
        .validate_pair_path(&local)
        .map_err(to_ipc_err)?;

    let (remote_root_node_id, display) = if remote_display_path.trim().is_empty() {
        ensure_computers_sync_root_with_cf(&rt.db, &label, Some(&rt.cf_handle))
            .map_err(to_ipc_err)?
    } else {
        let norm = remote_display_path.trim().to_string();
        let now_ms = crate::bootstrap::unix_now_ms();
        let node = crate::adapters::ensure_dir_path_with_ops_and_cf(
            &rt.db,
            &norm,
            now_ms,
            Some(&rt.cf_handle),
            false,
        )
        .map_err(to_ipc_err)?;
        (node.node_id, norm)
    };

    let pair = SyncFolderPair {
        pair_id: SyncPairId::new(),
        label: label.trim().to_string(),
        local_path: local,
        remote_root_node_id,
        remote_display_path: display,
        mode,
        ignore_patterns,
        enabled: true,
        last_scan_at: None,
        last_error: None,
    };

    rt.db.upsert_local_sync_pair(&pair).map_err(to_ipc_err)?;
    if let Err(err) = rt.local_sync.add_pair(pair.clone()) {
        let _ = rt.db.delete_local_sync_pair(pair.pair_id);
        return Err(to_ipc_err(err));
    }

    // Trigger an immediate background initial reconciliation for the newly added pair.
    if !rt.engine.is_paused() {
        let rt_bg = Arc::clone(&rt);
        let pair_id = pair.pair_id;
        tauri::async_runtime::spawn(async move {
            if let Err(err) = rt_bg.local_sync.reconcile_pair(pair_id).await
                && !matches!(err, TmError::Paused)
            {
                warn!(%pair_id, error = %err, "initial local sync reconcile failed");
            }
            persist_local_sync_snapshot(&rt_bg.db, &rt_bg.local_sync.status_snapshot());
        });
    }
    Ok(pair)
}

#[tauri::command]
pub fn update_local_sync_pair(
    state: State<'_, Arc<AppState>>,
    pair: SyncFolderPair,
) -> IpcResult<SyncFolderPair> {
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    // Validate globs and path before removing the live watcher.
    let _ = tm_core::IgnoreMatcher::new(&pair.ignore_patterns).map_err(to_ipc_err)?;
    rt.local_sync
        .validate_pair_path(&pair.local_path)
        .map_err(to_ipc_err)?;
    let prev = rt
        .db
        .list_local_sync_pairs()
        .map_err(to_ipc_err)?
        .into_iter()
        .find(|p| p.pair_id == pair.pair_id);
    let was_disabled = prev.as_ref().is_some_and(|p| !p.enabled);

    let _ = rt.local_sync.remove_pair(pair.pair_id);
    if let Err(err) = rt.local_sync.add_pair(pair.clone()) {
        if let Some(old_pair) = prev {
            let _ = rt.local_sync.register_persisted_pair(old_pair);
        }
        return Err(to_ipc_err(err));
    }
    rt.db.upsert_local_sync_pair(&pair).map_err(to_ipc_err)?;

    // When re-enabling a previously disabled pair (`false -> true`), immediately reconcile in background.
    if was_disabled && pair.enabled && !rt.engine.is_paused() {
        let rt_bg = Arc::clone(&rt);
        let pair_id = pair.pair_id;
        tauri::async_runtime::spawn(async move {
            if let Err(err) = rt_bg.local_sync.reconcile_pair(pair_id).await
                && !matches!(err, TmError::Paused)
            {
                warn!(%pair_id, error = %err, "re-enabled local sync reconcile failed");
            }
            persist_local_sync_snapshot(&rt_bg.db, &rt_bg.local_sync.status_snapshot());
        });
    }
    Ok(pair)
}

#[tauri::command]
pub fn remove_local_sync_pair(
    state: State<'_, Arc<AppState>>,
    pair_id: String,
) -> IpcResult<()> {
    let pid: SyncPairId = parse_ipc_id(&pair_id, "pair_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let _ = rt.local_sync.remove_pair(pid);
    rt.db.delete_local_sync_pair(pid).map_err(to_ipc_err)
}

#[tauri::command]
pub async fn trigger_local_sync_pair(
    state: State<'_, Arc<AppState>>,
    pair_id: String,
) -> IpcResult<()> {
    let pid: SyncPairId = parse_ipc_id(&pair_id, "pair_id")?;
    let rt = state
        .active_runtime()
        .ok_or_else(|| to_ipc_err(TmError::AuthRequired("vault is not initialized yet".into())))?;
    let res = rt.local_sync.reconcile_pair(pid).await;
    persist_local_sync_snapshot(&rt.db, &rt.local_sync.status_snapshot());
    let _ = res.map_err(to_ipc_err)?;
    Ok(())
}

#[tauri::command]
pub fn get_default_ignore_patterns(state: State<'_, Arc<AppState>>) -> IpcResult<Vec<String>> {
    if let Ok(Some(db)) = state.open_or_get_db()
        && let Ok(Some(raw)) = db.get_local_kv(KV_GLOBAL_IGNORE_JSON)
        && let Ok(list) = serde_json::from_str::<Vec<String>>(&raw)
    {
        return Ok(list);
    }
    Ok(DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS
        .iter()
        .map(|s| (*s).to_string())
        .collect())
}

#[tauri::command]
pub fn save_global_ignore_patterns(
    state: State<'_, Arc<AppState>>,
    patterns: Vec<String>,
) -> IpcResult<Vec<String>> {
    // Validate glob syntax before saving or updating live watchers.
    let _ = tm_core::IgnoreMatcher::new(&patterns).map_err(to_ipc_err)?;
    let db = state
        .open_or_get_db()
        .map_err(to_ipc_err)?
        .ok_or_else(|| to_ipc_err(TmError::Configuration("database not initialized".into())))?;
    if let Some(rt) = state.active_runtime() {
        rt.local_sync
            .set_global_ignore_patterns(&patterns)
            .map_err(to_ipc_err)?;
    }
    let json = serde_json::to_string(&patterns)
        .map_err(|e| to_ipc_err(TmError::Serialization(e.to_string())))?;
    db.set_local_kv(KV_GLOBAL_IGNORE_JSON, &json)
        .map_err(to_ipc_err)?;
    Ok(patterns)
}

#[tauri::command]
pub fn reset_default_ignore_patterns(state: State<'_, Arc<AppState>>) -> IpcResult<Vec<String>> {
    let defaults: Vec<String> = DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    if let Some(rt) = state.active_runtime() {
        rt.local_sync
            .set_global_ignore_patterns(&defaults)
            .map_err(to_ipc_err)?;
    }
    if let Some(db) = state.open_or_get_db().map_err(to_ipc_err)? {
        let json = serde_json::to_string(&defaults)
            .map_err(|e| to_ipc_err(TmError::Serialization(e.to_string())))?;
        db.set_local_kv(KV_GLOBAL_IGNORE_JSON, &json)
            .map_err(to_ipc_err)?;
    }
    Ok(defaults)
}
