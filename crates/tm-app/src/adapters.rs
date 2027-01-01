//! Adapter implementations bridging `tm-cfapi` and `tm-localsync` port traits onto `tm-engine` + `tm-db`.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tm_cfapi::{BoxFuture, CfBackendPort, DehydrationCandidate, RemoteNodeEntry, SyncRootHandle};
use tm_core::{
    IgnoreMatcher, Node, NodeId, Result, SyncOp, SyncState, TG_GET_FILE_CHUNK_SIZE, TmError,
};
use tm_db::{Database, LocalSyncEntry, ROOT_NODE_ID};
use tm_engine::StorageEngine;
use tm_localsync::{LocalSyncBackend, RemoteEntryMeta, SyncEntryState};
use tracing::{debug, warn};

use crate::bootstrap::unix_now_ms;

/// Ensures every directory segment of `abs_dir_path` exists in `db`, enqueuing `SyncOp::CreateDir`
/// for every newly created directory node so remote devices never hit missing-parent FK failures.
pub fn ensure_dir_path_with_ops(db: &Database, abs_dir_path: &str, now_ms: i64) -> Result<Node> {
    let norm = normalize_rel(abs_dir_path);
    if norm.is_empty() {
        return db
            .get_node(ROOT_NODE_ID)?
            .ok_or_else(|| TmError::Database("root node missing".into()));
    }
    let mut current = ROOT_NODE_ID;
    let mut last_node = None;
    for part in norm.split('/') {
        let existing = db
            .list_children(current)?
            .into_iter()
            .find(|n| n.name.to_lowercase() == part.to_lowercase());
        if let Some(found) = existing {
            if !found.is_dir {
                return Err(TmError::AlreadyExists(format!(
                    "file exists where directory '{part}' is expected"
                )));
            }
            current = found.node_id;
            last_node = Some(found);
        } else {
            let lamport = db.next_lamport_clock()?;
            let created = db.mkdir(current, part, now_ms, lamport)?;
            db.enqueue_sync_op(&SyncOp::CreateDir { node: created.clone() }, now_ms)?;
            current = created.node_id;
            last_node = Some(created);
        }
    }
    last_node.ok_or_else(|| TmError::Database("failed to ensure directory path".into()))
}

/// Implements `tm_cfapi::CfBackendPort` directly over `StorageEngine` + `Database`.
///
/// Guards `on_local_dirty` against duplicate events from `NOTIFY_FILE_CLOSE_COMPLETION`
/// and `SyncRootWatcher` when `(size, mtime)` has not changed, inserting into `dirty_dedup`
/// only after an upload succeeds.
pub struct EngineCfPort {
    engine: Arc<StorageEngine>,
    sync_root: PathBuf,
    cf_slot: Option<Arc<Mutex<Option<SyncRootHandle>>>>,
    trash_matcher: IgnoreMatcher,
    dirty_dedup: Arc<Mutex<HashMap<String, (u64, i64)>>>,
}

impl EngineCfPort {
    pub fn new(engine: Arc<StorageEngine>, sync_root: PathBuf) -> Self {
        Self {
            engine,
            sync_root,
            cf_slot: None,
            trash_matcher: IgnoreMatcher::default_trash(),
            dirty_dedup: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Attaches the live `SyncRootHandle` slot so `on_local_dirty` and `on_local_mkdir` can call
    /// `mark_in_sync` immediately after commits.
    pub fn with_cf_slot(mut self, cf_slot: Arc<Mutex<Option<SyncRootHandle>>>) -> Self {
        self.cf_slot = Some(cf_slot);
        self
    }

    fn db(&self) -> &Arc<Database> {
        self.engine.db()
    }

    fn node_to_remote_entry(&self, node: &Node) -> RemoteNodeEntry {
        let size = if node.is_dir {
            0
        } else {
            node.current_version_id
                .and_then(|vid| self.db().get_version(vid).ok().flatten())
                .map(|v| v.plain_size)
                .unwrap_or(0)
        };
        RemoteNodeEntry {
            node_id: node.node_id,
            parent_id: node.parent_id,
            name: node.name.clone(),
            is_dir: node.is_dir,
            size,
            mtime_ms: node.updated_at,
            created_ms: node.created_at,
        }
    }

    fn split_parent_and_name<'a>(&self, rel_path: &'a str) -> Result<(String, &'a str)> {
        let norm = normalize_rel(rel_path);
        if norm.is_empty() {
            return Err(TmError::InvalidPath("empty relative path".into()));
        }
        let clean = norm.as_str();
        let _ = clean;
        match rel_path.trim_matches(['/', '\\']).rsplit_once(['/', '\\']) {
            Some((parent, name)) => Ok((normalize_rel(parent), name)),
            None => Ok((String::new(), rel_path.trim_matches(['/', '\\']))),
        }
    }
}

impl CfBackendPort for EngineCfPort {
    fn fetch_range(&self, node_id: NodeId, offset: u64, len: u64) -> BoxFuture<Result<Vec<u8>>> {
        let engine = Arc::clone(&self.engine);
        Box::pin(async move { engine.read_file_range(node_id, offset, len).await })
    }

    fn list_children(&self, parent_id: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
        let db = Arc::clone(self.db());
        let engine = Arc::clone(&self.engine);
        Box::pin(async move {
            let pid = parent_id.unwrap_or(ROOT_NODE_ID);
            let nodes = db.list_children(pid)?;
            let mut out = Vec::with_capacity(nodes.len());
            for n in nodes {
                let size = if n.is_dir {
                    0
                } else {
                    n.current_version_id
                        .and_then(|vid| engine.db().get_version(vid).ok().flatten())
                        .map(|v| v.plain_size)
                        .unwrap_or(0)
                };
                out.push(RemoteNodeEntry {
                    node_id: n.node_id,
                    parent_id: n.parent_id,
                    name: n.name,
                    is_dir: n.is_dir,
                    size,
                    mtime_ms: n.updated_at,
                    created_ms: n.created_at,
                });
            }
            Ok(out)
        })
    }

    fn stat_by_path(&self, rel_path: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
        let norm = normalize_rel(rel_path);
        let engine = Arc::clone(&self.engine);
        let db = Arc::clone(self.db());
        Box::pin(async move {
            let lookup = if norm.is_empty() {
                "/".to_string()
            } else {
                format!("/{norm}")
            };
            let Some(node) = db.resolve_path(&lookup)? else {
                return Ok(None);
            };
            let size = if node.is_dir {
                0
            } else {
                node.current_version_id
                    .and_then(|vid| engine.db().get_version(vid).ok().flatten())
                    .map(|v| v.plain_size)
                    .unwrap_or(0)
            };
            Ok(Some(RemoteNodeEntry {
                node_id: node.node_id,
                parent_id: node.parent_id,
                name: node.name,
                is_dir: node.is_dir,
                size,
                mtime_ms: node.updated_at,
                created_ms: node.created_at,
            }))
        })
    }

    fn on_local_dirty(&self, rel_path: &str, size: u64, mtime: i64) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        if norm.is_empty() || self.trash_matcher.is_ignored_str(&norm) {
            return Box::pin(async { Ok(()) });
        }

        // Idempotent dedup: ignore identical (size, mtime) double-fires from CloseCompletion + Watcher.
        let key = norm.to_lowercase();
        if let Ok(guard) = self.dirty_dedup.lock()
            && guard.get(&key).copied() == Some((size, mtime))
        {
            debug!(path = %norm, "skipping duplicate on_local_dirty event");
            return Box::pin(async { Ok(()) });
        }

        let engine = Arc::clone(&self.engine);
        let cf_slot = self.cf_slot.clone();
        let dedup = Arc::clone(&self.dirty_dedup);
        let abs_path = self.sync_root.join(norm.replace('/', "\\"));
        let parent_rel = norm
            .rsplit_once('/')
            .map(|(p, _)| p.to_string())
            .unwrap_or_default();
        let name = norm
            .rsplit_once('/')
            .map(|(_, n)| n.to_string())
            .unwrap_or_else(|| norm.clone());

        Box::pin(async move {
            if !abs_path.is_file() {
                return Ok(());
            }
            let db = engine.db();
            let now_ms = unix_now_ms();
            let parent_id = if parent_rel.is_empty() {
                ROOT_NODE_ID
            } else {
                ensure_dir_path_with_ops(db, &parent_rel, now_ms)?.node_id
            };

            let target_node_id = db
                .resolve_path(&format!("/{norm}"))?
                .filter(|n| !n.is_dir)
                .map(|n| n.node_id);
            if let Some(nid) = target_node_id {
                let _ = db.set_node_sync_state(nid, SyncState::Dirty, None);
            }
            if engine.is_paused() {
                return Ok(());
            }
            let outcome = engine
                .upload_from_path(parent_id, &name, &abs_path, target_node_id, Some(mtime))
                .await?;
            // Record dedup ONLY after upload succeeds so retries work after transient errors/pause.
            if let Ok(mut guard) = dedup.lock() {
                guard.insert(key, (size, mtime));
            }
            if let Some(slot) = cf_slot
                && let Ok(guard) = slot.lock()
                && let Some(handle) = guard.as_ref()
                && let Err(err) = handle.mark_in_sync(&norm, outcome.node.node_id, false)
            {
                debug!(path = %norm, error = %err, "mark_in_sync after upload skipped");
            }
            Ok(())
        })
    }

    fn on_local_mkdir(&self, rel_path: &str) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        let db = Arc::clone(self.db());
        let cf_slot = self.cf_slot.clone();
        Box::pin(async move {
            if norm.is_empty() {
                return Ok(());
            }
            let now_ms = unix_now_ms();
            let dir = ensure_dir_path_with_ops(&db, &norm, now_ms)?;
            if let Some(slot) = cf_slot
                && let Ok(guard) = slot.lock()
                && let Some(handle) = guard.as_ref()
                && let Err(err) = handle.mark_in_sync(&norm, dir.node_id, true)
            {
                debug!(path = %norm, error = %err, "mark_in_sync after mkdir skipped");
            }
            Ok(())
        })
    }

    fn on_local_rename(&self, old_rel: &str, new_rel: &str) -> BoxFuture<Result<()>> {
        let old_norm = normalize_rel(old_rel);
        let new_norm = normalize_rel(new_rel);
        if self.trash_matcher.is_ignored_str(&new_norm) {
            return Box::pin(async { Ok(()) });
        }
        let split = self.split_parent_and_name(&new_norm).map(|(p, n)| (p, n.to_string()));
        let db = Arc::clone(self.db());
        let old_key = old_norm.to_lowercase();
        let old_prefix = format!("{old_key}/");
        if let Ok(mut guard) = self.dirty_dedup.lock() {
            guard.retain(|k, _| k != &old_key && !k.starts_with(&old_prefix));
        }
        Box::pin(async move {
            let (new_parent_rel, new_name) = split?;
            let Some(node) = db.resolve_path(&format!("/{old_norm}"))? else {
                return Ok(());
            };
            let now_ms = unix_now_ms();
            let lamport = db.next_lamport_clock()?;
            let new_parent_id = if new_parent_rel.is_empty() {
                ROOT_NODE_ID
            } else {
                ensure_dir_path_with_ops(&db, &new_parent_rel, now_ms)?.node_id
            };
            let renamed = db.rename_or_move_node(node.node_id, new_parent_id, &new_name, now_ms, lamport)?;
            db.enqueue_sync_op(
                &SyncOp::MoveOrRename {
                    node_id: renamed.node_id,
                    new_parent_id: renamed.parent_id,
                    new_name: renamed.name,
                    lamport_clock: lamport,
                    updated_at: now_ms,
                },
                now_ms,
            )?;
            Ok(())
        })
    }

    fn on_local_delete(&self, rel_path: &str, _is_dir: bool) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        let engine = Arc::clone(&self.engine);
        let del_key = norm.to_lowercase();
        let del_prefix = format!("{del_key}/");
        if let Ok(mut guard) = self.dirty_dedup.lock() {
            guard.retain(|k, _| k != &del_key && !k.starts_with(&del_prefix));
        }
        Box::pin(async move {
            let Some(node) = engine.db().resolve_path(&format!("/{norm}"))? else {
                return Ok(());
            };
            let _ = engine.delete_node(node.node_id)?;
            Ok(())
        })
    }

    fn on_pin_state_changed(&self, node_id: NodeId, pinned: bool) -> BoxFuture<Result<()>> {
        let db = Arc::clone(self.db());
        let sync_root = self.sync_root.clone();
        let has_cf = self.cf_slot.is_some();
        Box::pin(async move {
            db.set_node_pinned(node_id, pinned)?;
            if pinned && has_cf {
                // Hydrate pinned files in the background without holding `cf_slot`.
                let mut rels = Vec::new();
                if let Some(node) = db.get_node(node_id)? {
                    if !node.is_dir {
                        if let Ok(full) = db.get_node_path(node_id) {
                            let rel = full.trim_start_matches('/').to_string();
                            if !rel.is_empty() {
                                rels.push(rel);
                            }
                        }
                    } else {
                        let mut stack = vec![node_id];
                        while let Some(dir_id) = stack.pop() {
                            if let Ok(children) = db.list_children(dir_id) {
                                for child in children {
                                    if child.is_dir {
                                        stack.push(child.node_id);
                                    } else if let Ok(full) = db.get_node_path(child.node_id) {
                                        let rel = full.trim_start_matches('/').to_string();
                                        if !rel.is_empty() {
                                            rels.push(rel);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                if !rels.is_empty() {
                    tokio::task::spawn_blocking(move || {
                        for rel in rels {
                            if let Err(err) =
                                tm_cfapi::sync_root::hydrate_placeholder_at(&sync_root, &rel, 0, -1)
                            {
                                warn!(path = %rel, error = %err, "background pin hydration failed");
                            }
                        }
                    });
                }
            }
            Ok(())
        })
    }

    fn record_access(&self, node_id: NodeId, hydrated_bytes: u64) -> BoxFuture<Result<()>> {
        let db = Arc::clone(self.db());
        Box::pin(async move {
            let now_ns = unix_now_ms().saturating_mul(1_000_000);
            let prev = db
                .get_local_node_state(node_id)?
                .map(|s| s.hydrated_bytes)
                .unwrap_or(0);
            db.record_node_hydration(node_id, prev.max(hydrated_bytes), now_ns)
        })
    }

    fn update_hydrated_bytes(&self, node_id: NodeId, hydrated_bytes: u64) -> BoxFuture<Result<()>> {
        let db = Arc::clone(self.db());
        Box::pin(async move { db.set_node_hydrated_bytes(node_id, hydrated_bytes) })
    }

    fn lru_dehydration_candidates(&self) -> BoxFuture<Result<Vec<DehydrationCandidate>>> {
        let db = Arc::clone(self.db());
        Box::pin(async move {
            let rows = db.list_lru_eviction_candidates(512)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                if let Ok(full) = db.get_node_path(row.node_id) {
                    let rel = full.trim_start_matches('/').to_string();
                    if !rel.is_empty() {
                        out.push(DehydrationCandidate {
                            node_id: row.node_id,
                            rel_path: rel,
                            hydrated_bytes: row.hydrated_bytes,
                            last_access_ns: row.last_access_ns,
                        });
                    }
                }
            }
            Ok(out)
        })
    }
}

impl EngineCfPort {
    /// Helper exposed for tests/diagnostics.
    #[allow(dead_code)]
    pub fn remote_entry_for(&self, node: &Node) -> RemoteNodeEntry {
        self.node_to_remote_entry(node)
    }
}

/// Implements `tm_localsync::LocalSyncBackend` over `StorageEngine` + `Database`.
pub struct EngineLocalSyncPort {
    engine: Arc<StorageEngine>,
}

impl EngineLocalSyncPort {
    pub fn new(engine: Arc<StorageEngine>) -> Self {
        Self { engine }
    }
}

fn resolve_under_root(db: &Database, root_node_id: NodeId, rel_path: &str) -> Result<Option<Node>> {
    let norm = normalize_rel(rel_path);
    if norm.is_empty() {
        return db.get_node(root_node_id);
    }
    let mut current = root_node_id;
    for part in norm.split('/') {
        let children = db.list_children(current)?;
        match children.into_iter().find(|n| n.name.eq_ignore_ascii_case(part)) {
            Some(found) => current = found.node_id,
            None => return Ok(None),
        }
    }
    db.get_node(current)
}

fn node_to_remote_meta(db: &Database, node: Node) -> RemoteEntryMeta {
    let (size, mtime_ms, content_hash) = if node.is_dir {
        (0, node.updated_at, None)
    } else if let Some(vid) = node.current_version_id
        && let Ok(Some(v)) = db.get_version(vid)
    {
        (v.plain_size, v.mtime, Some(v.content_hash))
    } else {
        (0, node.updated_at, None)
    };
    RemoteEntryMeta {
        node_id: node.node_id,
        name: node.name,
        is_dir: node.is_dir,
        size,
        mtime_ms,
        content_hash,
    }
}

impl LocalSyncBackend for EngineLocalSyncPort {
    fn stat(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
    ) -> BoxFuture<Result<Option<RemoteEntryMeta>>> {
        let rel = rel_path.to_string();
        let db = Arc::clone(self.engine.db());
        Box::pin(async move {
            Ok(resolve_under_root(&db, root_node_id, &rel)?
                .map(|n| node_to_remote_meta(&db, n)))
        })
    }

    fn list_dir(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
    ) -> BoxFuture<Result<Vec<RemoteEntryMeta>>> {
        let rel = rel_path.to_string();
        let db = Arc::clone(self.engine.db());
        Box::pin(async move {
            let Some(dir) = resolve_under_root(&db, root_node_id, &rel)? else {
                return Ok(Vec::new());
            };
            if !dir.is_dir {
                return Ok(Vec::new());
            }
            let children = db.list_children(dir.node_id)?;
            Ok(children
                .into_iter()
                .map(|n| node_to_remote_meta(&db, n))
                .collect())
        })
    }

    fn upload_file(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        local_path: &Path,
        size: u64,
        mtime_ms: i64,
    ) -> BoxFuture<Result<RemoteEntryMeta>> {
        let fut = self.upload_file_with_dedup(root_node_id, rel_path, local_path, size, mtime_ms);
        Box::pin(async move { fut.await.map(|(meta, _)| meta) })
    }

    fn upload_file_with_dedup(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        local_path: &Path,
        _size: u64,
        mtime_ms: i64,
    ) -> BoxFuture<Result<(RemoteEntryMeta, bool)>> {
        let norm = normalize_rel(rel_path);
        let local = local_path.to_path_buf();
        let engine = Arc::clone(&self.engine);
        Box::pin(async move {
            let (parent_rel, name) = match norm.rsplit_once('/') {
                Some((p, n)) => (p.to_string(), n.to_string()),
                None => (String::new(), norm.clone()),
            };
            let parent_id = ensure_subdir(&engine, root_node_id, &parent_rel)?;
            let existing_id = resolve_under_root(engine.db(), root_node_id, &norm)?
                .filter(|n| !n.is_dir)
                .map(|n| n.node_id);
            let out = engine
                .upload_from_path(parent_id, &name, &local, existing_id, Some(mtime_ms))
                .await?;
            Ok((
                RemoteEntryMeta {
                    node_id: out.node.node_id,
                    name: out.node.name,
                    is_dir: false,
                    size: out.version.plain_size,
                    mtime_ms: out.version.mtime,
                    content_hash: Some(out.version.content_hash),
                },
                out.deduped,
            ))
        })
    }

    fn hash_local_file(&self, local_path: &Path) -> BoxFuture<Result<Option<[u8; 32]>>> {
        let path = local_path.to_path_buf();
        let keys = Arc::clone(self.engine.keys());
        Box::pin(async move {
            let hash = tokio::task::spawn_blocking(move || -> Result<[u8; 32]> {
                let mut f = File::open(&path)?;
                keys.content_hash_reader(&mut f)
            })
            .await
            .map_err(|e| TmError::Internal(format!("local hash task failed: {e}")))??;
            Ok(Some(hash))
        })
    }

    fn download_file(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        dest_path: &Path,
    ) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        let dest = dest_path.to_path_buf();
        let engine = Arc::clone(&self.engine);
        Box::pin(async move {
            let node = resolve_under_root(engine.db(), root_node_id, &norm)?
                .ok_or_else(|| TmError::NotFound(format!("remote file '{norm}'")))?;
            if node.is_dir {
                return Err(TmError::InvalidInput(format!(
                    "cannot download directory '{norm}' as a file"
                )));
            }
            let meta = node_to_remote_meta(engine.db(), node);
            let file_name = dest
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| "download".to_string());
            let tmp_name = format!("{file_name}.{}.tm2dl.tmp", NodeId::new().to_hyphenated());
            let tmp = dest
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(|p| p.join(&tmp_name))
                .unwrap_or_else(|| PathBuf::from(&tmp_name));

            let tmp_create = tmp.clone();
            let dest_parent = dest.parent().map(Path::to_path_buf);
            let mut f = tokio::task::spawn_blocking(move || -> Result<File> {
                if let Some(parent) = dest_parent
                    && !parent.as_os_str().is_empty()
                {
                    fs::create_dir_all(parent)?;
                }
                Ok(File::create(&tmp_create)?)
            })
            .await
            .map_err(|e| TmError::Internal(format!("download temp create failed: {e}")))??;

            let mut off = 0u64;
            let dl_res: Result<File> = async {
                while off < meta.size {
                    let take = (meta.size - off).min(TG_GET_FILE_CHUNK_SIZE as u64);
                    let chunk = engine.read_file_range(meta.node_id, off, take).await?;
                    if chunk.is_empty() {
                        return Err(TmError::InvalidFormat(format!(
                            "short download for '{norm}': expected {} bytes, stopped at {off}",
                            meta.size
                        )));
                    }
                    let len = chunk.len() as u64;
                    f = tokio::task::spawn_blocking(move || -> Result<File> {
                        f.write_all(&chunk)?;
                        Ok(f)
                    })
                    .await
                    .map_err(|e| TmError::Internal(format!("download write failed: {e}")))??;
                    off = off.saturating_add(len);
                }
                if off != meta.size {
                    return Err(TmError::InvalidFormat(format!(
                        "short download for '{norm}': expected {} bytes, wrote {off}",
                        meta.size
                    )));
                }
                Ok(f)
            }
            .await;

            let f = match dl_res {
                Ok(file) => file,
                Err(err) => {
                    let _ = tokio::fs::remove_file(&tmp).await;
                    return Err(err);
                }
            };

            let tmp_fin = tmp.clone();
            let dest_fin = dest;
            let mtime_ms = meta.mtime_ms;
            let fin_res = tokio::task::spawn_blocking(move || -> Result<()> {
                let mut file = f;
                file.flush()?;
                if mtime_ms > 0 {
                    let st = std::time::UNIX_EPOCH
                        + std::time::Duration::from_millis(mtime_ms as u64);
                    let _ = file.set_modified(st);
                }
                file.sync_all()?;
                drop(file);
                fs::rename(&tmp_fin, &dest_fin)?;
                Ok(())
            })
            .await
            .map_err(|e| TmError::Internal(format!("download finalize failed: {e}")))?;

            if let Err(err) = fin_res {
                let _ = tokio::fs::remove_file(&tmp).await;
                return Err(err);
            }
            Ok(())
        })
    }

    fn mkdir(&self, root_node_id: NodeId, rel_path: &str) -> BoxFuture<Result<RemoteEntryMeta>> {
        let norm = normalize_rel(rel_path);
        let engine = Arc::clone(&self.engine);
        Box::pin(async move {
            let dir_id = ensure_subdir(&engine, root_node_id, &norm)?;
            let node = engine
                .db()
                .get_node(dir_id)?
                .ok_or_else(|| TmError::NotFound(format!("dir {dir_id}")))?;
            Ok(node_to_remote_meta(engine.db(), node))
        })
    }

    fn delete_remote(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        _is_dir: bool,
    ) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        let engine = Arc::clone(&self.engine);
        Box::pin(async move {
            if let Some(node) = resolve_under_root(engine.db(), root_node_id, &norm)? {
                let _ = engine.delete_node(node.node_id)?;
            }
            Ok(())
        })
    }

    fn lookup_hash_exists(&self, hash: [u8; 32]) -> BoxFuture<Result<bool>> {
        let db = Arc::clone(self.engine.db());
        Box::pin(async move { Ok(db.find_dedup_by_hash(&hash)?.is_some()) })
    }

    fn load_entries(&self, pair_id: tm_core::SyncPairId) -> BoxFuture<Result<Vec<SyncEntryState>>> {
        let db = Arc::clone(self.engine.db());
        Box::pin(async move {
            let rows = db.list_local_sync_entries(pair_id)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let is_dir = row
                    .node_id
                    .and_then(|nid| db.get_node(nid).ok().flatten())
                    .is_some_and(|n| n.is_dir);
                out.push(SyncEntryState {
                    pair_id: row.pair_id,
                    rel_path: row.rel_path,
                    is_dir,
                    local_size: row.size,
                    local_mtime_ms: row.mtime,
                    local_hash: row.content_hash,
                    remote_node_id: row.node_id,
                    remote_size: row.remote_size,
                    remote_mtime_ms: row.remote_mtime_ms,
                    remote_hash: row.content_hash,
                    last_synced_at: row.synced_at,
                });
            }
            Ok(out)
        })
    }

    fn save_entry(&self, entry: SyncEntryState) -> BoxFuture<Result<()>> {
        let db = Arc::clone(self.engine.db());
        Box::pin(async move {
            db.upsert_local_sync_entry(&LocalSyncEntry {
                pair_id: entry.pair_id,
                rel_path: entry.rel_path,
                node_id: entry.remote_node_id,
                size: entry.local_size,
                mtime: entry.local_mtime_ms,
                remote_size: entry.remote_size,
                remote_mtime_ms: entry.remote_mtime_ms,
                content_hash: entry.local_hash.or(entry.remote_hash),
                synced_at: entry.last_synced_at,
            })
        })
    }

    fn delete_entry(&self, pair_id: tm_core::SyncPairId, rel_path: &str) -> BoxFuture<Result<()>> {
        let rel = rel_path.to_string();
        let db = Arc::clone(self.engine.db());
        Box::pin(async move { db.delete_local_sync_entry(pair_id, &rel) })
    }
}

fn ensure_subdir(engine: &StorageEngine, root_node_id: NodeId, rel_path: &str) -> Result<NodeId> {
    let norm = normalize_rel(rel_path);
    if norm.is_empty() {
        return Ok(root_node_id);
    }
    let db = engine.db();
    let now_ms = unix_now_ms();
    let mut current = root_node_id;
    for part in norm.split('/') {
        if let Some(existing) = db
            .list_children(current)?
            .into_iter()
            .find(|n| n.name.eq_ignore_ascii_case(part))
        {
            if !existing.is_dir {
                return Err(TmError::AlreadyExists(format!(
                    "file exists where directory '{part}' is expected"
                )));
            }
            current = existing.node_id;
        } else {
            let lamport = db.next_lamport_clock()?;
            let created = db.mkdir(current, part, now_ms, lamport)?;
            db.enqueue_sync_op(&tm_core::SyncOp::CreateDir { node: created.clone() }, now_ms)?;
            current = created.node_id;
        }
    }
    Ok(current)
}

/// Normalizes a relative path into forward-slash form with no leading/trailing slashes.
pub fn normalize_rel(path: &str) -> String {
    path.replace('\\', "/")
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect::<Vec<_>>()
        .join("/")
}
