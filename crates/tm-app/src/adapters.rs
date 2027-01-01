//! Adapter implementations bridging `tm-cfapi` and `tm-localsync` port traits onto `tm-engine` + `tm-db`.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tauri::{AppHandle, Emitter};
use tm_cfapi::{BoxFuture, CfBackendPort, DehydrationCandidate, RemoteNodeEntry, SyncRootHandle};
use tm_core::{
    ActivityKind, ConflictId, ConflictResolution, IgnoreMatcher, Node, NodeId, Result,
    SyncConflict, SyncOp, SyncState, TG_GET_FILE_CHUNK_SIZE, TmError, VersionId,
};
use tm_db::{Database, LocalSyncEntry, ROOT_NODE_ID};
use tm_engine::StorageEngine;
use tm_localsync::{
    LocalSyncBackend, LocalSyncConflictRecord, LocalSyncManager, RemoteEntryMeta, SyncEntryState,
};
use tracing::{debug, warn};

use crate::bootstrap::unix_now_ms;

/// Shared `RwLock` slot holding the mounted CfApi `SyncRootHandle`.
pub type CfSlot = Arc<RwLock<Option<SyncRootHandle>>>;

/// Shared `RwLock` slot holding the live `LocalSyncManager` once constructed.
pub type LocalSyncSlot = Arc<RwLock<Option<Arc<LocalSyncManager>>>>;

/// Ensures every directory segment of `abs_dir_path` exists in `db`, enqueuing `SyncOp::CreateDir`
/// for every newly created directory node so remote devices never hit missing-parent FK failures.
pub fn ensure_dir_path_with_ops(db: &Database, abs_dir_path: &str, now_ms: i64) -> Result<Node> {
    ensure_dir_path_with_ops_and_cf(db, abs_dir_path, now_ms, None, false)
}

/// Ensures every directory segment of `abs_dir_path` exists in `db` and optionally syncs each
/// segment with CfApi:
/// - `mark_local_in_sync == true` (local CfApi origin): calls `mark_in_sync(..., true)` on every
///   created/traversed segment so parent dirs never stay unconverted non-placeholders.
/// - `mark_local_in_sync == false` (LocalSync/remote origin): calls `upsert_remote_placeholder`
///   on every segment so new folders immediately appear in Explorer (`D:\TeleMount`).
pub fn ensure_dir_path_with_ops_and_cf(
    db: &Database,
    abs_dir_path: &str,
    now_ms: i64,
    cf_slot: Option<&CfSlot>,
    mark_local_in_sync: bool,
) -> Result<Node> {
    let norm = normalize_rel(abs_dir_path);
    if norm.is_empty() {
        return db
            .get_node(ROOT_NODE_ID)?
            .ok_or_else(|| TmError::Database("root node missing".into()));
    }
    let mut current = ROOT_NODE_ID;
    let mut last_node = None;
    let mut seg_rel = String::new();
    for part in norm.split('/') {
        if !seg_rel.is_empty() {
            seg_rel.push('/');
        }
        seg_rel.push_str(part);
        let existing = db
            .list_children(current)?
            .into_iter()
            .find(|n| n.name.to_lowercase() == part.to_lowercase());
        let (node, created_now) = if let Some(found) = existing {
            if !found.is_dir {
                return Err(TmError::AlreadyExists(format!(
                    "file exists where directory '{part}' is expected"
                )));
            }
            (found, false)
        } else {
            let lamport = db.next_lamport_clock()?;
            let created = db.mkdir(current, part, now_ms, lamport)?;
            db.enqueue_sync_op(&SyncOp::CreateDir { node: created.clone() }, now_ms)?;
            (created, true)
        };
        if let Some(slot) = cf_slot
            && let Ok(guard) = slot.read()
            && let Some(handle) = guard.as_ref()
        {
            if mark_local_in_sync {
                if let Err(err) = handle.mark_in_sync(&seg_rel, node.node_id, true) {
                    debug!(path = %seg_rel, error = %err, "mark_in_sync for directory segment skipped");
                }
            } else if created_now {
                let entry = node_to_cf_entry(db, &node);
                if let Err(err) = handle.upsert_remote_placeholder(&seg_rel, &entry, false) {
                    debug!(path = %seg_rel, error = %err, "upsert_remote_placeholder for directory segment skipped");
                }
            }
        }
        current = node.node_id;
        last_node = Some(node);
    }
    last_node.ok_or_else(|| TmError::Database("failed to ensure directory path".into()))
}

pub(crate) fn node_to_cf_entry(db: &Database, node: &Node) -> RemoteNodeEntry {
    let size = if node.is_dir {
        0
    } else {
        node.current_version_id
            .and_then(|vid| db.get_version(vid).ok().flatten())
            .map(|v| v.plain_size)
            .unwrap_or(0)
    };
    RemoteNodeEntry {
        node_id: node.node_id,
        parent_id: node.parent_id.filter(|pid| *pid != ROOT_NODE_ID),
        name: node.name.clone(),
        is_dir: node.is_dir,
        size,
        mtime_ms: node.updated_at,
        created_ms: node.created_at,
    }
}

pub(crate) fn upsert_cf_placeholder_for_node(
    cf_slot: Option<&CfSlot>,
    db: &Database,
    node_id: NodeId,
    dehydrate_if_synced: bool,
) {
    let Some(slot) = cf_slot else {
        return;
    };
    let Ok(Some(node)) = db.get_node(node_id) else {
        return;
    };
    let Ok(full) = db.get_node_path(node_id) else {
        return;
    };
    let rel = full.trim_start_matches('/');
    if rel.is_empty() {
        return;
    }
    let entry = node_to_cf_entry(db, &node);
    let synced_root: Option<PathBuf> = if let Ok(guard) = slot.read()
        && let Some(handle) = guard.as_ref()
    {
        match handle.upsert_remote_placeholder(rel, &entry, dehydrate_if_synced) {
            Ok(()) => Some(handle.sync_root().to_path_buf()),
            Err(err) => {
                warn!(path = %rel, error = %err, "failed to upsert CfApi placeholder from LocalSync");
                None
            }
        }
    } else {
        None
    };
    if let Some(sync_root) = synced_root
        && dehydrate_if_synced
        && !node.is_dir
    {
        let abs = sync_root.join(rel.replace('/', "\\"));
        let phys = tm_cfapi::physical_size_on_disk(&abs).unwrap_or(0);
        let _ = db.set_node_hydrated_bytes(node_id, phys);
    }
}

pub(crate) fn notify_local_sync_paths(slot: Option<&LocalSyncSlot>, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    if let Some(slot) = slot
        && let Ok(guard) = slot.read()
        && let Some(ls) = guard.as_ref()
    {
        ls.notify_remote_paths_changed(paths);
    }
}

#[derive(Debug, Clone)]
struct PendingDirtyItem {
    norm: String,
    size: u64,
    mtime: i64,
    force: bool,
}

#[derive(Debug, Default)]
struct DirtyInflightEntry {
    pending: Option<PendingDirtyItem>,
}

struct InflightPathGuard {
    map: Arc<Mutex<HashMap<String, DirtyInflightEntry>>>,
    key: String,
    armed: bool,
}

impl Drop for InflightPathGuard {
    fn drop(&mut self) {
        if self.armed
            && let Ok(mut guard) = self.map.lock()
        {
            guard.remove(&self.key);
        }
    }
}

enum WriteProbeResult {
    Ready,
    Missing,
    Busy(std::io::Error),
}

fn try_open_without_share_write(path: &Path) -> WriteProbeResult {
    if !path.is_file() {
        return WriteProbeResult::Missing;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_SHARE_READ: u32 = 0x0000_0001;
        const ERROR_SHARING_VIOLATION: i32 = 32;
        const ERROR_LOCK_VIOLATION: i32 = 33;
        match OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(path)
        {
            Ok(_file) => WriteProbeResult::Ready,
            Err(err)
                if matches!(
                    err.raw_os_error(),
                    Some(ERROR_SHARING_VIOLATION | ERROR_LOCK_VIOLATION)
                ) =>
            {
                WriteProbeResult::Busy(err)
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => WriteProbeResult::Missing,
            Err(_) => WriteProbeResult::Ready,
        }
    }
    #[cfg(not(windows))]
    {
        match OpenOptions::new().read(true).open(path) {
            Ok(_) => WriteProbeResult::Ready,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => WriteProbeResult::Missing,
            Err(_) => WriteProbeResult::Ready,
        }
    }
}

/// Probes write-completion before hashing/uploading so active copies/writers are never uploaded
/// mid-write. Retries briefly on `ERROR_SHARING_VIOLATION` before reporting busy.
async fn wait_for_write_completion(abs_path: &Path) -> Result<bool> {
    let delays_ms = [250u64, 500, 1_000];
    let mut last_busy: Option<std::io::Error> = None;
    for attempt in 0..=delays_ms.len() {
        let p = abs_path.to_path_buf();
        let probe = tokio::task::spawn_blocking(move || try_open_without_share_write(&p))
            .await
            .map_err(|e| TmError::Internal(format!("write probe task failed: {e}")))?;
        match probe {
            WriteProbeResult::Ready => return Ok(true),
            WriteProbeResult::Missing => return Ok(false),
            WriteProbeResult::Busy(err) => {
                last_busy = Some(err);
                if let Some(&delay) = delays_ms.get(attempt) {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
            }
        }
    }
    Err(TmError::Io(last_busy.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "file is still open for writing",
        )
    })))
}

/// Implements `tm_cfapi::CfBackendPort` directly over `StorageEngine` + `Database`.
///
/// Guards `on_local_dirty` with:
/// - Per-path in-flight/pending coalescing (never >1 concurrent upload per path; re-runs once if
///   dirtied mid-upload).
/// - Write-completion probe (`FILE_SHARE_READ` without `FILE_SHARE_WRITE`) with requeue on
///   `ERROR_SHARING_VIOLATION`.
/// - Idempotent `(size, mtime)` dedup recorded ONLY after upload succeeds.
#[derive(Clone)]
pub struct EngineCfPort {
    engine: Arc<StorageEngine>,
    sync_root: PathBuf,
    cf_slot: Option<CfSlot>,
    local_sync_slot: Option<LocalSyncSlot>,
    trash_matcher: IgnoreMatcher,
    dirty_dedup: Arc<Mutex<HashMap<String, (u64, i64)>>>,
    dirty_inflight: Arc<Mutex<HashMap<String, DirtyInflightEntry>>>,
}

impl EngineCfPort {
    pub fn new(engine: Arc<StorageEngine>, sync_root: PathBuf) -> Self {
        Self {
            engine,
            sync_root,
            cf_slot: None,
            local_sync_slot: None,
            trash_matcher: IgnoreMatcher::default_trash(),
            dirty_dedup: Arc::new(Mutex::new(HashMap::new())),
            dirty_inflight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Attaches the live `SyncRootHandle` slot so `on_local_dirty` and `on_local_mkdir` can call
    /// `mark_in_sync` immediately after commits.
    pub fn with_cf_slot(mut self, cf_slot: CfSlot) -> Self {
        self.cf_slot = Some(cf_slot);
        self
    }

    /// Attaches the live `LocalSyncManager` slot so edits inside `D:\TeleMount` immediately wake
    /// overlapping Bidirectional local sync pairs.
    pub fn with_local_sync_slot(mut self, local_sync_slot: LocalSyncSlot) -> Self {
        self.local_sync_slot = Some(local_sync_slot);
        self
    }

    fn db(&self) -> &Arc<Database> {
        self.engine.db()
    }

    fn node_to_remote_entry(&self, node: &Node) -> RemoteNodeEntry {
        node_to_cf_entry(self.db(), node)
    }

    fn split_parent_and_name<'a>(&self, rel_path: &'a str) -> Result<(String, &'a str)> {
        let norm = normalize_rel(rel_path);
        if norm.is_empty() {
            return Err(TmError::InvalidPath("empty relative path".into()));
        }
        match rel_path.trim_matches(['/', '\\']).rsplit_once(['/', '\\']) {
            Some((parent, name)) => Ok((normalize_rel(parent), name)),
            None => Ok((String::new(), rel_path.trim_matches(['/', '\\']))),
        }
    }

    /// Uploads a single dirty local file path with per-path coalescing and write-completion probe.
    ///
    /// When `force == true` (used by `retry_dirty_nodes` / startup scan), bypasses the in-memory
    /// `(size, mtime)` dedup cache.
    pub fn upload_local_dirty_path(
        &self,
        rel_path: &str,
        size: u64,
        mtime: i64,
        force: bool,
    ) -> BoxFuture<Result<()>> {
        self.upload_local_dirty_inner(rel_path, size, mtime, force, 0)
    }

    fn upload_local_dirty_inner(
        &self,
        rel_path: &str,
        size: u64,
        mtime: i64,
        force: bool,
        requeue_depth: u8,
    ) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        if norm.is_empty() || self.trash_matcher.is_ignored_str(&norm) {
            return Box::pin(async { Ok(()) });
        }

        let key = norm.to_lowercase();
        if !force
            && let Ok(guard) = self.dirty_dedup.lock()
            && guard.get(&key).copied() == Some((size, mtime))
            && let Ok(inf) = self.dirty_inflight.lock()
            && !inf.contains_key(&key)
        {
            debug!(path = %norm, "skipping duplicate on_local_dirty event");
            return Box::pin(async { Ok(()) });
        }

        // Per-path in-flight coalescing: never run >1 concurrent upload for the same path.
        {
            if let Ok(mut inf) = self.dirty_inflight.lock() {
                if let Some(existing) = inf.get_mut(&key) {
                    existing.pending = Some(PendingDirtyItem {
                        norm,
                        size,
                        mtime,
                        force,
                    });
                    debug!(path_key = %key, "coalesced dirty event into in-flight upload");
                    return Box::pin(async { Ok(()) });
                }
                inf.insert(key.clone(), DirtyInflightEntry::default());
            }
        }

        let port = self.clone();
        let initial = PendingDirtyItem {
            norm,
            size,
            mtime,
            force,
        };

        Box::pin(async move {
            let mut guard = InflightPathGuard {
                map: Arc::clone(&port.dirty_inflight),
                key: key.clone(),
                armed: true,
            };
            let mut current = initial;
            loop {
                if current.force
                    && let Ok(mut dedup) = port.dirty_dedup.lock()
                {
                    dedup.remove(&key);
                }

                let abs_path = port.sync_root.join(current.norm.replace('/', "\\"));
                let db = port.engine.db();

                let target_node_id = db
                    .resolve_path(&format!("/{}", current.norm))?
                    .filter(|n| !n.is_dir)
                    .map(|n| n.node_id);

                match wait_for_write_completion(&abs_path).await {
                    Ok(false) => {
                        // File disappeared before upload started.
                    }
                    Err(busy_err) => {
                        if let Some(nid) = target_node_id {
                            let _ = db.set_node_sync_state(nid, SyncState::Dirty, None);
                        }
                        if requeue_depth < 3 {
                            let retry_port = port.clone();
                            let retry_norm = current.norm.clone();
                            let retry_size = current.size;
                            let retry_mtime = current.mtime;
                            let next_depth = requeue_depth + 1;
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(2)).await;
                                let _ = retry_port
                                    .upload_local_dirty_inner(
                                        &retry_norm,
                                        retry_size,
                                        retry_mtime,
                                        true,
                                        next_depth,
                                    )
                                    .await;
                            });
                            debug!(
                                path = %current.norm,
                                attempt = next_depth,
                                error = %busy_err,
                                "file open for writing; scheduled delayed dirty requeue"
                            );
                        } else {
                            warn!(
                                path = %current.norm,
                                error = %busy_err,
                                "file remained locked for writing after retries"
                            );
                        }
                        break;
                    }
                    Ok(true) => {
                        let parent_rel = current
                            .norm
                            .rsplit_once('/')
                            .map(|(p, _)| p.to_string())
                            .unwrap_or_default();
                        let name = current
                            .norm
                            .rsplit_once('/')
                            .map(|(_, n)| n.to_string())
                            .unwrap_or_else(|| current.norm.clone());
                        let now_ms = unix_now_ms();
                        let parent_id = if parent_rel.is_empty() {
                            ROOT_NODE_ID
                        } else {
                            ensure_dir_path_with_ops_and_cf(
                                db,
                                &parent_rel,
                                now_ms,
                                port.cf_slot.as_ref(),
                                true,
                            )?
                            .node_id
                        };

                        if let Some(nid) = target_node_id {
                            let _ = db.set_node_sync_state(nid, SyncState::Dirty, None);
                        }
                        if port.engine.is_paused() {
                            break;
                        }

                        let outcome = port
                            .engine
                            .upload_from_path(
                                parent_id,
                                &name,
                                &abs_path,
                                target_node_id,
                                Some(current.mtime),
                            )
                            .await?;

                        if let Ok(mut dedup) = port.dirty_dedup.lock() {
                            dedup.insert(key.clone(), (current.size, current.mtime));
                        }
                        if let Some(slot) = &port.cf_slot
                            && let Ok(cf_guard) = slot.read()
                            && let Some(handle) = cf_guard.as_ref()
                            && let Err(err) =
                                handle.mark_in_sync(&current.norm, outcome.node.node_id, false)
                        {
                            debug!(path = %current.norm, error = %err, "mark_in_sync after upload skipped");
                        }

                        // Record physical hydrated bytes on disk so LRU auto-dehydration,
                        // Free Unpinned Cache, and Dashboard cache meter track uploaded files.
                        let phys = tm_cfapi::physical_size_on_disk(&abs_path)
                            .unwrap_or(outcome.version.plain_size);
                        let now_ns = unix_now_ms().saturating_mul(1_000_000);
                        let _ = db.record_node_hydration(outcome.node.node_id, phys, now_ns);

                        notify_local_sync_paths(
                            port.local_sync_slot.as_ref(),
                            std::slice::from_ref(&current.norm),
                        );
                    }
                }

                // Atomically check if another dirty event arrived while we were uploading.
                let next_pending = if let Ok(mut inf) = port.dirty_inflight.lock() {
                    if let Some(entry) = inf.get_mut(&key) {
                        if let Some(pending) = entry.pending.take() {
                            Some(pending)
                        } else {
                            inf.remove(&key);
                            guard.armed = false;
                            None
                        }
                    } else {
                        guard.armed = false;
                        None
                    }
                } else {
                    guard.armed = false;
                    None
                };

                match next_pending {
                    Some(next) => {
                        // Skip redundant re-run if the pending (size, mtime) matches what just uploaded.
                        let skip = !next.force
                            && port
                                .dirty_dedup
                                .lock()
                                .ok()
                                .is_some_and(|d| d.get(&key).copied() == Some((next.size, next.mtime)));
                        if skip {
                            if let Ok(mut inf) = port.dirty_inflight.lock() {
                                inf.remove(&key);
                            }
                            guard.armed = false;
                            break;
                        }
                        current = next;
                    }
                    None => break,
                }
            }
            Ok(())
        })
    }
}

impl CfBackendPort for EngineCfPort {
    fn fetch_range(&self, node_id: NodeId, offset: u64, len: u64) -> BoxFuture<Result<Vec<u8>>> {
        let engine = Arc::clone(&self.engine);
        Box::pin(async move { engine.read_file_range(node_id, offset, len).await })
    }

    fn list_children(&self, parent_id: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
        let db = Arc::clone(self.db());
        Box::pin(async move {
            let pid = parent_id.unwrap_or(ROOT_NODE_ID);
            let nodes = db.list_children(pid)?;
            let mut out = Vec::with_capacity(nodes.len());
            for n in nodes {
                out.push(node_to_cf_entry(&db, &n));
            }
            Ok(out)
        })
    }

    fn stat_by_path(&self, rel_path: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
        let norm = normalize_rel(rel_path);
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
            Ok(Some(node_to_cf_entry(&db, &node)))
        })
    }

    fn on_local_dirty(&self, rel_path: &str, size: u64, mtime: i64) -> BoxFuture<Result<()>> {
        self.upload_local_dirty_path(rel_path, size, mtime, false)
    }

    fn on_local_mkdir(&self, rel_path: &str) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        let db = Arc::clone(self.db());
        let cf_slot = self.cf_slot.clone();
        let ls_slot = self.local_sync_slot.clone();
        Box::pin(async move {
            if norm.is_empty() {
                return Ok(());
            }
            let now_ms = unix_now_ms();
            let _ = ensure_dir_path_with_ops_and_cf(&db, &norm, now_ms, cf_slot.as_ref(), true)?;
            notify_local_sync_paths(ls_slot.as_ref(), &[norm]);
            Ok(())
        })
    }

    fn on_local_rename(&self, old_rel: &str, new_rel: &str) -> BoxFuture<Result<()>> {
        let old_norm = normalize_rel(old_rel);
        let new_norm = normalize_rel(new_rel);
        if self.trash_matcher.is_ignored_str(&new_norm) {
            return Box::pin(async { Ok(()) });
        }
        let split = self
            .split_parent_and_name(&new_norm)
            .map(|(p, n)| (p, n.to_string()));
        let engine = Arc::clone(&self.engine);
        let cf_slot = self.cf_slot.clone();
        let ls_slot = self.local_sync_slot.clone();
        let old_key = old_norm.to_lowercase();
        let old_prefix = format!("{old_key}/");
        if let Ok(mut guard) = self.dirty_dedup.lock() {
            guard.retain(|k, _| k != &old_key && !k.starts_with(&old_prefix));
        }
        Box::pin(async move {
            let (new_parent_rel, new_name) = split?;
            let db = engine.db();
            let Some(node) = db.resolve_path(&format!("/{old_norm}"))? else {
                return Ok(());
            };
            let now_ms = unix_now_ms();
            let lamport = db.next_lamport_clock()?;
            let new_parent_id = if new_parent_rel.is_empty() {
                ROOT_NODE_ID
            } else {
                ensure_dir_path_with_ops_and_cf(
                    db,
                    &new_parent_rel,
                    now_ms,
                    cf_slot.as_ref(),
                    true,
                )?
                .node_id
            };
            // Atomic replace / Explorer "Replace the file in the destination": if an active
            // destination file exists with a different node_id (and neither is a dir), soft-delete
            // the overwritten target cleanly via local-origin delete before renaming.
            if !node.is_dir
                && let Some(existing_target) = db.resolve_path(&format!("/{new_norm}"))?
                && existing_target.node_id != node.node_id
                && !existing_target.is_dir
            {
                let _ = engine.delete_node_local(existing_target.node_id)?;
            }

            let renamed =
                db.rename_or_move_node(node.node_id, new_parent_id, &new_name, now_ms, lamport)?;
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
            notify_local_sync_paths(ls_slot.as_ref(), &[old_norm, new_norm]);
            Ok(())
        })
    }

    fn on_local_delete(&self, rel_path: &str, _is_dir: bool) -> BoxFuture<Result<()>> {
        let norm = normalize_rel(rel_path);
        let engine = Arc::clone(&self.engine);
        let ls_slot = self.local_sync_slot.clone();
        let del_key = norm.to_lowercase();
        let del_prefix = format!("{del_key}/");
        if let Ok(mut guard) = self.dirty_dedup.lock() {
            guard.retain(|k, _| k != &del_key && !k.starts_with(&del_prefix));
        }
        Box::pin(async move {
            let Some(node) = engine.db().resolve_path(&format!("/{norm}"))? else {
                return Ok(());
            };
            // Local-origin delete MUST suppress RemoteChangeEvent so CfApi does not delete
            // files on disk before Explorer finishes moving them out of Sync Root or to Recycle Bin.
            let _ = engine.delete_node_local(node.node_id)?;
            notify_local_sync_paths(ls_slot.as_ref(), &[norm]);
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
            // `0` requests all active hydrated unpinned candidates (unbounded).
            let rows = db.list_lru_eviction_candidates(0)?;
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
    cf_slot: Option<CfSlot>,
    app_handle: Option<AppHandle>,
}

impl EngineLocalSyncPort {
    pub fn new(engine: Arc<StorageEngine>) -> Self {
        Self {
            engine,
            cf_slot: None,
            app_handle: None,
        }
    }

    /// Attaches the live CfApi handle slot so LocalSync uploads, mkdirs, and renames immediately
    /// reflect in Explorer (`D:\TeleMount`).
    pub fn with_cf_slot(mut self, cf_slot: CfSlot) -> Self {
        self.cf_slot = Some(cf_slot);
        self
    }

    /// Attaches the Tauri `AppHandle` so LocalSync conflicts emit `tm:conflict` and notifications.
    pub fn with_app_handle(mut self, app_handle: Option<AppHandle>) -> Self {
        self.app_handle = app_handle;
        self
    }
}

fn verify_active_sync_root(db: &Database, root_node_id: NodeId) -> Result<Node> {
    let Some(root) = db.get_node(root_node_id)? else {
        return Err(TmError::NotFound(format!(
            "remote sync root {root_node_id} does not exist"
        )));
    };
    if !root.is_dir {
        return Err(TmError::NotFound(format!(
            "remote sync root {root_node_id} is not a directory"
        )));
    }
    if !db.is_node_active(root_node_id)? {
        return Err(TmError::NotFound(format!(
            "remote sync root {root_node_id} is in Trash or inactive"
        )));
    }
    Ok(root)
}

fn resolve_under_root(db: &Database, root_node_id: NodeId, rel_path: &str) -> Result<Option<Node>> {
    let root = verify_active_sync_root(db, root_node_id)?;
    let norm = normalize_rel(rel_path);
    if norm.is_empty() {
        return Ok(Some(root));
    }
    let mut current = root_node_id;
    for part in norm.split('/') {
        let part_low = part.to_lowercase();
        let children = db.list_children(current)?;
        match children
            .into_iter()
            .find(|n| n.name.to_lowercase() == part_low)
        {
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
        let cf_slot = self.cf_slot.clone();
        Box::pin(async move {
            let (parent_rel, name) = match norm.rsplit_once('/') {
                Some((p, n)) => (p.to_string(), n.to_string()),
                None => (String::new(), norm.clone()),
            };
            let parent_id = ensure_subdir(&engine, cf_slot.as_ref(), root_node_id, &parent_rel)?;
            let existing_id = resolve_under_root(engine.db(), root_node_id, &norm)?
                .filter(|n| !n.is_dir)
                .map(|n| n.node_id);
            let out = engine
                .upload_from_path(parent_id, &name, &local, existing_id, Some(mtime_ms))
                .await?;
            upsert_cf_placeholder_for_node(cf_slot.as_ref(), engine.db(), out.node.node_id, true);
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
        let cf_slot = self.cf_slot.clone();
        Box::pin(async move {
            let dir_id = ensure_subdir(&engine, cf_slot.as_ref(), root_node_id, &norm)?;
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

    fn record_conflict(&self, conflict: LocalSyncConflictRecord) -> BoxFuture<Result<()>> {
        let engine = Arc::clone(&self.engine);
        let app_handle = self.app_handle.clone();
        Box::pin(async move {
            let db = engine.db();
            let node_id = conflict.node_id.unwrap_or(conflict.root_node_id);
            let file_name = conflict
                .rel_path
                .rsplit('/')
                .next()
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .or_else(|| db.get_node(node_id).ok().flatten().map(|n| n.name))
                .unwrap_or_else(|| conflict.rel_path.clone());
            let primary_version_id = db
                .get_node(node_id)?
                .and_then(|n| n.current_version_id)
                .unwrap_or_else(VersionId::new);
            let copy_version_id = conflict
                .conflict_copy_node_id
                .and_then(|cid| db.get_node(cid).ok().flatten())
                .and_then(|n| n.current_version_id);
            let (local_version_id, remote_version_id) = if conflict.local_won {
                // Local won the original path (`node_id`); remote copy is in `conflict_copy_node_id`.
                (
                    primary_version_id,
                    copy_version_id.unwrap_or(primary_version_id),
                )
            } else {
                // Remote won the original path (`node_id`); local copy is in `conflict_copy_node_id`.
                (
                    copy_version_id.unwrap_or(primary_version_id),
                    primary_version_id,
                )
            };

            let record = SyncConflict {
                conflict_id: ConflictId::new(),
                node_id,
                file_name: file_name.clone(),
                local_version_id,
                remote_version_id,
                remote_device_name: conflict.device_name.clone(),
                conflict_copy_node_id: conflict.conflict_copy_node_id,
                detected_at: conflict.detected_at,
                resolution: ConflictResolution::Unresolved,
            };
            db.upsert_sync_conflict(&record)?;
            engine.activity().record(
                ActivityKind::Conflict,
                format!("Local sync conflict on {file_name}"),
                Some(conflict.detail),
                Some(node_id),
            );
            if let Some(app) = app_handle {
                let _ = app.emit(crate::window::EVENT_CONFLICT, &record);
                use tauri_plugin_notification::NotificationExt;
                let _ = app
                    .notification()
                    .builder()
                    .title("TeleMount Conflict")
                    .body(format!(
                        "Conflict detected on '{file_name}' — both copies were preserved."
                    ))
                    .show();
            }
            Ok(())
        })
    }

    fn rename_remote(
        &self,
        root_node_id: NodeId,
        old_rel: &str,
        new_rel: &str,
    ) -> BoxFuture<Result<()>> {
        let old_norm = normalize_rel(old_rel);
        let new_norm = normalize_rel(new_rel);
        let engine = Arc::clone(&self.engine);
        let cf_slot = self.cf_slot.clone();
        Box::pin(async move {
            if old_norm.is_empty() || new_norm.is_empty() || old_norm == new_norm {
                return Ok(());
            }
            let db = engine.db();
            let Some(node) = resolve_under_root(db, root_node_id, &old_norm)? else {
                return Ok(());
            };
            let old_full = db
                .get_node_path(node.node_id)?
                .trim_start_matches('/')
                .to_string();
            let (new_parent_rel, new_name) = match new_norm.rsplit_once('/') {
                Some((p, n)) => (p.to_string(), n.to_string()),
                None => (String::new(), new_norm.clone()),
            };
            let new_parent_id =
                ensure_subdir(&engine, cf_slot.as_ref(), root_node_id, &new_parent_rel)?;
            let now_ms = unix_now_ms();
            let lamport = db.next_lamport_clock()?;
            let renamed =
                db.rename_or_move_node(node.node_id, new_parent_id, &new_name, now_ms, lamport)?;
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
            let new_full = db
                .get_node_path(renamed.node_id)?
                .trim_start_matches('/')
                .to_string();
            if !old_full.is_empty()
                && !new_full.is_empty()
                && let Some(slot) = cf_slot.as_ref()
                && let Ok(guard) = slot.read()
                && let Some(handle) = guard.as_ref()
                && let Err(err) = handle.rename_remote_placeholder_if_matches(
                    &old_full,
                    &new_full,
                    Some(renamed.node_id),
                )
            {
                warn!(old = %old_full, new = %new_full, error = %err, "failed to rename CfApi placeholder after LocalSync rename");
            }
            Ok(())
        })
    }
}

fn ensure_subdir(
    engine: &StorageEngine,
    cf_slot: Option<&CfSlot>,
    root_node_id: NodeId,
    rel_path: &str,
) -> Result<NodeId> {
    let db = engine.db();
    let _ = verify_active_sync_root(db, root_node_id)?;
    let norm = normalize_rel(rel_path);
    if norm.is_empty() {
        return Ok(root_node_id);
    }
    let now_ms = unix_now_ms();
    let mut current = root_node_id;
    for part in norm.split('/') {
        let part_low = part.to_lowercase();
        if let Some(existing) = db
            .list_children(current)?
            .into_iter()
            .find(|n| n.name.to_lowercase() == part_low)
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
            db.enqueue_sync_op(&SyncOp::CreateDir { node: created.clone() }, now_ms)?;
            upsert_cf_placeholder_for_node(cf_slot, db, created.node_id, false);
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
