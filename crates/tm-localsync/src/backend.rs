//! Backend trait decoupling `tm-localsync` from `tm-engine` and `tm-db`.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use tm_core::{NodeId, Result, SyncPairId};

/// Owned boxed future returned by [`LocalSyncBackend`] methods.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Metadata describing a remote file or directory inside a Local Folder Sync root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteEntryMeta {
    pub node_id: NodeId,
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime_ms: i64,
    /// Optional 32-byte keyed BLAKE3 content hash populated by `tm-engine`.
    pub content_hash: Option<[u8; 32]>,
}

/// Persisted baseline state for one relative path inside a `SyncFolderPair`.
///
/// Contract: implementors MUST persist `remote_size` and `remote_mtime_ms` separately from
/// `local_size` and `local_mtime_ms` (never collapsing both sides into a single size/mtime pair),
/// otherwise downloaded files whose remote mtime differs from wall-clock `now` will trigger
/// re-download loops and spurious conflicts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncEntryState {
    pub pair_id: SyncPairId,
    /// Slash-normalized relative path from `pair.local_path` (preserving canonical casing).
    pub rel_path: String,
    pub is_dir: bool,
    pub local_size: u64,
    pub local_mtime_ms: i64,
    pub local_hash: Option<[u8; 32]>,
    pub remote_node_id: Option<NodeId>,
    pub remote_size: u64,
    pub remote_mtime_ms: i64,
    pub remote_hash: Option<[u8; 32]>,
    pub last_synced_at: i64,
}

/// Classification of a conflict detected during Local Folder Sync reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalSyncConflictKind {
    /// Both local and remote files were modified concurrently (conflict copy created).
    ModifyVsModify,
    /// One side deleted a file while the other side modified it (modified side preserved).
    DeleteVsModify,
    /// One side is a file and the other side is a directory at the same path.
    TypeMismatch,
}

/// Structured details emitted to [`LocalSyncBackend::record_conflict`] whenever a conflict occurs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalSyncConflictRecord {
    pub pair_id: SyncPairId,
    pub root_node_id: NodeId,
    /// Slash-normalized relative path of the conflicting entry inside the pair.
    pub rel_path: String,
    pub kind: LocalSyncConflictKind,
    /// Remote node ID of the primary entry (when known).
    pub node_id: Option<NodeId>,
    /// Remote node ID of the created conflict copy (populated for `ModifyVsModify`).
    pub conflict_copy_node_id: Option<NodeId>,
    /// Relative path of the created conflict copy (populated for `ModifyVsModify`).
    pub conflict_copy_rel_path: Option<String>,
    /// `true` when the local side won the original path (`node_id`) and the remote side was
    /// preserved in `conflict_copy_node_id`; `false` when remote won `node_id` and local was
    /// preserved in `conflict_copy_node_id`.
    pub local_won: bool,
    /// Local device name that detected the conflict.
    pub device_name: String,
    /// Human-readable summary describing the conflict.
    pub detail: String,
    pub detected_at: i64,
}

/// Port implemented by `tm-engine` / `tm-db` to drive event-driven Local Folder Sync.
pub trait LocalSyncBackend: Send + Sync + 'static {
    /// Returns metadata for `rel_path` under `root_node_id`, or `None` if absent.
    fn stat(&self, root_node_id: NodeId, rel_path: &str) -> BoxFuture<Result<Option<RemoteEntryMeta>>>;

    /// Lists direct children of directory `rel_path` (`""` for `root_node_id`).
    fn list_dir(&self, root_node_id: NodeId, rel_path: &str) -> BoxFuture<Result<Vec<RemoteEntryMeta>>>;

    /// Uploads `local_path` to `rel_path` under `root_node_id` (engine performs BLAKE3 dedup).
    fn upload_file(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        local_path: &Path,
        size: u64,
        mtime_ms: i64,
    ) -> BoxFuture<Result<RemoteEntryMeta>>;

    /// Uploads `local_path` and reports whether content deduplication avoided uploading new data.
    ///
    /// Default implementation delegates to [`Self::upload_file`] and returns `dedup_hit = false`
    /// so callers never falsely inflate dedup counters using stale baseline hashes.
    fn upload_file_with_dedup(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        local_path: &Path,
        size: u64,
        mtime_ms: i64,
    ) -> BoxFuture<Result<(RemoteEntryMeta, bool)>> {
        let fut = self.upload_file(root_node_id, rel_path, local_path, size, mtime_ms);
        Box::pin(async move { Ok((fut.await?, false)) })
    }

    /// Computes the keyed BLAKE3 content hash for a local file so initial baseline-less 2-way sync
    /// can match identical files even when mtimes differ across filesystems.
    ///
    /// Default implementation returns `Ok(None)`.
    fn hash_local_file(&self, _local_path: &Path) -> BoxFuture<Result<Option<[u8; 32]>>> {
        Box::pin(async { Ok(None) })
    }

    /// Downloads remote `rel_path` under `root_node_id` into `dest_path`.
    ///
    /// Contract: implementors MUST restore the remote entry's `mtime_ms` onto `dest_path` after
    /// writing so subsequent scans observe matching local and remote timestamps.
    fn download_file(
        &self,
        root_node_id: NodeId,
        rel_path: &str,
        dest_path: &Path,
    ) -> BoxFuture<Result<()>>;

    /// Ensures remote directory `rel_path` exists under `root_node_id`.
    fn mkdir(&self, root_node_id: NodeId, rel_path: &str) -> BoxFuture<Result<RemoteEntryMeta>>;

    /// Soft-deletes remote `rel_path` under `root_node_id`.
    fn delete_remote(&self, root_node_id: NodeId, rel_path: &str, is_dir: bool) -> BoxFuture<Result<()>>;

    /// Checks whether a live object with keyed BLAKE3 `hash` already exists (0-byte dedup hint).
    fn lookup_hash_exists(&self, hash: [u8; 32]) -> BoxFuture<Result<bool>>;

    /// Loads persisted baseline entries for `pair_id`.
    fn load_entries(&self, pair_id: SyncPairId) -> BoxFuture<Result<Vec<SyncEntryState>>>;

    /// Upserts a persisted baseline entry.
    ///
    /// Contract: implementors MUST store `remote_size` and `remote_mtime_ms` distinctly from
    /// `local_size` and `local_mtime_ms`.
    fn save_entry(&self, entry: SyncEntryState) -> BoxFuture<Result<()>>;

    /// Deletes a persisted baseline entry.
    fn delete_entry(&self, pair_id: SyncPairId, rel_path: &str) -> BoxFuture<Result<()>>;

    /// Records a conflict detected during Local Folder Sync (modify-vs-modify, delete-vs-modify,
    /// or type mismatch) so it appears in `list_conflicts`, activity logs, and UI notifications.
    ///
    /// Default implementation is a no-op (`Ok(())`) so existing trait impls remain backwards-compatible.
    fn record_conflict(&self, _conflict: LocalSyncConflictRecord) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Renames an existing remote entry under `root_node_id` (e.g. case-only rename `Notes.txt` -> `notes.txt`).
    ///
    /// Default implementation is a no-op (`Ok(())`) so existing trait impls remain backwards-compatible.
    fn rename_remote(
        &self,
        _root_node_id: NodeId,
        _old_rel: &str,
        _new_rel: &str,
    ) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
}
