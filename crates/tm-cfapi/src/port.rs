//! Backend port trait decoupling `tm-cfapi` from `tm-engine` and `tm-db`.

use std::future::Future;
use std::pin::Pin;

use tm_core::{NodeId, Result};

/// Owned boxed future returned by [`CfBackendPort`] methods.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Lightweight remote catalog entry materialized as a `CfApi` placeholder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteNodeEntry {
    pub node_id: NodeId,
    pub parent_id: Option<NodeId>,
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime_ms: i64,
    pub created_ms: i64,
}

/// Candidate file eligible for LRU dehydration (already `InSync` and not `Pinned`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DehydrationCandidate {
    pub node_id: NodeId,
    /// Relative path from Sync Root using forward slashes (e.g. `docs/movie.mp4`).
    pub rel_path: String,
    pub hydrated_bytes: u64,
    pub last_access_ns: i64,
}

/// Clean port implemented by `tm-engine` inside `tm-app` to back Windows Cloud Filter callbacks.
pub trait CfBackendPort: Send + Sync + 'static {
    /// Reads plaintext bytes `[offset, offset + len)` for `node_id`.
    fn fetch_range(&self, node_id: NodeId, offset: u64, len: u64) -> BoxFuture<Result<Vec<u8>>>;

    /// Lists direct children of `parent_id` (`None` = Sync Root).
    fn list_children(&self, parent_id: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>>;

    /// Looks up a catalog node by Sync Root relative path (`/`-separated).
    fn stat_by_path(&self, rel_path: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>>;

    /// Records a newly created or modified local file that must be uploaded.
    fn on_local_dirty(&self, rel_path: &str, size: u64, mtime: i64) -> BoxFuture<Result<()>>;

    /// Records a newly created local directory.
    fn on_local_mkdir(&self, rel_path: &str) -> BoxFuture<Result<()>>;

    /// Records a local file or directory rename/move inside the Sync Root.
    fn on_local_rename(&self, old_rel: &str, new_rel: &str) -> BoxFuture<Result<()>>;

    /// Records a local deletion (routed to single Trash or dropped if ignored/untracked).
    fn on_local_delete(&self, rel_path: &str, is_dir: bool) -> BoxFuture<Result<()>>;

    /// Updates persisted pin state when the user toggles "Always keep on this device" / "Free up space".
    fn on_pin_state_changed(&self, node_id: NodeId, pinned: bool) -> BoxFuture<Result<()>>;

    /// Updates LRU access timestamp and physical hydrated byte count for `node_id`.
    fn record_access(&self, node_id: NodeId, hydrated_bytes: u64) -> BoxFuture<Result<()>>;

    /// Updates physical hydrated byte count for `node_id` without bumping its LRU access timestamp.
    ///
    /// Default implementation is a no-op so existing adapters keep compiling without accidentally
    /// advancing `last_access_ns` for skipped or dehydrated files.
    fn update_hydrated_bytes(&self, _node_id: NodeId, _hydrated_bytes: u64) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Returns unpinned `InSync` files eligible for dehydration, oldest access first.
    fn lru_dehydration_candidates(&self) -> BoxFuture<Result<Vec<DehydrationCandidate>>>;
}
