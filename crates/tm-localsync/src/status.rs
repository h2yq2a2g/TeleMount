//! Status snapshots and reconciliation reports emitted by [`crate::LocalSyncManager`].

use std::path::PathBuf;

use tm_core::{SyncFolderMode, SyncPairId};

/// Summary produced after syncing a single folder pair (full reconcile or incremental event batch).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub pair_id: SyncPairId,
    pub uploaded: u64,
    pub downloaded: u64,
    pub created_dirs: u64,
    pub deleted_remote: u64,
    pub deleted_local: u64,
    pub conflicts: u64,
    pub dedup_hits: u64,
    pub ignored: u64,
    pub errors: Vec<String>,
    pub completed_at: i64,
}

impl ReconcileReport {
    /// Accumulates counters and errors from another report into `self`.
    pub fn merge(&mut self, other: &ReconcileReport) {
        self.uploaded = self.uploaded.saturating_add(other.uploaded);
        self.downloaded = self.downloaded.saturating_add(other.downloaded);
        self.created_dirs = self.created_dirs.saturating_add(other.created_dirs);
        self.deleted_remote = self.deleted_remote.saturating_add(other.deleted_remote);
        self.deleted_local = self.deleted_local.saturating_add(other.deleted_local);
        self.conflicts = self.conflicts.saturating_add(other.conflicts);
        self.dedup_hits = self.dedup_hits.saturating_add(other.dedup_hits);
        self.ignored = self.ignored.saturating_add(other.ignored);
        self.errors.extend(other.errors.iter().cloned());
        self.completed_at = self.completed_at.max(other.completed_at);
    }
}

/// Live status for one configured Local Folder Sync pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairSyncStatus {
    pub pair_id: SyncPairId,
    pub label: String,
    pub local_path: PathBuf,
    pub remote_display_path: String,
    pub mode: SyncFolderMode,
    pub enabled: bool,
    pub syncing: bool,
    pub last_scan_at: Option<i64>,
    pub last_error: Option<String>,
    pub uploaded: u64,
    pub downloaded: u64,
    pub deleted_remote: u64,
    pub deleted_local: u64,
    pub conflicts: u64,
    pub dedup_hits: u64,
}

/// Aggregate snapshot broadcast via `tokio::sync::watch` whenever state or sync activity changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalSyncStatusSnapshot {
    pub paused: bool,
    pub watching_pairs: usize,
    pub active_syncs: usize,
    pub pairs: Vec<PairSyncStatus>,
}
