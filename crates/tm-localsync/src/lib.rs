//! Event-driven Local Folder Sync layer for TeleMount v2.
//!
//! Replaces periodic 15 s disk polling with `ReadDirectoryChangesW` via `notify` +
//! `notify-debouncer-mini` (1.5 s default debounce), supporting both 1-way backup
//! (never deletes local files) and 2-way bidirectional sync with deterministic conflict copies.

pub mod backend;
pub mod manager;
pub mod status;

pub use backend::{
    BoxFuture, LocalSyncBackend, LocalSyncConflictKind, LocalSyncConflictRecord, RemoteEntryMeta,
    SyncEntryState,
};
pub use manager::{LocalSyncConfig, LocalSyncManager};
pub use status::{LocalSyncStatusSnapshot, PairSyncStatus, ReconcileReport};

pub use tm_core::{Result, SyncFolderMode, SyncFolderPair, TmError};
