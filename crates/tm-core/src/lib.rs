//! Core shared types for TeleMount v2.
//!
//! This crate defines:
//! - Typed UUIDv7 identifiers (`NodeId`, `VersionId`, `BlobId`, `AccountId`, `DeviceId`, etc.)
//! - `TM2B` encrypted object framing constants and O(1) seek math
//! - Unified catalog and machine-local domain models matching the single SQLite schema
//! - Multi-device OpLog / conflict / sync status models
//! - Local folder sync models, `IgnoreMatcher` (`globset`), and loop protection helpers
//! - Tauri v2 IPC DTOs (camelCase JSON)
//! - Unified `TmError` and `Result<T>`

pub mod error;
pub mod format;
pub mod ids;
pub mod ipc;
pub mod localsync;
pub mod models;
pub mod sync;

pub use error::{Result, TmError};
pub use format::*;
pub use ids::{AccountId, BlobId, ConflictId, DeviceId, NodeId, SyncPairId, VersionId};
pub use ipc::*;
pub use localsync::{
    DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS, DEFAULT_TRASH_IGNORE_PATTERNS, IgnoreMatcher,
    SyncFolderMode, SyncFolderPair, is_path_overlapping, validate_windows_entry_name,
};
pub use models::*;
pub use sync::{
    ConflictResolution, OpLogEnvelope, PackRelocation, SyncConflict, SyncOp, SyncStatus,
    format_conflict_filename,
};
