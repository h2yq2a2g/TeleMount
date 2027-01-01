//! Core storage and synchronization engine for TeleMount v2.
//!
//! Combines `tm-core`, `tm-crypto`, `tm-db`, and `tm-tg` into:
//! - Bounded RAM-only [`ActivityLog`]
//! - DPAPI-backed SQLite [`DbSessionPersistence`]
//! - Disk-backed [`PackManager`] and dead-ratio [`PackCompactor`]
//! - Single unified [`UploadPipeline`] with keyed BLAKE3 deduplication and checkpoint resume
//! - Random-access [`VaultReader`] with transparent Primary -> Backup mirror failover
//! - [`VersionManager`], single [`TrashManager`] (`IgnoreMatcher` junk bypass),
//!   [`MirrorWorker`], [`SyncCoordinator`] (UUIDv7 OpLog + `.tm2db` watermark snapshots),
//!   [`MaintenanceWorker`], and top-level [`StorageEngine`]

pub mod activity;
pub mod engine;
pub mod maintenance;
pub mod mirror;
pub mod packer;
pub mod reader;
pub mod session_bridge;
pub mod sync;
mod time_util;
pub mod trash;
pub mod upload;
pub mod versions;

#[cfg(test)]
mod tests;

pub use activity::{ActivityLog, DEFAULT_ACTIVITY_CAPACITY, DEFAULT_COALESCE_WINDOW_MS};
pub use engine::StorageEngine;
pub use maintenance::MaintenanceWorker;
pub use mirror::{MirrorWorker, PromoteOutcome};
pub use packer::{PackCompactor, PackManager, PackPinGuard, PackedEntry};
pub use reader::VaultReader;
pub use session_bridge::DbSessionPersistence;
pub use sync::{
    RemoteChangeEvent, RemoteChangeHook, SyncCoordinator, SyncPullReport, parse_snapshot_watermark,
};
pub use tm_core::{Result, TmError};
pub use trash::{DeleteOutcome, EmptyTrashResult, TrashManager};
pub use upload::{UploadOutcome, UploadPipeline};
pub use versions::VersionManager;
