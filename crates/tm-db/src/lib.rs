//! Single SQLite (`telemount.db`, WAL) persistence layer for TeleMount v2.
//!
//! Splits schema cleanly into:
//! - **Catalog tables** (exported/replaced atomically by `.tm2db` snapshots):
//!   `nodes`, `node_versions`, `blobs`, `version_extents`, `blob_replicas`, `vault_settings`
//! - **Local-only tables** (never exported or overwritten by `.tm2db` snapshots):
//!   `local_node_state`, `accounts`, `local_config`, `upload_checkpoints`, `pending_packs`,
//!   `sync_outbox`, `sync_applied`, `sync_conflicts`, `local_sync_pairs`, `local_sync_entries`,
//!   `pending_tg_deletes`

pub mod blobs;
pub mod catalog;
pub mod local;
pub mod replicas;
pub mod schema;
pub mod snapshot;
pub mod types;

#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use rusqlite::Connection;
pub use tm_core::{Result, TmError};
pub use types::{
    AccountReplicaCounts, BlobReplicaWithChannel, CatalogSnapshot, DedupMatch, LocalSyncEntry,
    OrphanPurgeResult, PackAccounting, PackCompactionMove, PromotionReport, ROOT_NODE_ID,
    SNAPSHOT_PAYLOAD_VERSION, SnapshotImportReport, SyncAppliedRecord, SyncOutboxEntry, VaultStats,
};

use crate::schema::{configure_connection, map_sql_err, run_migrations};

/// Thread-safe handle to TeleMount v2's single WAL-mode SQLite database.
pub struct Database {
    conn: Mutex<Connection>,
    path: Option<PathBuf>,
}

impl Database {
    /// Opens (or creates) `telemount.db` at `path`, applies WAL PRAGMAs, runs idempotent migrations,
    /// and seeds the root catalog node and default `vault_settings`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path).map_err(map_sql_err)?;
        configure_connection(&conn)?;
        run_migrations(&mut conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
            path: Some(path.to_path_buf()),
        })
    }

    /// Opens an in-memory SQLite database with the full schema and PRAGMAs (useful for tests).
    pub fn open_in_memory() -> Result<Self> {
        let mut conn = Connection::open_in_memory().map_err(map_sql_err)?;
        configure_connection(&conn)?;
        run_migrations(&mut conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
            path: None,
        })
    }

    /// Returns the filesystem path of this database, if file-backed.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Runs a WAL passive checkpoint to flush committed frames back to the main DB file.
    pub fn wal_checkpoint(&self) -> Result<()> {
        let conn = self.lock()?;
        conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);")
            .map_err(map_sql_err)
    }

    /// Runs a WAL `TRUNCATE` checkpoint so all committed frames are flushed into the main DB file
    /// and the `-wal` sidecar is truncated to 0 bytes (safe before copying/relocating `telemount.db`).
    pub fn wal_checkpoint_truncate(&self) -> Result<()> {
        let conn = self.lock()?;
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .map_err(map_sql_err)
    }

    pub(crate) fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| TmError::Internal("database mutex poisoned".into()))
    }
}
