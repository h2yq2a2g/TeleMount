//! Idempotent SQLite schema migrations separating Catalog tables from Local-Only tables.

use rusqlite::{Connection, TransactionBehavior};
use tm_core::{Result, TmError, VaultSettings};

use crate::types::ROOT_NODE_ID;

const SCHEMA_V1_SQL: &str = r#"
-- =========================================================================
-- CATALOG TABLES (exported & replaced atomically by `.tm2db` snapshots)
-- =========================================================================

CREATE TABLE IF NOT EXISTS nodes (
    node_id            TEXT PRIMARY KEY,
    parent_id          TEXT REFERENCES nodes(node_id),
    name               TEXT NOT NULL,
    is_dir             INTEGER NOT NULL CHECK(is_dir IN (0, 1)),
    current_version_id TEXT REFERENCES node_versions(version_id) DEFERRABLE INITIALLY DEFERRED,
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    deleted_at         INTEGER,
    orig_parent_id     TEXT,
    lamport_clock      INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_nodes_parent_active
    ON nodes(parent_id, deleted_at, name);

CREATE INDEX IF NOT EXISTS idx_nodes_deleted_at
    ON nodes(deleted_at) WHERE deleted_at IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_nodes_unique_active_name
    ON nodes(COALESCE(parent_id, ''), LOWER(name))
    WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS node_versions (
    version_id   TEXT PRIMARY KEY,
    node_id      TEXT NOT NULL REFERENCES nodes(node_id),
    content_hash BLOB NOT NULL CHECK(length(content_hash) = 32),
    plain_size   INTEGER NOT NULL CHECK(plain_size >= 0),
    mtime        INTEGER NOT NULL,
    device_id    TEXT NOT NULL,
    created_at   INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_node_versions_node
    ON node_versions(node_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_node_versions_hash
    ON node_versions(content_hash);

CREATE TABLE IF NOT EXISTS blobs (
    blob_id        TEXT PRIMARY KEY,
    kind           TEXT NOT NULL CHECK(kind IN ('pack', 'part')),
    tg_msg_id      INTEGER NOT NULL DEFAULT 0,
    tg_file_id     INTEGER NOT NULL DEFAULT 0,
    tg_access_hash INTEGER NOT NULL DEFAULT 0,
    tg_dc_id       INTEGER NOT NULL DEFAULT 0,
    tg_file_ref    BLOB NOT NULL,
    cipher_size    INTEGER NOT NULL CHECK(cipher_size >= 0),
    created_at     INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_blobs_kind_msg
    ON blobs(kind, tg_msg_id);

CREATE TABLE IF NOT EXISTS version_extents (
    version_id  TEXT NOT NULL REFERENCES node_versions(version_id),
    seq         INTEGER NOT NULL CHECK(seq >= 0),
    blob_id     TEXT NOT NULL REFERENCES blobs(blob_id),
    blob_offset INTEGER NOT NULL DEFAULT 0 CHECK(blob_offset >= 0),
    cipher_len  INTEGER NOT NULL CHECK(cipher_len >= 0),
    plain_len   INTEGER NOT NULL CHECK(plain_len >= 0),
    PRIMARY KEY (version_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_version_extents_blob
    ON version_extents(blob_id, blob_offset);

CREATE TABLE IF NOT EXISTS blob_replicas (
    account_id     TEXT NOT NULL,
    blob_id        TEXT NOT NULL REFERENCES blobs(blob_id),
    replica_msg_id INTEGER NOT NULL,
    tg_file_id     INTEGER NOT NULL DEFAULT 0,
    tg_access_hash INTEGER NOT NULL DEFAULT 0,
    tg_dc_id       INTEGER NOT NULL DEFAULT 0,
    tg_file_ref    BLOB NOT NULL,
    channel_id     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, blob_id)
);

CREATE INDEX IF NOT EXISTS idx_blob_replicas_blob
    ON blob_replicas(blob_id);

CREATE INDEX IF NOT EXISTS idx_blob_replicas_channel
    ON blob_replicas(channel_id);

CREATE TABLE IF NOT EXISTS vault_settings (
    id                         INTEGER PRIMARY KEY CHECK(id = 1),
    small_file_threshold_bytes INTEGER NOT NULL,
    pack_target_bytes          INTEGER NOT NULL,
    pack_idle_secs             INTEGER NOT NULL,
    large_part_size_bytes      INTEGER NOT NULL,
    compact_dead_ratio         REAL NOT NULL,
    max_versions               INTEGER NOT NULL,
    version_retention_days     INTEGER NOT NULL,
    trash_retention_days       INTEGER NOT NULL,
    snapshot_keep_count        INTEGER NOT NULL,
    read_ahead_bytes           INTEGER NOT NULL,
    updated_at                 INTEGER NOT NULL
);

-- =========================================================================
-- LOCAL-ONLY TABLES (NEVER exported or overwritten by `.tm2db` snapshots)
-- No FK constraints reference catalog tables so snapshot swaps preserve all rows.
-- =========================================================================

CREATE TABLE IF NOT EXISTS local_node_state (
    node_id        TEXT PRIMARY KEY,
    sync_state     TEXT NOT NULL CHECK(sync_state IN ('synced', 'dirty', 'uploading', 'conflict', 'error')),
    hydrated_bytes INTEGER NOT NULL DEFAULT 0,
    pinned         INTEGER NOT NULL DEFAULT 0 CHECK(pinned IN (0, 1)),
    last_access_ns INTEGER NOT NULL DEFAULT 0,
    retry_count    INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT
);

CREATE INDEX IF NOT EXISTS idx_local_node_state_sync
    ON local_node_state(sync_state);

CREATE INDEX IF NOT EXISTS idx_local_node_state_lru
    ON local_node_state(last_access_ns ASC)
    WHERE sync_state = 'synced' AND pinned = 0 AND hydrated_bytes > 0;

CREATE TABLE IF NOT EXISTS accounts (
    account_id          TEXT PRIMARY KEY,
    role                TEXT NOT NULL CHECK(role IN ('primary', 'backup')),
    label               TEXT NOT NULL,
    phone_hint          TEXT,
    api_id              INTEGER NOT NULL,
    dpapi_api_hash      BLOB NOT NULL,
    dpapi_session       BLOB NOT NULL,
    channel_id          INTEGER NOT NULL,
    channel_access_hash INTEGER NOT NULL,
    channel_title       TEXT NOT NULL,
    enabled             INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    created_at          INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_single_primary
    ON accounts(role) WHERE role = 'primary';

CREATE TABLE IF NOT EXISTS local_config (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS upload_checkpoints (
    node_id      TEXT NOT NULL,
    content_hash BLOB NOT NULL CHECK(length(content_hash) = 32),
    part_index   INTEGER NOT NULL CHECK(part_index >= 0),
    blob_id      TEXT NOT NULL,
    tg_msg_id    INTEGER NOT NULL,
    plain_len    INTEGER NOT NULL,
    cipher_len   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (node_id, content_hash, part_index)
);

CREATE TABLE IF NOT EXISTS pending_packs (
    blob_id        TEXT PRIMARY KEY,
    local_path     TEXT NOT NULL,
    bytes_written  INTEGER NOT NULL DEFAULT 0,
    entry_count    INTEGER NOT NULL DEFAULT 0,
    sealed         INTEGER NOT NULL DEFAULT 0 CHECK(sealed IN (0, 1)),
    created_at     INTEGER NOT NULL,
    last_append_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_outbox (
    seq            INTEGER PRIMARY KEY AUTOINCREMENT,
    op_postcard    BLOB NOT NULL,
    created_at     INTEGER NOT NULL,
    flushed_msg_id INTEGER
);

CREATE INDEX IF NOT EXISTS idx_sync_outbox_pending
    ON sync_outbox(seq ASC) WHERE flushed_msg_id IS NULL;

CREATE TABLE IF NOT EXISTS sync_applied (
    tg_msg_id  INTEGER PRIMARY KEY,
    file_name  TEXT NOT NULL,
    device_id  TEXT NOT NULL,
    op_count   INTEGER NOT NULL,
    applied_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_conflicts (
    conflict_id           TEXT PRIMARY KEY,
    node_id               TEXT NOT NULL,
    file_name             TEXT NOT NULL,
    local_version_id      TEXT NOT NULL,
    remote_version_id     TEXT NOT NULL,
    remote_device_name    TEXT NOT NULL,
    conflict_copy_node_id TEXT,
    detected_at           INTEGER NOT NULL,
    resolution            TEXT NOT NULL CHECK(resolution IN ('unresolved', 'kept_both', 'kept_local', 'kept_remote'))
);

CREATE TABLE IF NOT EXISTS local_sync_pairs (
    pair_id             TEXT PRIMARY KEY,
    label               TEXT NOT NULL,
    local_path          TEXT NOT NULL,
    remote_root_node_id TEXT NOT NULL,
    remote_display_path TEXT NOT NULL,
    mode                TEXT NOT NULL CHECK(mode IN ('backup_one_way', 'bidirectional')),
    ignore_patterns_json TEXT NOT NULL,
    enabled             INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    last_scan_at        INTEGER,
    last_error          TEXT
);

CREATE TABLE IF NOT EXISTS local_sync_entries (
    pair_id         TEXT NOT NULL REFERENCES local_sync_pairs(pair_id) ON DELETE CASCADE,
    rel_path        TEXT NOT NULL,
    node_id         TEXT,
    size            INTEGER NOT NULL,
    mtime           INTEGER NOT NULL,
    remote_size     INTEGER NOT NULL DEFAULT 0,
    remote_mtime_ms INTEGER NOT NULL DEFAULT 0,
    content_hash    BLOB,
    synced_at       INTEGER NOT NULL,
    PRIMARY KEY (pair_id, rel_path)
);

CREATE TABLE IF NOT EXISTS pending_tg_deletes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id  TEXT NOT NULL,
    channel_id  INTEGER NOT NULL,
    tg_msg_id   INTEGER NOT NULL,
    queued_at   INTEGER NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_error  TEXT,
    UNIQUE(account_id, channel_id, tg_msg_id)
);
"#;

pub fn map_sql_err(err: rusqlite::Error) -> TmError {
    TmError::Database(err.to_string())
}

/// Applies required SQLite PRAGMAs for single-file WAL operation.
pub fn configure_connection(conn: &Connection) -> Result<()> {
    // busy_timeout MUST be set before journal_mode = WAL so concurrent opens wait instead of failing immediately.
    conn.execute_batch(
        "PRAGMA busy_timeout = 10000;
         PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -16000;",
    )
    .map_err(map_sql_err)
}

/// Runs idempotent schema migrations and seeds the root catalog node and default `vault_settings`.
pub fn run_migrations(conn: &mut Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version    INTEGER PRIMARY KEY,
             applied_at INTEGER NOT NULL
         );",
    )
    .map_err(map_sql_err)?;

    let v1_applied: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = 1)",
            [],
            |row| row.get(0),
        )
        .map_err(map_sql_err)?;

    if !v1_applied {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        tx.execute_batch(SCHEMA_V1_SQL).map_err(map_sql_err)?;
        seed_root_and_defaults(&tx)?;
        let now = unix_now_ms();
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (1, ?1)",
            [now],
        )
        .map_err(map_sql_err)?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (2, ?1)",
            [now],
        )
        .map_err(map_sql_err)?;
        tx.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (3, ?1)",
            [now],
        )
        .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
    } else {
        let v2_applied: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = 2)",
                [],
                |row| row.get(0),
            )
            .map_err(map_sql_err)?;
        let v3_applied: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = 3)",
                [],
                |row| row.get(0),
            )
            .map_err(map_sql_err)?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        if !v2_applied {
            apply_v2_migration(&tx)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (2, ?1)",
                [unix_now_ms()],
            )
            .map_err(map_sql_err)?;
        }
        if !v3_applied {
            apply_v3_migration(&tx)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, applied_at) VALUES (3, ?1)",
                [unix_now_ms()],
            )
            .map_err(map_sql_err)?;
        }
        // Ensure invariants even if database was restored or partially initialized.
        seed_root_and_defaults(&tx)?;
        tx.commit().map_err(map_sql_err)?;
    }

    Ok(())
}

fn apply_v2_migration(conn: &Connection) -> Result<()> {
    let mut has_remote_size = false;
    let mut has_remote_mtime_ms = false;
    {
        let mut stmt = conn
            .prepare("PRAGMA table_info(local_sync_entries)")
            .map_err(map_sql_err)?;
        let mut rows = stmt.query([]).map_err(map_sql_err)?;
        while let Some(row) = rows.next().map_err(map_sql_err)? {
            let name: String = row.get(1).map_err(map_sql_err)?;
            if name == "remote_size" {
                has_remote_size = true;
            } else if name == "remote_mtime_ms" {
                has_remote_mtime_ms = true;
            }
        }
    }
    let added_col = !has_remote_size || !has_remote_mtime_ms;
    if !has_remote_size {
        conn.execute(
            "ALTER TABLE local_sync_entries ADD COLUMN remote_size INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(map_sql_err)?;
    }
    if !has_remote_mtime_ms {
        conn.execute(
            "ALTER TABLE local_sync_entries ADD COLUMN remote_mtime_ms INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(map_sql_err)?;
    }
    if added_col {
        conn.execute(
            "UPDATE local_sync_entries
             SET remote_size = CASE WHEN remote_size = 0 THEN size ELSE remote_size END,
                 remote_mtime_ms = CASE WHEN remote_mtime_ms = 0 THEN mtime ELSE remote_mtime_ms END",
            [],
        )
        .map_err(map_sql_err)?;
    }
    conn.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_single_primary
             ON accounts(role) WHERE role = 'primary';",
    )
    .map_err(map_sql_err)?;
    Ok(())
}

fn apply_v3_migration(conn: &Connection) -> Result<()> {
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'blob_replicas')",
            [],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    if !has_table {
        return Ok(());
    }

    let mut has_channel_id = false;
    {
        let mut stmt = conn
            .prepare("PRAGMA table_info(blob_replicas)")
            .map_err(map_sql_err)?;
        let mut rows = stmt.query([]).map_err(map_sql_err)?;
        while let Some(row) = rows.next().map_err(map_sql_err)? {
            let name: String = row.get(1).map_err(map_sql_err)?;
            if name == "channel_id" {
                has_channel_id = true;
                break;
            }
        }
    }
    if !has_channel_id {
        conn.execute(
            "ALTER TABLE blob_replicas ADD COLUMN channel_id INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(map_sql_err)?;
    }

    let has_accounts: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'accounts')",
            [],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    if has_accounts {
        conn.execute(
            "UPDATE blob_replicas
             SET channel_id = COALESCE(
                 (SELECT a.channel_id FROM accounts a WHERE a.account_id = blob_replicas.account_id),
                 0
             )
             WHERE channel_id = 0",
            [],
        )
        .map_err(map_sql_err)?;
    }

    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_blob_replicas_channel ON blob_replicas(channel_id);",
    )
    .map_err(map_sql_err)?;
    Ok(())
}

pub fn seed_root_and_defaults(conn: &Connection) -> Result<()> {
    let now = unix_now_ms();
    let has_root: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM nodes WHERE parent_id IS NULL AND deleted_at IS NULL)",
            [],
            |row| row.get(0),
        )
        .map_err(map_sql_err)?;

    if !has_root {
        conn.execute(
            "INSERT OR IGNORE INTO nodes
             (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
             VALUES (?1, NULL, '', 1, NULL, ?2, ?2, NULL, NULL, 0)",
            (ROOT_NODE_ID.to_hyphenated(), now),
        )
        .map_err(map_sql_err)?;
    }

    let defaults = VaultSettings::default();
    conn.execute(
        "INSERT OR IGNORE INTO vault_settings
         (id, small_file_threshold_bytes, pack_target_bytes, pack_idle_secs, large_part_size_bytes,
          compact_dead_ratio, max_versions, version_retention_days, trash_retention_days,
          snapshot_keep_count, read_ahead_bytes, updated_at)
         VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        rusqlite::params![
            defaults.small_file_threshold_bytes as i64,
            defaults.pack_target_bytes as i64,
            defaults.pack_idle_secs as i64,
            defaults.large_part_size_bytes as i64,
            defaults.compact_dead_ratio,
            defaults.max_versions as i64,
            defaults.version_retention_days as i64,
            defaults.trash_retention_days as i64,
            defaults.snapshot_keep_count as i64,
            defaults.read_ahead_bytes as i64,
            now,
        ],
    )
    .map_err(map_sql_err)?;

    Ok(())
}

pub fn unix_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
