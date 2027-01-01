//! Machine-local tables repository (`local_node_state`, `accounts`, `local_config`,
//! `upload_checkpoints`, `pending_packs`, `sync_*`, `local_sync_*`, `vault_settings`, stats).

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use tm_core::{
    AccountId, AccountRecord, AccountRole, ConflictId, ConflictResolution, DeviceId, LocalConfig,
    LocalNodeState, NodeId, PACK_FILE_PREFIX, PendingPack, Result, SyncConflict, SyncFolderMode,
    SyncFolderPair, SyncOp, SyncPairId, SyncState, TM2B_HASH_SIZE, TmError, UploadCheckpoint,
    VaultSettings,
};

use crate::Database;
use crate::catalog::{parse_hash, parse_id, parse_opt_id};
use crate::replicas::remap_replicas_for_channel_conn;
use crate::schema::{map_sql_err, unix_now_ms};
use crate::types::{LocalSyncEntry, ROOT_NODE_ID, SyncAppliedRecord, SyncOutboxEntry, VaultStats};

const KEY_LOCAL_CONFIG: &str = "local_config";
const KEY_WATERMARK_MSG_ID: &str = "last_watermark_msg_id";
const KEY_LAMPORT_CLOCK: &str = "lamport_clock";

fn row_to_local_state(row: &Row<'_>) -> rusqlite::Result<LocalNodeState> {
    let nid_s: String = row.get(0)?;
    let state_s: String = row.get(1)?;
    let hydrated_bytes: i64 = row.get(2)?;
    let pinned: i64 = row.get(3)?;
    let last_access_ns: i64 = row.get(4)?;
    let retry_count: i64 = row.get(5)?;
    let last_error: Option<String> = row.get(6)?;

    let sync_state = state_s.parse::<SyncState>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, e.to_string().into())
    })?;
    Ok(LocalNodeState {
        node_id: parse_id(&nid_s, "node_id")?,
        sync_state,
        hydrated_bytes: hydrated_bytes.max(0) as u64,
        pinned: pinned != 0,
        last_access_ns,
        retry_count: retry_count.max(0) as u32,
        last_error,
    })
}

fn row_to_account(row: &Row<'_>) -> rusqlite::Result<AccountRecord> {
    let id_s: String = row.get(0)?;
    let role_s: String = row.get(1)?;
    let label: String = row.get(2)?;
    let phone_hint: Option<String> = row.get(3)?;
    let api_id: i32 = row.get(4)?;
    let dpapi_api_hash: Vec<u8> = row.get(5)?;
    let dpapi_session: Vec<u8> = row.get(6)?;
    let channel_id: i64 = row.get(7)?;
    let channel_access_hash: i64 = row.get(8)?;
    let channel_title: String = row.get(9)?;
    let enabled: i64 = row.get(10)?;
    let created_at: i64 = row.get(11)?;

    let role = role_s.parse::<AccountRole>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, e.to_string().into())
    })?;
    Ok(AccountRecord {
        account_id: parse_id(&id_s, "account_id")?,
        role,
        label,
        phone_hint,
        api_id,
        dpapi_api_hash,
        dpapi_session,
        channel_id,
        channel_access_hash,
        channel_title,
        enabled: enabled != 0,
        created_at,
    })
}

fn resolution_to_str(r: ConflictResolution) -> &'static str {
    match r {
        ConflictResolution::Unresolved => "unresolved",
        ConflictResolution::KeptBoth => "kept_both",
        ConflictResolution::KeptLocal => "kept_local",
        ConflictResolution::KeptRemote => "kept_remote",
    }
}

fn str_to_resolution(s: &str) -> rusqlite::Result<ConflictResolution> {
    match s {
        "unresolved" => Ok(ConflictResolution::Unresolved),
        "kept_both" => Ok(ConflictResolution::KeptBoth),
        "kept_local" => Ok(ConflictResolution::KeptLocal),
        "kept_remote" => Ok(ConflictResolution::KeptRemote),
        other => Err(rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("unknown conflict resolution '{other}'").into(),
        )),
    }
}

fn mode_to_str(m: SyncFolderMode) -> &'static str {
    match m {
        SyncFolderMode::BackupOneWay => "backup_one_way",
        SyncFolderMode::Bidirectional => "bidirectional",
    }
}

fn str_to_mode(s: &str) -> rusqlite::Result<SyncFolderMode> {
    match s {
        "backup_one_way" => Ok(SyncFolderMode::BackupOneWay),
        "bidirectional" => Ok(SyncFolderMode::Bidirectional),
        other => Err(rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("unknown sync folder mode '{other}'").into(),
        )),
    }
}

impl Database {
    // ---------------------------------------------------------------------
    // local_node_state
    // ---------------------------------------------------------------------

    /// Inserts or replaces local CfApi sync/hydration state for `node_id`.
    pub fn upsert_local_node_state(&self, state: &LocalNodeState) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_node_state
             (node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(node_id) DO UPDATE SET
               sync_state = excluded.sync_state,
               hydrated_bytes = excluded.hydrated_bytes,
               pinned = excluded.pinned,
               last_access_ns = excluded.last_access_ns,
               retry_count = excluded.retry_count,
               last_error = excluded.last_error",
            params![
                state.node_id.to_hyphenated(),
                state.sync_state.as_str(),
                state.hydrated_bytes as i64,
                i64::from(state.pinned),
                state.last_access_ns,
                state.retry_count as i64,
                &state.last_error,
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Reads local CfApi state for `node_id`.
    pub fn get_local_node_state(&self, node_id: NodeId) -> Result<Option<LocalNodeState>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error
             FROM local_node_state WHERE node_id = ?1",
            [node_id.to_hyphenated()],
            row_to_local_state,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Updates sync state and optional error/retry counter for `node_id` (creating row if absent).
    pub fn set_node_sync_state(
        &self,
        node_id: NodeId,
        sync_state: SyncState,
        last_error: Option<&str>,
    ) -> Result<()> {
        let conn = self.lock()?;
        let retry_inc = i64::from(sync_state == SyncState::Error);
        conn.execute(
            "INSERT INTO local_node_state (node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error)
             VALUES (?1, ?2, 0, 0, 0, ?3, ?4)
             ON CONFLICT(node_id) DO UPDATE SET
               sync_state = excluded.sync_state,
               retry_count = CASE WHEN excluded.sync_state = 'error' THEN local_node_state.retry_count + 1
                                  WHEN excluded.sync_state = 'synced' THEN 0
                                  ELSE local_node_state.retry_count END,
               last_error = excluded.last_error",
            params![node_id.to_hyphenated(), sync_state.as_str(), retry_inc, last_error],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Updates the `pinned` ("Always keep on this device") flag for `node_id`.
    pub fn set_node_pinned(&self, node_id: NodeId, pinned: bool) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_node_state (node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error)
             VALUES (?1, 'synced', 0, ?2, 0, 0, NULL)
             ON CONFLICT(node_id) DO UPDATE SET pinned = excluded.pinned",
            params![node_id.to_hyphenated(), i64::from(pinned)],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Records the physical hydrated sparse byte count and latest access timestamp in nanoseconds.
    pub fn record_node_hydration(
        &self,
        node_id: NodeId,
        hydrated_bytes: u64,
        last_access_ns: i64,
    ) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_node_state (node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error)
             VALUES (?1, 'synced', ?2, 0, ?3, 0, NULL)
             ON CONFLICT(node_id) DO UPDATE SET
               hydrated_bytes = excluded.hydrated_bytes,
               last_access_ns = excluded.last_access_ns",
            params![node_id.to_hyphenated(), hydrated_bytes as i64, last_access_ns],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Updates `hydrated_bytes` for `node_id` without modifying its LRU `last_access_ns`.
    pub fn set_node_hydrated_bytes(&self, node_id: NodeId, hydrated_bytes: u64) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_node_state (node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error)
             VALUES (?1, 'synced', ?2, 0, 0, 0, NULL)
             ON CONFLICT(node_id) DO UPDATE SET
               hydrated_bytes = excluded.hydrated_bytes",
            params![node_id.to_hyphenated(), hydrated_bytes as i64],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Lists nodes currently in a given `SyncState`.
    pub fn list_nodes_by_sync_state(&self, sync_state: SyncState) -> Result<Vec<LocalNodeState>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT node_id, sync_state, hydrated_bytes, pinned, last_access_ns, retry_count, last_error
                 FROM local_node_state WHERE sync_state = ?1",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([sync_state.as_str()], row_to_local_state)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Returns LRU dehydration candidates (`synced`, not `pinned`, `hydrated_bytes > 0`) for active
    /// files whose entire ancestor chain up to `ROOT_NODE_ID` is non-trashed.
    ///
    /// Pass `limit == 0` to return all matching candidates without a SQL `LIMIT`.
    pub fn list_lru_eviction_candidates(&self, limit: usize) -> Result<Vec<LocalNodeState>> {
        let conn = self.lock()?;
        let root_id = ROOT_NODE_ID.to_hyphenated();
        let base_sql = "WITH RECURSIVE active_nodes(node_id) AS (
                            SELECT node_id FROM nodes WHERE node_id = ?1 AND deleted_at IS NULL
                            UNION
                            SELECT n.node_id FROM nodes n
                            JOIN active_nodes a ON n.parent_id = a.node_id
                            WHERE n.deleted_at IS NULL
                        )
                        SELECT lns.node_id, lns.sync_state, lns.hydrated_bytes, lns.pinned,
                               lns.last_access_ns, lns.retry_count, lns.last_error
                        FROM local_node_state lns
                        JOIN nodes n ON n.node_id = lns.node_id AND n.is_dir = 0 AND n.deleted_at IS NULL
                        JOIN active_nodes an ON an.node_id = n.node_id
                        WHERE lns.sync_state = 'synced' AND lns.pinned = 0 AND lns.hydrated_bytes > 0
                        ORDER BY lns.last_access_ns ASC";
        let mut out = Vec::new();
        if limit == 0 {
            let mut stmt = conn.prepare(base_sql).map_err(map_sql_err)?;
            let rows = stmt
                .query_map([&root_id], row_to_local_state)
                .map_err(map_sql_err)?;
            for row in rows {
                out.push(row.map_err(map_sql_err)?);
            }
        } else {
            let sql = format!("{base_sql} LIMIT ?2");
            let mut stmt = conn.prepare(&sql).map_err(map_sql_err)?;
            let rows = stmt
                .query_map(params![&root_id, limit as i64], row_to_local_state)
                .map_err(map_sql_err)?;
            for row in rows {
                out.push(row.map_err(map_sql_err)?);
            }
        }
        Ok(out)
    }

    /// Deletes local state tracking for `node_id`.
    pub fn delete_local_node_state(&self, node_id: NodeId) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "DELETE FROM local_node_state WHERE node_id = ?1",
            [node_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Deletes `local_node_state` rows for every `NodeId` in `node_ids` in one transaction.
    pub fn delete_local_node_states_for_ids(&self, node_ids: &[NodeId]) -> Result<u64> {
        if node_ids.is_empty() {
            return Ok(0);
        }
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let mut deleted = 0u64;
        for id in node_ids {
            deleted += tx
                .execute(
                    "DELETE FROM local_node_state WHERE node_id = ?1",
                    [id.to_hyphenated()],
                )
                .map_err(map_sql_err)? as u64;
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(deleted)
    }

    // ---------------------------------------------------------------------
    // accounts (DPAPI secrets only)
    // ---------------------------------------------------------------------

    /// Inserts or updates a Telegram account record (secrets must already be DPAPI-encrypted).
    ///
    /// For Backup accounts with a configured `channel_id`, also remaps any imported `blob_replicas`
    /// rows matching that `channel_id` to this `account_id`.
    pub fn upsert_account(&self, account: &AccountRecord) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        tx.execute(
            "INSERT INTO accounts
             (account_id, role, label, phone_hint, api_id, dpapi_api_hash, dpapi_session,
              channel_id, channel_access_hash, channel_title, enabled, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(account_id) DO UPDATE SET
               role = excluded.role,
               label = excluded.label,
               phone_hint = excluded.phone_hint,
               api_id = excluded.api_id,
               dpapi_api_hash = excluded.dpapi_api_hash,
               dpapi_session = excluded.dpapi_session,
               channel_id = excluded.channel_id,
               channel_access_hash = excluded.channel_access_hash,
               channel_title = excluded.channel_title,
               enabled = excluded.enabled",
            params![
                account.account_id.to_hyphenated(),
                account.role.as_str(),
                &account.label,
                &account.phone_hint,
                account.api_id,
                account.dpapi_api_hash.as_slice(),
                account.dpapi_session.as_slice(),
                account.channel_id,
                account.channel_access_hash,
                &account.channel_title,
                i64::from(account.enabled),
                account.created_at,
            ],
        )
        .map_err(map_sql_err)?;
        if account.role == AccountRole::Backup && account.channel_id != 0 {
            remap_replicas_for_channel_conn(&tx, account.channel_id, account.account_id)?;
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(())
    }

    /// Fetches a configured account by ID.
    pub fn get_account(&self, account_id: AccountId) -> Result<Option<AccountRecord>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT account_id, role, label, phone_hint, api_id, dpapi_api_hash, dpapi_session,
                    channel_id, channel_access_hash, channel_title, enabled, created_at
             FROM accounts WHERE account_id = ?1",
            [account_id.to_hyphenated()],
            row_to_account,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Returns the active primary Telegram account, if configured.
    pub fn get_primary_account(&self) -> Result<Option<AccountRecord>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT account_id, role, label, phone_hint, api_id, dpapi_api_hash, dpapi_session,
                    channel_id, channel_access_hash, channel_title, enabled, created_at
             FROM accounts WHERE role = 'primary' LIMIT 1",
            [],
            row_to_account,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Lists all accounts ordered with `primary` first, then creation order.
    pub fn list_accounts(&self) -> Result<Vec<AccountRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT account_id, role, label, phone_hint, api_id, dpapi_api_hash, dpapi_session,
                        channel_id, channel_access_hash, channel_title, enabled, created_at
                 FROM accounts ORDER BY CASE role WHEN 'primary' THEN 0 ELSE 1 END, created_at ASC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_account).map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Deletes an account record along with its `blob_replicas` and `pending_tg_deletes` rows.
    pub fn delete_account(&self, account_id: AccountId) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let aid = account_id.to_hyphenated();
        tx.execute("DELETE FROM blob_replicas WHERE account_id = ?1", [&aid])
            .map_err(map_sql_err)?;
        tx.execute(
            "DELETE FROM pending_tg_deletes WHERE account_id = ?1",
            [&aid],
        )
        .map_err(map_sql_err)?;
        tx.execute("DELETE FROM accounts WHERE account_id = ?1", [&aid])
            .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(())
    }

    /// Updates only `dpapi_session` for `account_id`, never overwriting role, label, enabled, or channel.
    /// Returns `true` if a matching account row was updated.
    pub fn update_account_dpapi_session(
        &self,
        account_id: AccountId,
        dpapi_session: &[u8],
    ) -> Result<bool> {
        let conn = self.lock()?;
        let updated = conn
            .execute(
                "UPDATE accounts SET dpapi_session = ?2 WHERE account_id = ?1",
                params![account_id.to_hyphenated(), dpapi_session],
            )
            .map_err(map_sql_err)?;
        Ok(updated > 0)
    }

    // ---------------------------------------------------------------------
    // local_config & vault_settings
    // ---------------------------------------------------------------------

    /// Writes an arbitrary string value into the local-only `local_config` key-value table.
    pub fn set_local_kv(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_config (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Reads an arbitrary string value from `local_config`.
    pub fn get_local_kv(&self, key: &str) -> Result<Option<String>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT value FROM local_config WHERE key = ?1",
            [key],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Deletes a key from `local_config`.
    pub fn delete_local_kv(&self, key: &str) -> Result<()> {
        let conn = self.lock()?;
        conn.execute("DELETE FROM local_config WHERE key = ?1", [key])
            .map_err(map_sql_err)?;
        Ok(())
    }

    /// Persists `LocalConfig` JSON in the local-only `local_config` table.
    pub fn save_local_config(&self, config: &LocalConfig) -> Result<()> {
        let json = serde_json::to_string(config)
            .map_err(|e| TmError::Serialization(format!("serialize LocalConfig: {e}")))?;
        self.set_local_kv(KEY_LOCAL_CONFIG, &json)
    }

    /// Loads `LocalConfig` from `local_config`, returning `None` if not yet initialized.
    pub fn load_local_config(&self) -> Result<Option<LocalConfig>> {
        let Some(raw) = self.get_local_kv(KEY_LOCAL_CONFIG)? else {
            return Ok(None);
        };
        let cfg = serde_json::from_str(&raw)
            .map_err(|e| TmError::Serialization(format!("deserialize LocalConfig: {e}")))?;
        Ok(Some(cfg))
    }

    /// Persists the latest applied checkpoint snapshot watermark message ID.
    pub fn save_watermark_msg_id(&self, msg_id: i64) -> Result<()> {
        self.set_local_kv(KEY_WATERMARK_MSG_ID, &msg_id.to_string())
    }

    /// Loads the latest applied checkpoint snapshot watermark message ID (defaults to `0`).
    pub fn load_watermark_msg_id(&self) -> Result<i64> {
        let conn = self.lock()?;
        load_watermark_msg_id_conn(&conn)
    }

    /// Atomically increments and returns the local monotonic Lamport clock.
    pub fn next_lamport_clock(&self) -> Result<i64> {
        let conn = self.lock()?;
        let cur: i64 = conn
            .query_row(
                "SELECT value FROM local_config WHERE key = ?1",
                [KEY_LAMPORT_CLOCK],
                |r| {
                    let s: String = r.get(0)?;
                    Ok(s.parse::<i64>().unwrap_or(0))
                },
            )
            .optional()
            .map_err(map_sql_err)?
            .unwrap_or(0);
        let next = cur.saturating_add(1);
        conn.execute(
            "INSERT INTO local_config (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![KEY_LAMPORT_CLOCK, next.to_string()],
        )
        .map_err(map_sql_err)?;
        Ok(next)
    }

    /// Raises the local monotonic Lamport clock to `MAX(local, remote)` and returns the resulting value.
    pub fn observe_lamport_clock(&self, remote: i64) -> Result<i64> {
        let conn = self.lock()?;
        observe_lamport_clock_conn(&conn, remote)
    }

    /// Persists catalog `VaultSettings` (exported inside `.tm2db` snapshots).
    pub fn save_vault_settings(&self, settings: &VaultSettings) -> Result<()> {
        let conn = self.lock()?;
        save_vault_settings_conn(&conn, settings, unix_now_ms())
    }

    /// Loads catalog `VaultSettings`.
    pub fn load_vault_settings(&self) -> Result<VaultSettings> {
        let conn = self.lock()?;
        load_vault_settings_conn(&conn)
    }

    // ---------------------------------------------------------------------
    // upload_checkpoints
    // ---------------------------------------------------------------------

    /// Inserts or updates a resumable large-file part upload checkpoint.
    pub fn upsert_upload_checkpoint(&self, cp: &UploadCheckpoint) -> Result<()> {
        let conn = self.lock()?;
        upsert_upload_checkpoint_conn(&conn, cp)
    }

    /// Lists uploaded part checkpoints for `(node_id, content_hash)` ordered by `part_index ASC`.
    pub fn list_upload_checkpoints(
        &self,
        node_id: NodeId,
        content_hash: &[u8; TM2B_HASH_SIZE],
    ) -> Result<Vec<UploadCheckpoint>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT node_id, content_hash, part_index, blob_id, tg_msg_id, plain_len, cipher_len, updated_at
                 FROM upload_checkpoints WHERE node_id = ?1 AND content_hash = ?2
                 ORDER BY part_index ASC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map(
                params![node_id.to_hyphenated(), content_hash.as_slice()],
                |r| {
                    let nid_s: String = r.get(0)?;
                    let h: Vec<u8> = r.get(1)?;
                    let part_index: i64 = r.get(2)?;
                    let bid_s: String = r.get(3)?;
                    let tg_msg_id: i64 = r.get(4)?;
                    let plain_len: i64 = r.get(5)?;
                    let cipher_len: i64 = r.get(6)?;
                    let updated_at: i64 = r.get(7)?;
                    Ok(UploadCheckpoint {
                        node_id: parse_id(&nid_s, "node_id")?,
                        content_hash: parse_hash(h)?,
                        part_index: part_index.max(0) as u32,
                        blob_id: parse_id(&bid_s, "blob_id")?,
                        tg_msg_id,
                        plain_len: plain_len.max(0) as u64,
                        cipher_len: cipher_len.max(0) as u64,
                        updated_at,
                    })
                },
            )
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Clears upload checkpoints for `(node_id, content_hash)` once the file upload commits.
    pub fn clear_upload_checkpoints(
        &self,
        node_id: NodeId,
        content_hash: &[u8; TM2B_HASH_SIZE],
    ) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "DELETE FROM upload_checkpoints WHERE node_id = ?1 AND content_hash = ?2",
            params![node_id.to_hyphenated(), content_hash.as_slice()],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    // ---------------------------------------------------------------------
    // pending_packs
    // ---------------------------------------------------------------------

    /// Inserts or updates a staging pack file entry under `data_dir/packs/`.
    pub fn upsert_pending_pack(&self, pack: &PendingPack) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO pending_packs
             (blob_id, local_path, bytes_written, entry_count, sealed, created_at, last_append_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(blob_id) DO UPDATE SET
               local_path = excluded.local_path,
               bytes_written = excluded.bytes_written,
               entry_count = excluded.entry_count,
               sealed = excluded.sealed,
               last_append_at = excluded.last_append_at",
            params![
                pack.blob_id.to_hyphenated(),
                pack.local_path.to_string_lossy().as_ref(),
                pack.bytes_written as i64,
                pack.entry_count as i64,
                i64::from(pack.sealed),
                pack.created_at,
                pack.last_append_at,
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Fetches a pending pack entry by `blob_id`.
    pub fn get_pending_pack(&self, blob_id: tm_core::BlobId) -> Result<Option<PendingPack>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT blob_id, local_path, bytes_written, entry_count, sealed, created_at, last_append_at
             FROM pending_packs WHERE blob_id = ?1",
            [blob_id.to_hyphenated()],
            row_to_pending_pack,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Lists all pending packs ordered by `created_at ASC`.
    pub fn list_pending_packs(&self) -> Result<Vec<PendingPack>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT blob_id, local_path, bytes_written, entry_count, sealed, created_at, last_append_at
                 FROM pending_packs ORDER BY created_at ASC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([], row_to_pending_pack)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Marks a staging pack as sealed and ready for upload.
    pub fn seal_pending_pack(&self, blob_id: tm_core::BlobId) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE pending_packs SET sealed = 1 WHERE blob_id = ?1",
            [blob_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Removes a pending pack tracking row once uploaded (or cleaned as stale).
    pub fn delete_pending_pack(&self, blob_id: tm_core::BlobId) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "DELETE FROM pending_packs WHERE blob_id = ?1",
            [blob_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Rewrites every `pending_packs.local_path` to `new_packs_dir/<filename>` (used when
    /// relocating `data_dir` so staged packs remain attached to their migrated files).
    pub fn rewrite_pending_pack_paths(&self, new_packs_dir: &Path) -> Result<usize> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let packs: Vec<PendingPack> = {
            let mut stmt = tx
                .prepare(
                    "SELECT blob_id, local_path, bytes_written, entry_count, sealed, created_at, last_append_at
                     FROM pending_packs ORDER BY created_at ASC",
                )
                .map_err(map_sql_err)?;
            let rows = stmt
                .query_map([], row_to_pending_pack)
                .map_err(map_sql_err)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_sql_err)?);
            }
            out
        };

        let mut updated = 0usize;
        for pack in packs {
            let file_name = pack
                .local_path
                .file_name()
                .map(|n| n.to_os_string())
                .unwrap_or_else(|| {
                    std::ffi::OsString::from(format!("{PACK_FILE_PREFIX}{}.bin", pack.blob_id))
                });
            let new_path = new_packs_dir.join(file_name);
            if new_path != pack.local_path {
                tx.execute(
                    "UPDATE pending_packs SET local_path = ?2 WHERE blob_id = ?1",
                    params![
                        pack.blob_id.to_hyphenated(),
                        new_path.to_string_lossy().as_ref()
                    ],
                )
                .map_err(map_sql_err)?;
                updated += 1;
            }
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(updated)
    }

    // ---------------------------------------------------------------------
    // sync_outbox / sync_applied / sync_conflicts
    // ---------------------------------------------------------------------

    /// Appends a `SyncOp` (serialized via `postcard`) to `sync_outbox` and returns its `seq`.
    pub fn enqueue_sync_op(&self, op: &SyncOp, created_at: i64) -> Result<i64> {
        let payload = postcard::to_allocvec(op)
            .map_err(|e| TmError::Serialization(format!("postcard SyncOp encode: {e}")))?;
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO sync_outbox (op_postcard, created_at, flushed_msg_id) VALUES (?1, ?2, NULL)",
            params![payload.as_slice(), created_at],
        )
        .map_err(map_sql_err)?;
        Ok(conn.last_insert_rowid())
    }

    /// Lists pending (unflushed) outbox operations oldest first.
    pub fn list_pending_outbox(&self, limit: usize) -> Result<Vec<SyncOutboxEntry>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT seq, op_postcard, created_at, flushed_msg_id
                 FROM sync_outbox WHERE flushed_msg_id IS NULL ORDER BY seq ASC LIMIT ?1",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([limit as i64], |r| {
                let seq: i64 = r.get(0)?;
                let raw: Vec<u8> = r.get(1)?;
                let created_at: i64 = r.get(2)?;
                let flushed_msg_id: Option<i64> = r.get(3)?;
                let op: SyncOp = postcard::from_bytes(&raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        1,
                        rusqlite::types::Type::Blob,
                        format!("invalid SyncOp postcard: {e}").into(),
                    )
                })?;
                Ok(SyncOutboxEntry {
                    seq,
                    op,
                    created_at,
                    flushed_msg_id,
                })
            })
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Marks all unflushed outbox entries up to `max_seq` as uploaded in `tg_msg_id`.
    pub fn mark_outbox_flushed(&self, max_seq: i64, tg_msg_id: i64) -> Result<u64> {
        let conn = self.lock()?;
        let count = conn
            .execute(
                "UPDATE sync_outbox SET flushed_msg_id = ?2
                 WHERE flushed_msg_id IS NULL AND seq <= ?1",
                params![max_seq, tg_msg_id],
            )
            .map_err(map_sql_err)?;
        Ok(count as u64)
    }

    /// Deletes already-flushed outbox rows.
    pub fn delete_flushed_outbox(&self) -> Result<u64> {
        let conn = self.lock()?;
        let count = conn
            .execute("DELETE FROM sync_outbox WHERE flushed_msg_id IS NOT NULL", [])
            .map_err(map_sql_err)?;
        Ok(count as u64)
    }

    /// Records a remote OpLog message as applied (idempotent).
    pub fn record_sync_applied(
        &self,
        tg_msg_id: i64,
        file_name: &str,
        device_id: DeviceId,
        op_count: u32,
        applied_at: i64,
    ) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT OR IGNORE INTO sync_applied (tg_msg_id, file_name, device_id, op_count, applied_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                tg_msg_id,
                file_name,
                device_id.to_hyphenated(),
                op_count as i64,
                applied_at,
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Returns `true` if `tg_msg_id` has already been applied locally.
    pub fn is_sync_applied(&self, tg_msg_id: i64) -> Result<bool> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sync_applied WHERE tg_msg_id = ?1)",
            [tg_msg_id],
            |r| r.get(0),
        )
        .map_err(map_sql_err)
    }

    /// Removes `sync_applied` entries above `watermark_msg_id` so restoring a snapshot replays deltas.
    pub fn delete_sync_applied_above(&self, watermark_msg_id: i64) -> Result<u64> {
        let conn = self.lock()?;
        let deleted = conn
            .execute(
                "DELETE FROM sync_applied WHERE tg_msg_id > ?1",
                [watermark_msg_id],
            )
            .map_err(map_sql_err)?;
        Ok(deleted as u64)
    }

    /// Lists recently applied remote OpLog records.
    pub fn list_sync_applied(&self, limit: usize) -> Result<Vec<SyncAppliedRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT tg_msg_id, file_name, device_id, op_count, applied_at
                 FROM sync_applied ORDER BY tg_msg_id DESC LIMIT ?1",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([limit as i64], |r| {
                let tg_msg_id: i64 = r.get(0)?;
                let file_name: String = r.get(1)?;
                let dev_s: String = r.get(2)?;
                let op_count: i64 = r.get(3)?;
                let applied_at: i64 = r.get(4)?;
                Ok(SyncAppliedRecord {
                    tg_msg_id,
                    file_name,
                    device_id: parse_id(&dev_s, "device_id")?,
                    op_count: op_count.max(0) as u32,
                    applied_at,
                })
            })
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Inserts or updates a recorded multi-device sync conflict.
    pub fn upsert_sync_conflict(&self, c: &SyncConflict) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO sync_conflicts
             (conflict_id, node_id, file_name, local_version_id, remote_version_id,
              remote_device_name, conflict_copy_node_id, detected_at, resolution)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(conflict_id) DO UPDATE SET
               conflict_copy_node_id = excluded.conflict_copy_node_id,
               resolution = excluded.resolution",
            params![
                c.conflict_id.to_hyphenated(),
                c.node_id.to_hyphenated(),
                &c.file_name,
                c.local_version_id.to_hyphenated(),
                c.remote_version_id.to_hyphenated(),
                &c.remote_device_name,
                c.conflict_copy_node_id.map(|n| n.to_hyphenated()),
                c.detected_at,
                resolution_to_str(c.resolution),
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Lists recorded sync conflicts, optionally filtering to unresolved ones.
    pub fn list_sync_conflicts(&self, only_unresolved: bool) -> Result<Vec<SyncConflict>> {
        let conn = self.lock()?;
        let sql = if only_unresolved {
            "SELECT conflict_id, node_id, file_name, local_version_id, remote_version_id,
                    remote_device_name, conflict_copy_node_id, detected_at, resolution
             FROM sync_conflicts WHERE resolution = 'unresolved' ORDER BY detected_at DESC"
        } else {
            "SELECT conflict_id, node_id, file_name, local_version_id, remote_version_id,
                    remote_device_name, conflict_copy_node_id, detected_at, resolution
             FROM sync_conflicts ORDER BY detected_at DESC"
        };
        let mut stmt = conn.prepare(sql).map_err(map_sql_err)?;
        let rows = stmt
            .query_map([], |r| {
                let cid_s: String = r.get(0)?;
                let nid_s: String = r.get(1)?;
                let file_name: String = r.get(2)?;
                let lvid_s: String = r.get(3)?;
                let rvid_s: String = r.get(4)?;
                let remote_device_name: String = r.get(5)?;
                let copy_nid_s: Option<String> = r.get(6)?;
                let detected_at: i64 = r.get(7)?;
                let res_s: String = r.get(8)?;
                Ok(SyncConflict {
                    conflict_id: parse_id(&cid_s, "conflict_id")?,
                    node_id: parse_id(&nid_s, "node_id")?,
                    file_name,
                    local_version_id: parse_id(&lvid_s, "local_version_id")?,
                    remote_version_id: parse_id(&rvid_s, "remote_version_id")?,
                    remote_device_name,
                    conflict_copy_node_id: parse_opt_id(copy_nid_s, "conflict_copy_node_id")?,
                    detected_at,
                    resolution: str_to_resolution(&res_s)?,
                })
            })
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Updates a sync conflict's resolution state.
    pub fn resolve_sync_conflict(
        &self,
        conflict_id: ConflictId,
        resolution: ConflictResolution,
    ) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE sync_conflicts SET resolution = ?2 WHERE conflict_id = ?1",
            params![conflict_id.to_hyphenated(), resolution_to_str(resolution)],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    // ---------------------------------------------------------------------
    // local_sync_pairs / local_sync_entries
    // ---------------------------------------------------------------------

    /// Inserts or updates a Local Folder Sync pair configuration.
    pub fn upsert_local_sync_pair(&self, pair: &SyncFolderPair) -> Result<()> {
        let ignore_json = serde_json::to_string(&pair.ignore_patterns)
            .map_err(|e| TmError::Serialization(format!("serialize ignore patterns: {e}")))?;
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_sync_pairs
             (pair_id, label, local_path, remote_root_node_id, remote_display_path,
              mode, ignore_patterns_json, enabled, last_scan_at, last_error)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(pair_id) DO UPDATE SET
               label = excluded.label,
               local_path = excluded.local_path,
               remote_root_node_id = excluded.remote_root_node_id,
               remote_display_path = excluded.remote_display_path,
               mode = excluded.mode,
               ignore_patterns_json = excluded.ignore_patterns_json,
               enabled = excluded.enabled,
               last_scan_at = excluded.last_scan_at,
               last_error = excluded.last_error",
            params![
                pair.pair_id.to_hyphenated(),
                &pair.label,
                pair.local_path.to_string_lossy().as_ref(),
                pair.remote_root_node_id.to_hyphenated(),
                &pair.remote_display_path,
                mode_to_str(pair.mode),
                ignore_json,
                i64::from(pair.enabled),
                pair.last_scan_at,
                &pair.last_error,
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Fetches a Local Folder Sync pair by ID.
    pub fn get_local_sync_pair(&self, pair_id: SyncPairId) -> Result<Option<SyncFolderPair>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT pair_id, label, local_path, remote_root_node_id, remote_display_path,
                    mode, ignore_patterns_json, enabled, last_scan_at, last_error
             FROM local_sync_pairs WHERE pair_id = ?1",
            [pair_id.to_hyphenated()],
            row_to_sync_pair,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Lists all Local Folder Sync pairs.
    pub fn list_local_sync_pairs(&self) -> Result<Vec<SyncFolderPair>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT pair_id, label, local_path, remote_root_node_id, remote_display_path,
                        mode, ignore_patterns_json, enabled, last_scan_at, last_error
                 FROM local_sync_pairs ORDER BY label ASC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_sync_pair).map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Deletes a Local Folder Sync pair (cascades to its `local_sync_entries`).
    pub fn delete_local_sync_pair(&self, pair_id: SyncPairId) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "DELETE FROM local_sync_pairs WHERE pair_id = ?1",
            [pair_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Upserts a local folder sync baseline entry.
    pub fn upsert_local_sync_entry(&self, entry: &LocalSyncEntry) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO local_sync_entries
             (pair_id, rel_path, node_id, size, mtime, remote_size, remote_mtime_ms, content_hash, synced_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(pair_id, rel_path) DO UPDATE SET
               node_id = excluded.node_id,
               size = excluded.size,
               mtime = excluded.mtime,
               remote_size = excluded.remote_size,
               remote_mtime_ms = excluded.remote_mtime_ms,
               content_hash = excluded.content_hash,
               synced_at = excluded.synced_at",
            params![
                entry.pair_id.to_hyphenated(),
                &entry.rel_path,
                entry.node_id.map(|n| n.to_hyphenated()),
                entry.size as i64,
                entry.mtime,
                entry.remote_size as i64,
                entry.remote_mtime_ms,
                entry.content_hash.as_ref().map(|h| h.as_slice()),
                entry.synced_at,
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Fetches a baseline entry for `(pair_id, rel_path)`.
    pub fn get_local_sync_entry(
        &self,
        pair_id: SyncPairId,
        rel_path: &str,
    ) -> Result<Option<LocalSyncEntry>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT pair_id, rel_path, node_id, size, mtime, remote_size, remote_mtime_ms, content_hash, synced_at
             FROM local_sync_entries WHERE pair_id = ?1 AND rel_path = ?2",
            params![pair_id.to_hyphenated(), rel_path],
            row_to_local_sync_entry,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Lists all baseline entries for `pair_id`.
    pub fn list_local_sync_entries(&self, pair_id: SyncPairId) -> Result<Vec<LocalSyncEntry>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT pair_id, rel_path, node_id, size, mtime, remote_size, remote_mtime_ms, content_hash, synced_at
                 FROM local_sync_entries WHERE pair_id = ?1 ORDER BY rel_path ASC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([pair_id.to_hyphenated()], row_to_local_sync_entry)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Removes a baseline entry for `(pair_id, rel_path)`.
    pub fn delete_local_sync_entry(&self, pair_id: SyncPairId, rel_path: &str) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "DELETE FROM local_sync_entries WHERE pair_id = ?1 AND rel_path = ?2",
            params![pair_id.to_hyphenated(), rel_path],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    // ---------------------------------------------------------------------
    // aggregate stats
    // ---------------------------------------------------------------------

    /// Computes aggregate catalog, trash, cache, sync, and maintenance statistics in one lock hold.
    ///
    /// Uses a recursive active-ancestor CTE rooted at `ROOT_NODE_ID` so descendants of trashed
    /// directories are never counted as active files, active dirs, cached files, or pinned files.
    pub fn vault_stats(&self) -> Result<VaultStats> {
        let conn = self.lock()?;
        let root_id = ROOT_NODE_ID.to_hyphenated();
        let (total_files, logical_bytes): (i64, i64) = conn
            .query_row(
                "WITH RECURSIVE active_nodes(node_id) AS (
                     SELECT node_id FROM nodes WHERE node_id = ?1 AND deleted_at IS NULL
                     UNION
                     SELECT n.node_id FROM nodes n
                     JOIN active_nodes a ON n.parent_id = a.node_id
                     WHERE n.deleted_at IS NULL
                 )
                 SELECT COUNT(*), COALESCE(SUM(nv.plain_size), 0)
                 FROM nodes n
                 JOIN active_nodes an ON an.node_id = n.node_id
                 LEFT JOIN node_versions nv ON nv.version_id = n.current_version_id
                 WHERE n.is_dir = 0",
                [&root_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(map_sql_err)?;
        let total_dirs: i64 = conn
            .query_row(
                "WITH RECURSIVE active_nodes(node_id) AS (
                     SELECT node_id FROM nodes WHERE node_id = ?1 AND deleted_at IS NULL
                     UNION
                     SELECT n.node_id FROM nodes n
                     JOIN active_nodes a ON n.parent_id = a.node_id
                     WHERE n.deleted_at IS NULL
                 )
                 SELECT COUNT(*)
                 FROM nodes n
                 JOIN active_nodes an ON an.node_id = n.node_id
                 WHERE n.is_dir = 1 AND n.parent_id IS NOT NULL",
                [&root_id],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        let trash_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM nodes WHERE deleted_at IS NOT NULL", [], |r| r.get(0))
            .map_err(map_sql_err)?;
        let total_versions: i64 = conn
            .query_row("SELECT COUNT(*) FROM node_versions", [], |r| r.get(0))
            .map_err(map_sql_err)?;
        let (total_blobs, total_blob_bytes): (i64, i64) = conn
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(cipher_size), 0) FROM blobs",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(map_sql_err)?;
        let pending_packs: i64 = conn
            .query_row("SELECT COUNT(*) FROM pending_packs", [], |r| r.get(0))
            .map_err(map_sql_err)?;
        let unresolved_conflicts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_conflicts WHERE resolution = 'unresolved'",
                [],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        let pending_outbox_ops: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_outbox WHERE flushed_msg_id IS NULL",
                [],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        let pending_tg_deletes: i64 = conn
            .query_row("SELECT COUNT(*) FROM pending_tg_deletes", [], |r| r.get(0))
            .map_err(map_sql_err)?;
        let (pinned_files, pinned_bytes): (i64, i64) = conn
            .query_row(
                "WITH RECURSIVE active_nodes(node_id) AS (
                     SELECT node_id FROM nodes WHERE node_id = ?1 AND deleted_at IS NULL
                     UNION
                     SELECT n.node_id FROM nodes n
                     JOIN active_nodes a ON n.parent_id = a.node_id
                     WHERE n.deleted_at IS NULL
                 )
                 SELECT COUNT(*), COALESCE(SUM(lns.hydrated_bytes), 0)
                 FROM local_node_state lns
                 JOIN nodes n ON n.node_id = lns.node_id AND n.is_dir = 0 AND n.deleted_at IS NULL
                 JOIN active_nodes an ON an.node_id = n.node_id
                 WHERE lns.pinned = 1",
                [&root_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(map_sql_err)?;
        let (cached_files, hydrated_unpinned_bytes): (i64, i64) = conn
            .query_row(
                "WITH RECURSIVE active_nodes(node_id) AS (
                     SELECT node_id FROM nodes WHERE node_id = ?1 AND deleted_at IS NULL
                     UNION
                     SELECT n.node_id FROM nodes n
                     JOIN active_nodes a ON n.parent_id = a.node_id
                     WHERE n.deleted_at IS NULL
                 )
                 SELECT COUNT(*), COALESCE(SUM(lns.hydrated_bytes), 0)
                 FROM local_node_state lns
                 JOIN nodes n ON n.node_id = lns.node_id AND n.is_dir = 0 AND n.deleted_at IS NULL
                 JOIN active_nodes an ON an.node_id = n.node_id
                 WHERE lns.pinned = 0 AND lns.hydrated_bytes > 0",
                [&root_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(map_sql_err)?;

        let total_f = total_files.max(0) as u64;
        let pinned_f = pinned_files.max(0) as u64;
        let cached_f = cached_files.max(0) as u64;
        let cloud_only_files = total_f.saturating_sub(pinned_f.saturating_add(cached_f));

        Ok(VaultStats {
            total_files: total_f,
            total_dirs: total_dirs.max(0) as u64,
            logical_bytes: logical_bytes.max(0) as u64,
            trash_count: trash_count.max(0) as u64,
            total_versions: total_versions.max(0) as u64,
            total_blobs: total_blobs.max(0) as u64,
            total_blob_bytes: total_blob_bytes.max(0) as u64,
            pending_packs: pending_packs.max(0) as u64,
            unresolved_conflicts: unresolved_conflicts.max(0) as u64,
            pending_outbox_ops: pending_outbox_ops.max(0) as u64,
            pending_tg_deletes: pending_tg_deletes.max(0) as u64,
            cloud_only_files,
            cached_files: cached_f,
            pinned_files: pinned_f,
            hydrated_unpinned_bytes: hydrated_unpinned_bytes.max(0) as u64,
            pinned_bytes: pinned_bytes.max(0) as u64,
        })
    }
}

pub(crate) fn load_watermark_msg_id_conn(conn: &Connection) -> Result<i64> {
    Ok(conn
        .query_row(
            "SELECT value FROM local_config WHERE key = ?1",
            [KEY_WATERMARK_MSG_ID],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(map_sql_err)?
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0))
}

pub(crate) fn observe_lamport_clock_conn(conn: &Connection, remote: i64) -> Result<i64> {
    let cur: i64 = conn
        .query_row(
            "SELECT value FROM local_config WHERE key = ?1",
            [KEY_LAMPORT_CLOCK],
            |r| {
                let s: String = r.get(0)?;
                Ok(s.parse::<i64>().unwrap_or(0))
            },
        )
        .optional()
        .map_err(map_sql_err)?
        .unwrap_or(0);
    let updated = cur.max(remote);
    if updated > cur {
        conn.execute(
            "INSERT INTO local_config (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![KEY_LAMPORT_CLOCK, updated.to_string()],
        )
        .map_err(map_sql_err)?;
    }
    Ok(updated)
}

pub(crate) fn upsert_upload_checkpoint_conn(conn: &Connection, cp: &UploadCheckpoint) -> Result<()> {
    conn.execute(
        "INSERT INTO upload_checkpoints
         (node_id, content_hash, part_index, blob_id, tg_msg_id, plain_len, cipher_len, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(node_id, content_hash, part_index) DO UPDATE SET
           blob_id = excluded.blob_id,
           tg_msg_id = excluded.tg_msg_id,
           plain_len = excluded.plain_len,
           cipher_len = excluded.cipher_len,
           updated_at = excluded.updated_at",
        params![
            cp.node_id.to_hyphenated(),
            cp.content_hash.as_slice(),
            cp.part_index as i64,
            cp.blob_id.to_hyphenated(),
            cp.tg_msg_id,
            cp.plain_len as i64,
            cp.cipher_len as i64,
            cp.updated_at,
        ],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

pub(crate) fn save_vault_settings_conn(
    conn: &rusqlite::Connection,
    settings: &VaultSettings,
    updated_at: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO vault_settings
         (id, small_file_threshold_bytes, pack_target_bytes, pack_idle_secs, large_part_size_bytes,
          compact_dead_ratio, max_versions, version_retention_days, trash_retention_days,
          snapshot_keep_count, read_ahead_bytes, updated_at)
         VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(id) DO UPDATE SET
           small_file_threshold_bytes = excluded.small_file_threshold_bytes,
           pack_target_bytes = excluded.pack_target_bytes,
           pack_idle_secs = excluded.pack_idle_secs,
           large_part_size_bytes = excluded.large_part_size_bytes,
           compact_dead_ratio = excluded.compact_dead_ratio,
           max_versions = excluded.max_versions,
           version_retention_days = excluded.version_retention_days,
           trash_retention_days = excluded.trash_retention_days,
           snapshot_keep_count = excluded.snapshot_keep_count,
           read_ahead_bytes = excluded.read_ahead_bytes,
           updated_at = excluded.updated_at",
        params![
            settings.small_file_threshold_bytes as i64,
            settings.pack_target_bytes as i64,
            settings.pack_idle_secs as i64,
            settings.large_part_size_bytes as i64,
            settings.compact_dead_ratio,
            settings.max_versions as i64,
            settings.version_retention_days as i64,
            settings.trash_retention_days as i64,
            settings.snapshot_keep_count as i64,
            settings.read_ahead_bytes as i64,
            updated_at,
        ],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

pub(crate) fn load_vault_settings_conn(conn: &rusqlite::Connection) -> Result<VaultSettings> {
    let row = conn
        .query_row(
            "SELECT small_file_threshold_bytes, pack_target_bytes, pack_idle_secs, large_part_size_bytes,
                    compact_dead_ratio, max_versions, version_retention_days, trash_retention_days,
                    snapshot_keep_count, read_ahead_bytes
             FROM vault_settings WHERE id = 1",
            [],
            |r| {
                let sft: i64 = r.get(0)?;
                let pt: i64 = r.get(1)?;
                let pi: i64 = r.get(2)?;
                let lps: i64 = r.get(3)?;
                let cdr: f64 = r.get(4)?;
                let mv: i64 = r.get(5)?;
                let vrd: i64 = r.get(6)?;
                let trd: i64 = r.get(7)?;
                let skc: i64 = r.get(8)?;
                let rab: i64 = r.get(9)?;
                Ok(VaultSettings {
                    small_file_threshold_bytes: sft.max(0) as u64,
                    pack_target_bytes: pt.max(0) as u64,
                    pack_idle_secs: pi.max(0) as u64,
                    large_part_size_bytes: lps.max(0) as u64,
                    compact_dead_ratio: cdr,
                    max_versions: mv.max(0) as u32,
                    version_retention_days: vrd.max(0) as u32,
                    trash_retention_days: trd.max(0) as u32,
                    snapshot_keep_count: skc.max(0) as u32,
                    read_ahead_bytes: rab.max(0) as usize,
                })
            },
        )
        .optional()
        .map_err(map_sql_err)?;
    Ok(row.unwrap_or_default())
}

fn row_to_pending_pack(row: &Row<'_>) -> rusqlite::Result<PendingPack> {
    let bid_s: String = row.get(0)?;
    let path_s: String = row.get(1)?;
    let bytes_written: i64 = row.get(2)?;
    let entry_count: i64 = row.get(3)?;
    let sealed: i64 = row.get(4)?;
    let created_at: i64 = row.get(5)?;
    let last_append_at: i64 = row.get(6)?;
    Ok(PendingPack {
        blob_id: parse_id(&bid_s, "blob_id")?,
        local_path: PathBuf::from(path_s),
        bytes_written: bytes_written.max(0) as u64,
        entry_count: entry_count.max(0) as u32,
        sealed: sealed != 0,
        created_at,
        last_append_at,
    })
}

fn row_to_sync_pair(row: &Row<'_>) -> rusqlite::Result<SyncFolderPair> {
    let pid_s: String = row.get(0)?;
    let label: String = row.get(1)?;
    let local_path_s: String = row.get(2)?;
    let remote_root_s: String = row.get(3)?;
    let remote_display_path: String = row.get(4)?;
    let mode_s: String = row.get(5)?;
    let ignore_json: String = row.get(6)?;
    let enabled: i64 = row.get(7)?;
    let last_scan_at: Option<i64> = row.get(8)?;
    let last_error: Option<String> = row.get(9)?;
    let ignore_patterns: Vec<String> = serde_json::from_str(&ignore_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(
            6,
            rusqlite::types::Type::Text,
            format!("invalid ignore_patterns_json: {e}").into(),
        )
    })?;
    Ok(SyncFolderPair {
        pair_id: parse_id(&pid_s, "pair_id")?,
        label,
        local_path: PathBuf::from(local_path_s),
        remote_root_node_id: parse_id(&remote_root_s, "remote_root_node_id")?,
        remote_display_path,
        mode: str_to_mode(&mode_s)?,
        ignore_patterns,
        enabled: enabled != 0,
        last_scan_at,
        last_error,
    })
}

fn row_to_local_sync_entry(row: &Row<'_>) -> rusqlite::Result<LocalSyncEntry> {
    let pid_s: String = row.get(0)?;
    let rel_path: String = row.get(1)?;
    let nid_s: Option<String> = row.get(2)?;
    let size: i64 = row.get(3)?;
    let mtime: i64 = row.get(4)?;
    let remote_size: i64 = row.get(5)?;
    let remote_mtime_ms: i64 = row.get(6)?;
    let hash_opt: Option<Vec<u8>> = row.get(7)?;
    let synced_at: i64 = row.get(8)?;
    let content_hash = match hash_opt {
        Some(h) => Some(parse_hash(h)?),
        None => None,
    };
    Ok(LocalSyncEntry {
        pair_id: parse_id(&pid_s, "pair_id")?,
        rel_path,
        node_id: parse_opt_id(nid_s, "node_id")?,
        size: size.max(0) as u64,
        mtime,
        remote_size: remote_size.max(0) as u64,
        remote_mtime_ms,
        content_hash,
        synced_at,
    })
}
