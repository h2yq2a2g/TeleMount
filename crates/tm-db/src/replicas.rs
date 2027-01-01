//! Multi-account mirror replica CRUD, missing-replica discovery, and atomic primary promotion.

use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use tm_core::{AccountId, Blob, BlobId, BlobReplica, Result, TmError};

use crate::Database;
use crate::blobs::{BLOB_COLS, row_to_blob};
use crate::catalog::parse_id;
use crate::schema::map_sql_err;
use crate::types::{AccountReplicaCounts, BlobReplicaWithChannel, PromotionReport};

pub(crate) const KEY_SNAPSHOT_PRIMARY_CHANNEL_ID: &str = "snapshot.primary_channel_id";

pub(crate) fn row_to_replica(row: &Row<'_>) -> rusqlite::Result<BlobReplica> {
    let acc_s: String = row.get(0)?;
    let blob_s: String = row.get(1)?;
    let replica_msg_id: i64 = row.get(2)?;
    let tg_file_id: i64 = row.get(3)?;
    let tg_access_hash: i64 = row.get(4)?;
    let tg_dc_id: i32 = row.get(5)?;
    let tg_file_ref: Vec<u8> = row.get(6)?;

    Ok(BlobReplica {
        account_id: parse_id(&acc_s, "account_id")?,
        blob_id: parse_id(&blob_s, "blob_id")?,
        replica_msg_id,
        tg_file_id,
        tg_access_hash,
        tg_dc_id,
        tg_file_ref,
    })
}

pub(crate) fn row_to_replica_with_channel(row: &Row<'_>) -> rusqlite::Result<BlobReplicaWithChannel> {
    let replica = row_to_replica(row)?;
    let channel_id: i64 = row.get(7)?;
    Ok(BlobReplicaWithChannel {
        replica,
        channel_id,
    })
}

fn resolve_replica_channel_id_conn(
    conn: &Connection,
    account_id: AccountId,
    explicit_channel_id: i64,
) -> Result<i64> {
    if explicit_channel_id != 0 {
        return Ok(explicit_channel_id);
    }
    Ok(conn
        .query_row(
            "SELECT channel_id FROM accounts WHERE account_id = ?1",
            [account_id.to_hyphenated()],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .map_err(map_sql_err)?
        .unwrap_or(0))
}

fn synthetic_account_id_for_channel(channel_id: i64) -> AccountId {
    let bits = channel_id as u64;
    let hi = (bits >> 32) as u32;
    let lo = (bits & 0xFFFF_FFFF) as u32;
    let mid = ((hi ^ lo) & 0xFFFF) as u16;
    let s = format!("{hi:08x}-{mid:04x}-4c4a-8000-0000{lo:08x}");
    s.parse::<AccountId>().unwrap_or_else(|_| AccountId::nil())
}

pub(crate) fn remap_replicas_for_channel_conn(
    conn: &Connection,
    channel_id: i64,
    account_id: AccountId,
) -> Result<u64> {
    if channel_id == 0 {
        return Ok(0);
    }
    let target_aid = account_id.to_hyphenated();
    let rows: Vec<BlobReplicaWithChannel> = {
        let mut stmt = conn
            .prepare(
                "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash,
                        tg_dc_id, tg_file_ref, channel_id
                 FROM blob_replicas
                 WHERE channel_id = ?1 AND account_id != ?2",
            )
            .map_err(map_sql_err)?;
        let iter = stmt
            .query_map(params![channel_id, &target_aid], row_to_replica_with_channel)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in iter {
            out.push(row.map_err(map_sql_err)?);
        }
        out
    };

    let mut remapped = 0u64;
    for item in rows {
        let old_aid = item.replica.account_id.to_hyphenated();
        let bid = item.replica.blob_id.to_hyphenated();
        conn.execute(
            "INSERT INTO blob_replicas
             (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, channel_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(account_id, blob_id) DO UPDATE SET
               replica_msg_id = excluded.replica_msg_id,
               tg_file_id = excluded.tg_file_id,
               tg_access_hash = excluded.tg_access_hash,
               tg_dc_id = excluded.tg_dc_id,
               tg_file_ref = excluded.tg_file_ref,
               channel_id = excluded.channel_id",
            params![
                &target_aid,
                &bid,
                item.replica.replica_msg_id,
                item.replica.tg_file_id,
                item.replica.tg_access_hash,
                item.replica.tg_dc_id,
                item.replica.tg_file_ref.as_slice(),
                channel_id,
            ],
        )
        .map_err(map_sql_err)?;
        conn.execute(
            "DELETE FROM blob_replicas WHERE account_id = ?1 AND blob_id = ?2",
            params![&old_aid, &bid],
        )
        .map_err(map_sql_err)?;
        remapped += 1;
    }
    Ok(remapped)
}

pub(crate) fn promote_channel_replicas_as_primary_conn(
    conn: &Connection,
    channel_id: i64,
    old_primary_channel_id: i64,
) -> Result<u64> {
    if channel_id == 0 {
        return Ok(0);
    }

    let target_replicas: Vec<BlobReplicaWithChannel> = {
        let mut stmt = conn
            .prepare(
                "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash,
                        tg_dc_id, tg_file_ref, channel_id
                 FROM blob_replicas
                 WHERE channel_id = ?1 AND replica_msg_id > 0",
            )
            .map_err(map_sql_err)?;
        let iter = stmt
            .query_map([channel_id], row_to_replica_with_channel)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in iter {
            out.push(row.map_err(map_sql_err)?);
        }
        out
    };
    if target_replicas.is_empty() {
        return Ok(0);
    }

    // Determine the account_id + channel_id used to preserve old primary coordinates.
    let effective_old_ch = if old_primary_channel_id != 0 && old_primary_channel_id != channel_id {
        old_primary_channel_id
    } else {
        conn.query_row(
            "SELECT channel_id FROM accounts WHERE role = 'primary' AND channel_id != 0 AND channel_id != ?1 LIMIT 1",
            [channel_id],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .map_err(map_sql_err)?
        .unwrap_or(0)
    };
    let demoted_holder: Option<(AccountId, i64)> = if effective_old_ch != 0 {
        let local_aid: Option<AccountId> = conn
            .query_row(
                "SELECT account_id FROM accounts WHERE channel_id = ?1 LIMIT 1",
                [effective_old_ch],
                |r| {
                    let s: String = r.get(0)?;
                    parse_id(&s, "account_id")
                },
            )
            .optional()
            .map_err(map_sql_err)?;
        Some((
            local_aid.unwrap_or_else(|| synthetic_account_id_for_channel(effective_old_ch)),
            effective_old_ch,
        ))
    } else {
        None
    };

    let mut promoted_blob_ids = std::collections::HashSet::with_capacity(target_replicas.len());
    let mut swapped = 0u64;

    for item in &target_replicas {
        let rep = &item.replica;
        if !promoted_blob_ids.insert(rep.blob_id) {
            continue;
        }
        let bid = rep.blob_id.to_hyphenated();
        let old_blob: Option<(i64, i64, i64, i32, Vec<u8>)> = conn
            .query_row(
                "SELECT tg_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
                 FROM blobs WHERE blob_id = ?1",
                [&bid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()
            .map_err(map_sql_err)?;
        let Some((old_msg_id, old_file_id, old_access_hash, old_dc_id, old_file_ref)) = old_blob
        else {
            continue;
        };

        conn.execute(
            "UPDATE blobs
             SET tg_msg_id = ?2, tg_file_id = ?3, tg_access_hash = ?4, tg_dc_id = ?5, tg_file_ref = ?6
             WHERE blob_id = ?1",
            params![
                &bid,
                rep.replica_msg_id,
                rep.tg_file_id,
                rep.tg_access_hash,
                rep.tg_dc_id,
                rep.tg_file_ref.as_slice(),
            ],
        )
        .map_err(map_sql_err)?;

        if old_msg_id > 0
            && let Some((old_aid, old_ch)) = demoted_holder
        {
            conn.execute(
                "INSERT INTO blob_replicas
                 (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, channel_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(account_id, blob_id) DO UPDATE SET
                   replica_msg_id = excluded.replica_msg_id,
                   tg_file_id = excluded.tg_file_id,
                   tg_access_hash = excluded.tg_access_hash,
                   tg_dc_id = excluded.tg_dc_id,
                   tg_file_ref = excluded.tg_file_ref,
                   channel_id = excluded.channel_id",
                params![
                    old_aid.to_hyphenated(),
                    &bid,
                    old_msg_id,
                    old_file_id,
                    old_access_hash,
                    old_dc_id,
                    old_file_ref.as_slice(),
                    old_ch,
                ],
            )
            .map_err(map_sql_err)?;
        }

        conn.execute(
            "DELETE FROM blob_replicas WHERE channel_id = ?1 AND blob_id = ?2",
            params![channel_id, &bid],
        )
        .map_err(map_sql_err)?;

        swapped += 1;
    }

    // Any remaining live blobs lacking a replica on `channel_id` still point at the old primary
    // channel — move their coordinates into `blob_replicas` and clear `blobs.tg_msg_id` so the
    // new primary never fetches or deletes the wrong channel's message IDs.
    let unmirrored: Vec<(BlobId, i64, i64, i64, i32, Vec<u8>)> = {
        let mut stmt = conn
            .prepare(
                "SELECT blob_id, tg_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
                 FROM blobs WHERE tg_msg_id > 0",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([], |r| {
                let s: String = r.get(0)?;
                Ok((
                    parse_id::<BlobId>(&s, "blob_id")?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            let entry = row.map_err(map_sql_err)?;
            if !promoted_blob_ids.contains(&entry.0) {
                out.push(entry);
            }
        }
        out
    };

    for (blob_id, old_msg_id, old_file_id, old_access_hash, old_dc_id, old_file_ref) in unmirrored
    {
        let bid = blob_id.to_hyphenated();
        if let Some((old_aid, old_ch)) = demoted_holder {
            conn.execute(
                "INSERT INTO blob_replicas
                 (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, channel_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(account_id, blob_id) DO UPDATE SET
                   replica_msg_id = excluded.replica_msg_id,
                   tg_file_id = excluded.tg_file_id,
                   tg_access_hash = excluded.tg_access_hash,
                   tg_dc_id = excluded.tg_dc_id,
                   tg_file_ref = excluded.tg_file_ref,
                   channel_id = excluded.channel_id",
                params![
                    old_aid.to_hyphenated(),
                    &bid,
                    old_msg_id,
                    old_file_id,
                    old_access_hash,
                    old_dc_id,
                    old_file_ref.as_slice(),
                    old_ch,
                ],
            )
            .map_err(map_sql_err)?;
        }
        conn.execute(
            "UPDATE blobs SET tg_msg_id = 0, tg_file_id = 0, tg_access_hash = 0, tg_dc_id = 0, tg_file_ref = X''
             WHERE blob_id = ?1",
            [&bid],
        )
        .map_err(map_sql_err)?;
    }

    Ok(swapped)
}

impl Database {
    /// Inserts or updates a mirror replica pointer for `(account_id, blob_id)`, automatically
    /// populating `channel_id` from the matching local `accounts` row when available.
    pub fn upsert_blob_replica(&self, replica: &BlobReplica) -> Result<()> {
        self.upsert_blob_replica_with_channel(replica, 0)
    }

    /// Inserts or updates a mirror replica pointer for `(account_id, blob_id)` along with
    /// Telegram's stable `channel_id` hosting the replica (falling back to `accounts.channel_id`
    /// when `channel_id == 0`).
    pub fn upsert_blob_replica_with_channel(
        &self,
        replica: &BlobReplica,
        channel_id: i64,
    ) -> Result<()> {
        let conn = self.lock()?;
        let effective_ch = resolve_replica_channel_id_conn(&conn, replica.account_id, channel_id)?;
        conn.execute(
            "INSERT INTO blob_replicas
             (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, channel_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(account_id, blob_id) DO UPDATE SET
               replica_msg_id = excluded.replica_msg_id,
               tg_file_id = excluded.tg_file_id,
               tg_access_hash = excluded.tg_access_hash,
               tg_dc_id = excluded.tg_dc_id,
               tg_file_ref = excluded.tg_file_ref,
               channel_id = CASE WHEN excluded.channel_id != 0 THEN excluded.channel_id ELSE blob_replicas.channel_id END",
            params![
                replica.account_id.to_hyphenated(),
                replica.blob_id.to_hyphenated(),
                replica.replica_msg_id,
                replica.tg_file_id,
                replica.tg_access_hash,
                replica.tg_dc_id,
                replica.tg_file_ref.as_slice(),
                effective_ch,
            ],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Fetches a specific replica pointer for `(account_id, blob_id)`.
    pub fn get_blob_replica(
        &self,
        account_id: AccountId,
        blob_id: BlobId,
    ) -> Result<Option<BlobReplica>> {
        let conn = self.lock()?;
        conn.query_row(
            "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
             FROM blob_replicas WHERE account_id = ?1 AND blob_id = ?2",
            params![account_id.to_hyphenated(), blob_id.to_hyphenated()],
            row_to_replica,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Lists all mirror replicas available for `blob_id` (used for download failover).
    pub fn list_blob_replicas(&self, blob_id: BlobId) -> Result<Vec<BlobReplica>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
                 FROM blob_replicas WHERE blob_id = ?1",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([blob_id.to_hyphenated()], row_to_replica)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Lists all mirror replicas available for `blob_id` along with each replica's `channel_id`.
    pub fn list_blob_replicas_with_channel(
        &self,
        blob_id: BlobId,
    ) -> Result<Vec<BlobReplicaWithChannel>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash,
                        tg_dc_id, tg_file_ref, channel_id
                 FROM blob_replicas WHERE blob_id = ?1",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([blob_id.to_hyphenated()], row_to_replica_with_channel)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Rebinds every `blob_replicas` row tagged with `channel_id` to the local `account_id`
    /// (used after `.tm2db` restore or linking a Backup account on a fresh PC).
    pub fn remap_replicas_for_channel(
        &self,
        channel_id: i64,
        account_id: AccountId,
    ) -> Result<u64> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let remapped = remap_replicas_for_channel_conn(&tx, channel_id, account_id)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(remapped)
    }

    /// Atomically promotes all `blob_replicas` rows belonging to `channel_id` into primary `blobs`
    /// coordinates (preserving old primary coords as replicas and clearing unmirrored `blobs.tg_msg_id`).
    pub fn promote_channel_replicas_as_primary(&self, channel_id: i64) -> Result<u64> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let saved_old_ch: i64 = tx
            .query_row(
                "SELECT value FROM local_config WHERE key = ?1",
                [KEY_SNAPSHOT_PRIMARY_CHANNEL_ID],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(map_sql_err)?
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let swapped = promote_channel_replicas_as_primary_conn(&tx, channel_id, saved_old_ch)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(swapped)
    }

    /// Deletes a replica row for `(account_id, blob_id)`.
    pub fn delete_blob_replica(&self, account_id: AccountId, blob_id: BlobId) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "DELETE FROM blob_replicas WHERE account_id = ?1 AND blob_id = ?2",
            params![account_id.to_hyphenated(), blob_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Returns uploaded blobs (`tg_msg_id > 0`) that do not yet have a replica on `account_id`.
    pub fn find_missing_replicas(&self, account_id: AccountId, limit: usize) -> Result<Vec<Blob>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {BLOB_COLS} FROM blobs b
                 WHERE b.tg_msg_id > 0
                   AND NOT EXISTS (
                       SELECT 1 FROM blob_replicas br
                       WHERE br.account_id = ?1 AND br.blob_id = b.blob_id
                   )
                 ORDER BY b.created_at ASC
                 LIMIT ?2"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map(params![account_id.to_hyphenated(), limit as i64], row_to_blob)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Counts replicated vs pending uploaded blobs for `account_id`.
    pub fn count_account_replicas(&self, account_id: AccountId) -> Result<AccountReplicaCounts> {
        let conn = self.lock()?;
        let total_live_blobs: i64 = conn
            .query_row("SELECT COUNT(*) FROM blobs WHERE tg_msg_id > 0", [], |r| r.get(0))
            .map_err(map_sql_err)?;
        let replicated_blobs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM blob_replicas br
                 JOIN blobs b ON b.blob_id = br.blob_id
                 WHERE br.account_id = ?1 AND b.tg_msg_id > 0",
                [account_id.to_hyphenated()],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        let total = total_live_blobs.max(0) as u64;
        let rep = (replicated_blobs.max(0) as u64).min(total);
        Ok(AccountReplicaCounts {
            replicated_blobs: rep,
            pending_blobs: total.saturating_sub(rep),
            total_live_blobs: total,
        })
    }

    /// Counts blobs lacking primary coordinates (`tg_msg_id = 0`) that still live in `blob_replicas`.
    pub fn count_unlocated_blobs(&self) -> Result<u64> {
        let conn = self.lock()?;
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM blobs b
                 WHERE b.tg_msg_id = 0
                   AND EXISTS (SELECT 1 FROM blob_replicas br WHERE br.blob_id = b.blob_id)",
                [],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        Ok(count.max(0) as u64)
    }

    /// Atomically promotes a backup mirror account to `Primary`, rejecting partial replica coverage.
    pub fn promote_backup_to_primary(&self, account_id: AccountId) -> Result<PromotionReport> {
        self.promote_backup_to_primary_checked(account_id, false)
    }

    /// Atomically promotes a backup mirror account to `Primary`, swapping `blobs` and `blob_replicas`
    /// coordinates in a single transaction with zero data re-upload.
    ///
    /// When `allow_partial` is `false`, promotion fails with `Conflict` if any live blob lacks a
    /// replica on `account_id`. When `allow_partial` is `true`, unmirrored live blobs are moved
    /// into `blob_replicas` for the demoted primary and cleared (`tg_msg_id = 0`) on `blobs` so
    /// the new primary never reads, forwards, or deletes the wrong channel's message IDs.
    pub fn promote_backup_to_primary_checked(
        &self,
        account_id: AccountId,
        allow_partial: bool,
    ) -> Result<PromotionReport> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;

        let target_info: Option<(String, i64)> = tx
            .query_row(
                "SELECT role, channel_id FROM accounts WHERE account_id = ?1",
                [account_id.to_hyphenated()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(map_sql_err)?;

        let channel_id = match target_info {
            None => return Err(TmError::NotFound(format!("account {account_id}"))),
            Some((role, _)) if role == "primary" => {
                return Ok(PromotionReport {
                    promoted_account_id: account_id,
                    demoted_account_id: None,
                    swapped_blobs: 0,
                    unmirrored_blobs: 0,
                });
            }
            Some((role, ch_id)) if role == "backup" => ch_id,
            Some((other, _)) => {
                return Err(TmError::InvalidInput(format!(
                    "unexpected account role '{other}'"
                )));
            }
        };
        if channel_id == 0 {
            return Err(TmError::InvalidInput(format!(
                "cannot promote backup account {account_id}: channel_id is not configured"
            )));
        }

        let target_replicas: Vec<BlobReplica> = {
            let mut stmt = tx
                .prepare(
                    "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
                     FROM blob_replicas WHERE account_id = ?1",
                )
                .map_err(map_sql_err)?;
            let rows = stmt
                .query_map([account_id.to_hyphenated()], row_to_replica)
                .map_err(map_sql_err)?;
            let mut out = Vec::new();
            for row in rows {
                let rep = row.map_err(map_sql_err)?;
                if rep.replica_msg_id <= 0 {
                    return Err(TmError::InvalidFormat(format!(
                        "invalid replica_msg_id {} for blob {} on account {account_id}",
                        rep.replica_msg_id, rep.blob_id
                    )));
                }
                out.push(rep);
            }
            out
        };

        let unmirrored_blobs: Vec<(String, i64, i64, i64, i32, Vec<u8>)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT b.blob_id, b.tg_msg_id, b.tg_file_id, b.tg_access_hash, b.tg_dc_id, b.tg_file_ref
                     FROM blobs b
                     WHERE b.tg_msg_id > 0
                       AND NOT EXISTS (
                           SELECT 1 FROM blob_replicas br
                           WHERE br.account_id = ?1 AND br.blob_id = b.blob_id
                       )",
                )
                .map_err(map_sql_err)?;
            let rows = stmt
                .query_map([account_id.to_hyphenated()], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
                })
                .map_err(map_sql_err)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_sql_err)?);
            }
            out
        };

        let old_primary_info: Option<(AccountId, i64)> = tx
            .query_row(
                "SELECT account_id, channel_id FROM accounts WHERE role = 'primary' LIMIT 1",
                [],
                |r| {
                    let s: String = r.get(0)?;
                    let ch: i64 = r.get(1)?;
                    Ok((parse_id(&s, "account_id")?, ch))
                },
            )
            .optional()
            .map_err(map_sql_err)?;
        let old_primary = old_primary_info.map(|(id, _)| id);
        let old_primary_ch = old_primary_info.map(|(_, ch)| ch).unwrap_or(0);

        if !unmirrored_blobs.is_empty() && (!allow_partial || old_primary.is_none()) {
            return Err(TmError::Conflict(format!(
                "cannot promote backup account {account_id}: {} live blob(s) are not mirrored on it",
                unmirrored_blobs.len()
            )));
        }

        if let Some(old_id) = old_primary {
            tx.execute(
                "UPDATE accounts SET role = 'backup' WHERE account_id = ?1",
                [old_id.to_hyphenated()],
            )
            .map_err(map_sql_err)?;
        }
        tx.execute(
            "UPDATE accounts SET role = 'primary', enabled = 1 WHERE account_id = ?1",
            [account_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;

        let mut swapped = 0u64;
        for rep in &target_replicas {
            let bid = rep.blob_id.to_hyphenated();
            let old_blob: Option<(i64, i64, i64, i32, Vec<u8>)> = tx
                .query_row(
                    "SELECT tg_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
                     FROM blobs WHERE blob_id = ?1",
                    [&bid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()
                .map_err(map_sql_err)?;

            let Some((old_msg_id, old_file_id, old_access_hash, old_dc_id, old_file_ref)) = old_blob
            else {
                continue;
            };

            // Move backup replica coordinates into primary `blobs`.
            tx.execute(
                "UPDATE blobs SET tg_msg_id = ?2, tg_file_id = ?3, tg_access_hash = ?4, tg_dc_id = ?5, tg_file_ref = ?6
                 WHERE blob_id = ?1",
                params![
                    &bid,
                    rep.replica_msg_id,
                    rep.tg_file_id,
                    rep.tg_access_hash,
                    rep.tg_dc_id,
                    rep.tg_file_ref.as_slice(),
                ],
            )
            .map_err(map_sql_err)?;

            // Preserve old primary coordinates as a replica on the demoted account.
            if let Some(old_id) = old_primary
                && old_msg_id > 0
            {
                tx.execute(
                    "INSERT INTO blob_replicas
                     (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, channel_id)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(account_id, blob_id) DO UPDATE SET
                       replica_msg_id = excluded.replica_msg_id,
                       tg_file_id = excluded.tg_file_id,
                       tg_access_hash = excluded.tg_access_hash,
                       tg_dc_id = excluded.tg_dc_id,
                       tg_file_ref = excluded.tg_file_ref,
                       channel_id = CASE WHEN excluded.channel_id != 0 THEN excluded.channel_id ELSE blob_replicas.channel_id END",
                    params![
                        old_id.to_hyphenated(),
                        &bid,
                        old_msg_id,
                        old_file_id,
                        old_access_hash,
                        old_dc_id,
                        old_file_ref.as_slice(),
                        old_primary_ch,
                    ],
                )
                .map_err(map_sql_err)?;
            }

            tx.execute(
                "DELETE FROM blob_replicas WHERE account_id = ?1 AND blob_id = ?2",
                params![account_id.to_hyphenated(), &bid],
            )
            .map_err(map_sql_err)?;

            swapped += 1;
        }

        // For partial promotion, preserve unmirrored primary coords on the demoted account and
        // clear blobs.* so the new primary never forwards/deletes the old channel's msg_ids.
        let unmirrored_count = unmirrored_blobs.len() as u64;
        if let Some(old_id) = old_primary {
            for (bid, old_msg_id, old_file_id, old_access_hash, old_dc_id, old_file_ref) in
                &unmirrored_blobs
            {
                tx.execute(
                    "INSERT INTO blob_replicas
                     (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, channel_id)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(account_id, blob_id) DO UPDATE SET
                       replica_msg_id = excluded.replica_msg_id,
                       tg_file_id = excluded.tg_file_id,
                       tg_access_hash = excluded.tg_access_hash,
                       tg_dc_id = excluded.tg_dc_id,
                       tg_file_ref = excluded.tg_file_ref,
                       channel_id = CASE WHEN excluded.channel_id != 0 THEN excluded.channel_id ELSE blob_replicas.channel_id END",
                    params![
                        old_id.to_hyphenated(),
                        bid,
                        old_msg_id,
                        old_file_id,
                        old_access_hash,
                        old_dc_id,
                        old_file_ref.as_slice(),
                        old_primary_ch,
                    ],
                )
                .map_err(map_sql_err)?;
                tx.execute(
                    "UPDATE blobs SET tg_msg_id = 0, tg_file_id = 0, tg_access_hash = 0, tg_dc_id = 0, tg_file_ref = X''
                     WHERE blob_id = ?1",
                    [bid],
                )
                .map_err(map_sql_err)?;
            }
        }

        tx.commit().map_err(map_sql_err)?;
        Ok(PromotionReport {
            promoted_account_id: account_id,
            demoted_account_id: old_primary,
            swapped_blobs: swapped,
            unmirrored_blobs: unmirrored_count,
        })
    }
}
