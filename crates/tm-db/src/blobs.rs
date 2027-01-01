//! Immutable blobs, pack space accounting, compaction relocation, orphan GC, and `pending_tg_deletes`.

use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use tm_core::{
    AccountId, Blob, BlobId, BlobKind, PendingTgDelete, Result, TmError, UploadCheckpoint,
    VersionExtent,
};

use crate::Database;
use crate::catalog::parse_id;
use crate::local::upsert_upload_checkpoint_conn;
use crate::schema::map_sql_err;
use crate::types::{OrphanPurgeResult, PackAccounting, PackCompactionMove};

pub(crate) fn row_to_blob(row: &Row<'_>) -> rusqlite::Result<Blob> {
    let blob_id_s: String = row.get(0)?;
    let kind_s: String = row.get(1)?;
    let tg_msg_id: i64 = row.get(2)?;
    let tg_file_id: i64 = row.get(3)?;
    let tg_access_hash: i64 = row.get(4)?;
    let tg_dc_id: i32 = row.get(5)?;
    let tg_file_ref: Vec<u8> = row.get(6)?;
    let cipher_size: i64 = row.get(7)?;
    let created_at: i64 = row.get(8)?;

    let kind = kind_s.parse::<BlobKind>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, e.to_string().into())
    })?;

    Ok(Blob {
        blob_id: parse_id(&blob_id_s, "blob_id")?,
        kind,
        tg_msg_id,
        tg_file_id,
        tg_access_hash,
        tg_dc_id,
        tg_file_ref,
        cipher_size: cipher_size.max(0) as u64,
        created_at,
    })
}

pub(crate) const BLOB_COLS: &str = "blob_id, kind, tg_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, cipher_size, created_at";

pub(crate) fn ensure_msg_not_pending_delete_conn(conn: &Connection, tg_msg_id: i64) -> Result<()> {
    if tg_msg_id <= 0 {
        return Ok(());
    }
    let queued: bool = conn
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM pending_tg_deletes d
                 JOIN accounts a ON a.account_id = d.account_id AND a.channel_id = d.channel_id
                 WHERE a.role = 'primary' AND d.tg_msg_id = ?1
             )",
            [tg_msg_id],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    if queued {
        return Err(TmError::Conflict(format!(
            "cannot reference or insert blob with tg_msg_id {tg_msg_id}: queued for deletion"
        )));
    }
    Ok(())
}

pub(crate) fn ensure_extents_not_pending_delete_conn(
    conn: &Connection,
    extents: &[VersionExtent],
) -> Result<()> {
    for ext in extents {
        let tg_msg_id: Option<i64> = conn
            .query_row(
                "SELECT tg_msg_id FROM blobs WHERE blob_id = ?1",
                [ext.blob_id.to_hyphenated()],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sql_err)?;
        if let Some(mid) = tg_msg_id
            && mid > 0
        {
            ensure_msg_not_pending_delete_conn(conn, mid)?;
        }
    }
    Ok(())
}

pub(crate) fn insert_blob_conn(conn: &Connection, blob: &Blob) -> Result<()> {
    ensure_msg_not_pending_delete_conn(conn, blob.tg_msg_id)?;
    // Never downgrade a committed blob (tg_msg_id > 0) back to staged (0/empty),
    // and never shrink cipher_size while staged.
    conn.execute(
        "INSERT INTO blobs
         (blob_id, kind, tg_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, cipher_size, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(blob_id) DO UPDATE SET
           tg_msg_id = CASE WHEN excluded.tg_msg_id > 0 THEN excluded.tg_msg_id ELSE blobs.tg_msg_id END,
           tg_file_id = CASE WHEN excluded.tg_msg_id > 0 THEN excluded.tg_file_id ELSE blobs.tg_file_id END,
           tg_access_hash = CASE WHEN excluded.tg_msg_id > 0 THEN excluded.tg_access_hash ELSE blobs.tg_access_hash END,
           tg_dc_id = CASE WHEN excluded.tg_msg_id > 0 THEN excluded.tg_dc_id ELSE blobs.tg_dc_id END,
           tg_file_ref = CASE WHEN excluded.tg_msg_id > 0 THEN excluded.tg_file_ref ELSE blobs.tg_file_ref END,
           cipher_size = CASE
               WHEN excluded.tg_msg_id > 0 THEN excluded.cipher_size
               ELSE MAX(blobs.cipher_size, excluded.cipher_size)
           END
         WHERE excluded.tg_msg_id > 0 OR blobs.tg_msg_id = 0",
        params![
            blob.blob_id.to_hyphenated(),
            blob.kind.as_str(),
            blob.tg_msg_id,
            blob.tg_file_id,
            blob.tg_access_hash,
            blob.tg_dc_id,
            blob.tg_file_ref.as_slice(),
            blob.cipher_size as i64,
            blob.created_at,
        ],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn mark_blob_uploaded_conn(
    conn: &Connection,
    blob_id: BlobId,
    tg_msg_id: i64,
    tg_file_id: i64,
    tg_access_hash: i64,
    tg_dc_id: i32,
    tg_file_ref: &[u8],
    cipher_size: u64,
) -> Result<()> {
    if tg_msg_id <= 0 {
        return Err(TmError::InvalidInput(format!(
            "mark_blob_uploaded requires tg_msg_id > 0, got {tg_msg_id}"
        )));
    }
    ensure_msg_not_pending_delete_conn(conn, tg_msg_id)?;
    let updated = conn
        .execute(
            "UPDATE blobs SET tg_msg_id = ?2, tg_file_id = ?3, tg_access_hash = ?4,
             tg_dc_id = ?5, tg_file_ref = ?6, cipher_size = ?7 WHERE blob_id = ?1",
            params![
                blob_id.to_hyphenated(),
                tg_msg_id,
                tg_file_id,
                tg_access_hash,
                tg_dc_id,
                tg_file_ref,
                cipher_size as i64,
            ],
        )
        .map_err(map_sql_err)?;
    if updated == 0 {
        return Err(TmError::NotFound(format!("blob {blob_id}")));
    }
    Ok(())
}

fn pack_accounting_conn(conn: &Connection, blob: Blob) -> Result<PackAccounting> {
    // Deduplicate identical (blob_offset, cipher_len) pairs so BLAKE3-deduped extents aren't double-counted.
    let (live_bytes, live_extent_count): (i64, i64) = conn
        .query_row(
            "SELECT COALESCE(SUM(cipher_len), 0), COUNT(*)
             FROM (SELECT DISTINCT blob_offset, cipher_len FROM version_extents WHERE blob_id = ?1)",
            [blob.blob_id.to_hyphenated()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(map_sql_err)?;
    let live = (live_bytes.max(0) as u64).min(blob.cipher_size);
    let dead = blob.cipher_size.saturating_sub(live);
    let dead_ratio = if blob.cipher_size == 0 {
        0.0
    } else {
        dead as f64 / blob.cipher_size as f64
    };
    Ok(PackAccounting {
        blob,
        live_bytes: live,
        dead_bytes: dead,
        dead_ratio,
        live_extent_count: live_extent_count.max(0) as u64,
    })
}

fn row_to_pending_delete(row: &Row<'_>) -> rusqlite::Result<PendingTgDelete> {
    let id: i64 = row.get(0)?;
    let acc_s: String = row.get(1)?;
    let channel_id: i64 = row.get(2)?;
    let tg_msg_id: i64 = row.get(3)?;
    let queued_at: i64 = row.get(4)?;
    let retry_count: i64 = row.get(5)?;
    let last_error: Option<String> = row.get(6)?;
    Ok(PendingTgDelete {
        id,
        account_id: parse_id(&acc_s, "account_id")?,
        channel_id,
        tg_msg_id,
        queued_at,
        retry_count: retry_count.max(0) as u32,
        last_error,
    })
}

impl Database {
    /// Registers or updates a staged (`tg_msg_id == 0`) or committed (`tg_msg_id > 0`) blob.
    pub fn upsert_blob(&self, blob: &Blob) -> Result<()> {
        let conn = self.lock()?;
        insert_blob_conn(&conn, blob)
    }

    /// Fetches a blob by ID.
    pub fn get_blob(&self, blob_id: BlobId) -> Result<Option<Blob>> {
        let conn = self.lock()?;
        conn.query_row(
            &format!("SELECT {BLOB_COLS} FROM blobs WHERE blob_id = ?1"),
            [blob_id.to_hyphenated()],
            row_to_blob,
        )
        .optional()
        .map_err(map_sql_err)
    }

    /// Lists all uploaded blobs (`tg_msg_id > 0`) ordered by `created_at ASC`.
    pub fn list_uploaded_blobs(&self) -> Result<Vec<Blob>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {BLOB_COLS} FROM blobs WHERE tg_msg_id > 0 ORDER BY created_at ASC"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_blob).map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Lists all `version_extents` referencing `blob_id` ordered by `blob_offset ASC`.
    pub fn list_extents_for_blob(&self, blob_id: BlobId) -> Result<Vec<tm_core::VersionExtent>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT version_id, seq, blob_id, blob_offset, cipher_len, plain_len
                 FROM version_extents WHERE blob_id = ?1 ORDER BY blob_offset ASC, version_id ASC",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([blob_id.to_hyphenated()], crate::catalog::row_to_extent)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Counts any `version_extents` whose referenced `blob_id` or `version_id` is missing.
    pub fn count_dangling_extents(&self) -> Result<u64> {
        let conn = self.lock()?;
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM version_extents ve
                 WHERE NOT EXISTS (SELECT 1 FROM blobs b WHERE b.blob_id = ve.blob_id)
                    OR NOT EXISTS (SELECT 1 FROM node_versions nv WHERE nv.version_id = ve.version_id)",
                [],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        Ok(count.max(0) as u64)
    }

    /// Updates a staged blob with its committed Telegram message coordinates after upload completes.
    #[allow(clippy::too_many_arguments)]
    pub fn mark_blob_uploaded(
        &self,
        blob_id: BlobId,
        tg_msg_id: i64,
        tg_file_id: i64,
        tg_access_hash: i64,
        tg_dc_id: i32,
        tg_file_ref: &[u8],
        cipher_size: u64,
    ) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        mark_blob_uploaded_conn(
            &tx,
            blob_id,
            tg_msg_id,
            tg_file_id,
            tg_access_hash,
            tg_dc_id,
            tg_file_ref,
            cipher_size,
        )?;
        tx.commit().map_err(map_sql_err)?;
        Ok(())
    }

    /// Atomically marks a staged pack blob as uploaded and removes its `pending_packs` row.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_uploaded_pack(
        &self,
        blob_id: BlobId,
        tg_msg_id: i64,
        tg_file_id: i64,
        tg_access_hash: i64,
        tg_dc_id: i32,
        tg_file_ref: &[u8],
        cipher_size: u64,
    ) -> Result<Blob> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        mark_blob_uploaded_conn(
            &tx,
            blob_id,
            tg_msg_id,
            tg_file_id,
            tg_access_hash,
            tg_dc_id,
            tg_file_ref,
            cipher_size,
        )?;
        tx.execute(
            "DELETE FROM pending_packs WHERE blob_id = ?1",
            [blob_id.to_hyphenated()],
        )
        .map_err(map_sql_err)?;
        let committed = tx
            .query_row(
                &format!("SELECT {BLOB_COLS} FROM blobs WHERE blob_id = ?1"),
                [blob_id.to_hyphenated()],
                row_to_blob,
            )
            .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(committed)
    }

    /// Atomically persists an uploaded large-file part blob and its `upload_checkpoints` row.
    pub fn commit_part_and_checkpoint(&self, blob: &Blob, cp: &UploadCheckpoint) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        insert_blob_conn(&tx, blob)?;
        upsert_upload_checkpoint_conn(&tx, cp)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(())
    }

    /// Refreshes a blob's Telegram `file_reference` after `FILE_REFERENCE_EXPIRED`.
    pub fn update_blob_file_ref(&self, blob_id: BlobId, tg_file_ref: &[u8]) -> Result<()> {
        let conn = self.lock()?;
        let updated = conn
            .execute(
                "UPDATE blobs SET tg_file_ref = ?2 WHERE blob_id = ?1",
                params![blob_id.to_hyphenated(), tg_file_ref],
            )
            .map_err(map_sql_err)?;
        if updated == 0 {
            return Err(TmError::NotFound(format!("blob {blob_id}")));
        }
        Ok(())
    }

    /// Computes deduplicated live-byte / dead-byte accounting for a single blob.
    pub fn pack_accounting(&self, blob_id: BlobId) -> Result<Option<PackAccounting>> {
        let conn = self.lock()?;
        let blob = conn
            .query_row(
                &format!("SELECT {BLOB_COLS} FROM blobs WHERE blob_id = ?1"),
                [blob_id.to_hyphenated()],
                row_to_blob,
            )
            .optional()
            .map_err(map_sql_err)?;
        match blob {
            Some(b) => Ok(Some(pack_accounting_conn(&conn, b)?)),
            None => Ok(None),
        }
    }

    /// Lists uploaded pack blobs whose dead ratio is `>= min_dead_ratio`, worst first.
    pub fn list_pack_accounting(&self, min_dead_ratio: f64) -> Result<Vec<PackAccounting>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {BLOB_COLS} FROM blobs WHERE kind = 'pack' AND tg_msg_id > 0"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_blob).map_err(map_sql_err)?;
        let mut blobs = Vec::new();
        for row in rows {
            blobs.push(row.map_err(map_sql_err)?);
        }
        let mut out = Vec::new();
        for blob in blobs {
            let acc = pack_accounting_conn(&conn, blob)?;
            if acc.dead_ratio >= min_dead_ratio {
                out.push(acc);
            }
        }
        out.sort_by(|a, b| {
            b.dead_ratio
                .partial_cmp(&a.dead_ratio)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok(out)
    }

    /// Atomically registers `new_blob`, relocates live extents from `old_blob_id` into `new_blob`,
    /// and optionally enqueues a `SyncOp::RelocatePackExtents` in the same transaction.
    pub fn relocate_pack_extents_with_op(
        &self,
        old_blob_id: BlobId,
        new_blob: &Blob,
        moves: &[PackCompactionMove],
        op: Option<(&tm_core::SyncOp, i64)>,
    ) -> Result<u64> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        insert_blob_conn(&tx, new_blob)?;

        let mut updated_total = 0u64;
        for mv in moves {
            let count = tx
                .execute(
                    "UPDATE version_extents
                     SET blob_id = ?3, blob_offset = ?4, cipher_len = ?5
                     WHERE blob_id = ?1 AND blob_offset = ?2",
                    params![
                        old_blob_id.to_hyphenated(),
                        mv.old_blob_offset as i64,
                        new_blob.blob_id.to_hyphenated(),
                        mv.new_blob_offset as i64,
                        mv.new_cipher_len as i64,
                    ],
                )
                .map_err(map_sql_err)?;
            updated_total += count as u64;
        }
        if let Some((sync_op, created_at)) = op {
            let payload = postcard::to_allocvec(sync_op)
                .map_err(|e| TmError::Serialization(format!("postcard SyncOp encode: {e}")))?;
            tx.execute(
                "INSERT INTO sync_outbox (op_postcard, created_at, flushed_msg_id) VALUES (?1, ?2, NULL)",
                params![payload.as_slice(), created_at],
            )
            .map_err(map_sql_err)?;
        }
        tx.commit().map_err(map_sql_err)?;
        Ok(updated_total)
    }

    /// Atomically registers `new_blob` and relocates live extents from `old_blob_id` into `new_blob`.
    ///
    /// After relocation completes, `old_blob_id` becomes orphaned if all live extents moved, and
    /// `purge_orphan_blobs_and_enqueue_deletes` will queue its Telegram deletion.
    pub fn relocate_pack_extents(
        &self,
        old_blob_id: BlobId,
        new_blob: &Blob,
        moves: &[PackCompactionMove],
    ) -> Result<u64> {
        self.relocate_pack_extents_with_op(old_blob_id, new_blob, moves, None)
    }

    /// Lists blobs with `tg_msg_id = 0` that have neither a `pending_packs` row nor any
    /// `blob_replicas` row (orphaned/corrupted staged blobs missed by `list_uploaded_blobs`).
    pub fn list_unbacked_staged_blobs(&self) -> Result<Vec<Blob>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {BLOB_COLS} FROM blobs b
                 WHERE b.tg_msg_id = 0
                   AND NOT EXISTS (SELECT 1 FROM pending_packs pp WHERE pp.blob_id = b.blob_id)
                   AND NOT EXISTS (
                       SELECT 1 FROM blob_replicas br
                       WHERE br.blob_id = b.blob_id AND br.replica_msg_id > 0
                   )
                 ORDER BY b.created_at ASC"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_blob).map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Deletes a single blob and its replica rows from local SQLite ONLY if it has zero
    /// references in `version_extents`, `pending_packs`, and `upload_checkpoints`.
    /// Does NOT enqueue `pending_tg_deletes` (used on peers after remote compaction/prune).
    pub fn delete_blob_if_unreferenced_local(&self, blob_id: BlobId) -> Result<bool> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let bid = blob_id.to_hyphenated();
        let still_referenced: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM version_extents WHERE blob_id = ?1)
                     OR EXISTS(SELECT 1 FROM pending_packs WHERE blob_id = ?1)
                     OR EXISTS(SELECT 1 FROM upload_checkpoints WHERE blob_id = ?1)",
                [&bid],
                |r| r.get(0),
            )
            .map_err(map_sql_err)?;
        if still_referenced {
            return Ok(false);
        }
        tx.execute("DELETE FROM blob_replicas WHERE blob_id = ?1", [&bid])
            .map_err(map_sql_err)?;
        let deleted = tx
            .execute("DELETE FROM blobs WHERE blob_id = ?1", [&bid])
            .map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(deleted > 0)
    }

    /// Finds blobs with zero references in `version_extents`, `pending_packs`, or `upload_checkpoints`.
    pub fn find_orphan_blobs(&self) -> Result<Vec<Blob>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {BLOB_COLS} FROM blobs b
                 WHERE NOT EXISTS (SELECT 1 FROM version_extents ve WHERE ve.blob_id = b.blob_id)
                   AND NOT EXISTS (SELECT 1 FROM pending_packs pp WHERE pp.blob_id = b.blob_id)
                   AND NOT EXISTS (SELECT 1 FROM upload_checkpoints uc WHERE uc.blob_id = b.blob_id)"
            ))
            .map_err(map_sql_err)?;
        let rows = stmt.query_map([], row_to_blob).map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Atomically deletes all zero-ref orphan blobs and enqueues remote deletes for primary and replica messages.
    pub fn purge_orphan_blobs_and_enqueue_deletes(&self, now_ms: i64) -> Result<OrphanPurgeResult> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;

        let primary_info: Option<(AccountId, i64)> = tx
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

        let orphans: Vec<Blob> = {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT {BLOB_COLS} FROM blobs b
                     WHERE NOT EXISTS (SELECT 1 FROM version_extents ve WHERE ve.blob_id = b.blob_id)
                       AND NOT EXISTS (SELECT 1 FROM pending_packs pp WHERE pp.blob_id = b.blob_id)
                       AND NOT EXISTS (SELECT 1 FROM upload_checkpoints uc WHERE uc.blob_id = b.blob_id)"
                ))
                .map_err(map_sql_err)?;
            let rows = stmt.query_map([], row_to_blob).map_err(map_sql_err)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_sql_err)?);
            }
            out
        };

        let mut queued = 0u64;
        let mut deleted = 0u64;
        let mut reclaimed = 0u64;

        for blob in &orphans {
            // Never drop an uploaded blob's tg_msg_id without a primary account row to queue deletion.
            if blob.tg_msg_id > 0 && primary_info.is_none() {
                continue;
            }
            let bid = blob.blob_id.to_hyphenated();
            if blob.tg_msg_id > 0
                && let Some((pid, ch_id)) = primary_info
            {
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO pending_tg_deletes (account_id, channel_id, tg_msg_id, queued_at)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![pid.to_hyphenated(), ch_id, blob.tg_msg_id, now_ms],
                    )
                    .map_err(map_sql_err)?;
                queued += inserted as u64;
            }

            let replicas: Vec<(AccountId, i64, i64)> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT DISTINCT a.account_id, a.channel_id, br.replica_msg_id
                         FROM blob_replicas br
                         JOIN accounts a
                           ON a.account_id = br.account_id
                           OR (br.channel_id != 0 AND a.channel_id = br.channel_id)
                         WHERE br.blob_id = ?1 AND br.replica_msg_id > 0",
                    )
                    .map_err(map_sql_err)?;
                let rows = stmt
                    .query_map([&bid], |r| {
                        let s: String = r.get(0)?;
                        let ch: i64 = r.get(1)?;
                        let mid: i64 = r.get(2)?;
                        Ok((parse_id(&s, "account_id")?, ch, mid))
                    })
                    .map_err(map_sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sql_err)?);
                }
                out
            };

            for (acc_id, ch_id, msg_id) in replicas {
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO pending_tg_deletes (account_id, channel_id, tg_msg_id, queued_at)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![acc_id.to_hyphenated(), ch_id, msg_id, now_ms],
                    )
                    .map_err(map_sql_err)?;
                queued += inserted as u64;
            }

            tx.execute("DELETE FROM blob_replicas WHERE blob_id = ?1", [&bid])
                .map_err(map_sql_err)?;
            tx.execute("DELETE FROM blobs WHERE blob_id = ?1", [&bid])
                .map_err(map_sql_err)?;
            deleted += 1;
            reclaimed += blob.cipher_size;
        }

        tx.commit().map_err(map_sql_err)?;
        Ok(OrphanPurgeResult {
            deleted_blobs: deleted,
            reclaimed_bytes: reclaimed,
            queued_tg_deletes: queued,
        })
    }

    /// Manually enqueues a Telegram message deletion (idempotent per `(account_id, channel_id, tg_msg_id)`).
    pub fn enqueue_tg_delete(
        &self,
        account_id: AccountId,
        channel_id: i64,
        tg_msg_id: i64,
        queued_at: i64,
    ) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT OR IGNORE INTO pending_tg_deletes (account_id, channel_id, tg_msg_id, queued_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![account_id.to_hyphenated(), channel_id, tg_msg_id, queued_at],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Lists queued Telegram deletions oldest first.
    pub fn list_pending_tg_deletes(&self, limit: usize) -> Result<Vec<PendingTgDelete>> {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(
                "SELECT id, account_id, channel_id, tg_msg_id, queued_at, retry_count, last_error
                 FROM pending_tg_deletes ORDER BY id ASC LIMIT ?1",
            )
            .map_err(map_sql_err)?;
        let rows = stmt
            .query_map([limit as i64], row_to_pending_delete)
            .map_err(map_sql_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_sql_err)?);
        }
        Ok(out)
    }

    /// Increments retry count and records the latest error on a pending Telegram delete.
    pub fn record_tg_delete_retry(&self, id: i64, error: &str) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE pending_tg_deletes SET retry_count = retry_count + 1, last_error = ?2 WHERE id = ?1",
            params![id, error],
        )
        .map_err(map_sql_err)?;
        Ok(())
    }

    /// Removes a completed Telegram delete entry from the queue.
    pub fn remove_pending_tg_delete(&self, id: i64) -> Result<()> {
        let conn = self.lock()?;
        conn.execute("DELETE FROM pending_tg_deletes WHERE id = ?1", [id])
            .map_err(map_sql_err)?;
        Ok(())
    }
}
