//! Orphan GC, stale pack cleanup, remote delete queue flushing, and Vault Verifier.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tm_core::{
    AccountId, AccountRole, ActivityKind, OPLOG_FILE_PREFIX, OrphanReport, Result,
    SNAPSHOT_FILE_EXT, SNAPSHOT_FILE_PREFIX, TmError, VerifyReport,
};
use tm_db::Database;
use tm_tg::{ChannelRef, ListDocsFilter, TgPool};
use tracing::warn;

use crate::activity::ActivityLog;
use crate::packer::PackManager;
use crate::time_util::unix_now_ms;

/// Default safety grace window (10 minutes) before newly uploaded Telegram docs can be GC'd.
pub const DEFAULT_ORPHAN_GRACE_SECS: u64 = 600;

/// Maintenance worker for orphan scanning/cleanup, queued Telegram deletes, and integrity checks.
pub struct MaintenanceWorker {
    db: Arc<Database>,
    tg_pool: Arc<TgPool>,
    packer: Arc<PackManager>,
    activity: Arc<ActivityLog>,
    inflight_uploads: Arc<AtomicUsize>,
}

impl MaintenanceWorker {
    pub fn new(
        db: Arc<Database>,
        tg_pool: Arc<TgPool>,
        packer: Arc<PackManager>,
        activity: Arc<ActivityLog>,
        inflight_uploads: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            db,
            tg_pool,
            packer,
            activity,
            inflight_uploads,
        }
    }

    /// Non-destructively scans DB orphan blobs, stale disk pack files, and queued Telegram deletes.
    pub fn scan_orphans(&self) -> Result<OrphanReport> {
        let orphan_blobs = self.db.find_orphan_blobs()?;
        let orphan_blob_bytes: u64 = orphan_blobs.iter().map(|b| b.cipher_size).sum();
        let stale_packs = self.packer.find_stale_pack_files()?;
        let stale_pending_pack_bytes: u64 = stale_packs.iter().map(|(_, s)| *s).sum();
        let stats = self.db.vault_stats()?;

        Ok(OrphanReport {
            orphan_blobs: orphan_blobs.len() as u64,
            orphan_blob_bytes,
            unreferenced_versions: 0,
            stale_pending_packs: stale_packs.len() as u64,
            stale_pending_pack_bytes,
            queued_tg_deletes: stats.pending_tg_deletes,
            cleaned: false,
            scanned_at: unix_now_ms(),
        })
    }

    /// Cleans ref-count zero DB blobs, removes stale disk pack files, scans unreferenced `.bin`
    /// blobs on the primary channel (skipping `tm2-op-*`, `tm2-snap-*.tm2db`, and docs younger
    /// than `DEFAULT_ORPHAN_GRACE_SECS`), and flushes deletes.
    pub async fn clean_orphans(&self) -> Result<OrphanReport> {
        self.clean_orphans_inner(DEFAULT_ORPHAN_GRACE_SECS, true)
            .await
    }

    /// Cleans orphans with an explicit Telegram doc safety grace window in seconds.
    pub async fn clean_orphans_with_grace(&self, grace_secs: u64) -> Result<OrphanReport> {
        self.clean_orphans_inner(grace_secs, true).await
    }

    /// Cleans orphans with explicit grace window and toggle for scanning the remote channel.
    pub async fn clean_orphans_with_options(
        &self,
        grace_secs: u64,
        scan_remote_channel: bool,
    ) -> Result<OrphanReport> {
        self.clean_orphans_inner(grace_secs, scan_remote_channel)
            .await
    }

    pub(crate) async fn clean_orphans_inner(
        &self,
        grace_secs: u64,
        scan_remote_channel: bool,
    ) -> Result<OrphanReport> {
        let now_ms = unix_now_ms();
        let now_secs = now_ms / 1_000;
        let purge = self.db.purge_orphan_blobs_and_enqueue_deletes(now_ms)?;

        let stale_packs = self.packer.find_stale_pack_files()?;
        let mut stale_removed = 0u64;
        let mut stale_bytes = 0u64;
        for (path, size) in &stale_packs {
            match fs::remove_file(path) {
                Ok(()) => {
                    stale_removed += 1;
                    stale_bytes = stale_bytes.saturating_add(*size);
                }
                Err(err) => {
                    warn!(path = %path.display(), error = %err, "failed to remove stale pack file");
                }
            }
        }

        // Scan primary channel for orphaned `.bin` blobs only when explicitly enabled and
        // no uploads/compactions are active.
        let mut channel_orphans = 0u64;
        let mut channel_orphan_bytes = 0u64;
        if !scan_remote_channel {
            warn!("skipping remote Telegram orphan scan (scan_remote_channel = false)");
        } else if self.inflight_uploads.load(Ordering::Acquire) > 0 {
            warn!("skipping remote Telegram orphan scan while uploads or compaction are in flight");
        } else if let Some((primary_id, transport)) = self.tg_pool.primary()
            && let Some(acc) = self.db.get_account(primary_id)?
        {
            let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
            let known_ids: HashSet<i64> = self
                .db
                .list_uploaded_blobs()?
                .into_iter()
                .map(|b| b.tg_msg_id)
                .collect();
            let docs = transport
                .list_channel_docs(ch, &ListDocsFilter::default())
                .await?;
            // Re-check inflight uploads before queueing remote deletes.
            if self.inflight_uploads.load(Ordering::Acquire) == 0 {
                for doc in docs {
                    if doc.file_name.starts_with(OPLOG_FILE_PREFIX)
                        || (doc.file_name.starts_with(SNAPSHOT_FILE_PREFIX)
                            && doc.file_name.ends_with(SNAPSHOT_FILE_EXT))
                    {
                        continue;
                    }
                    if grace_secs > 0
                        && doc.date > 0
                        && (now_secs.saturating_sub(doc.date).max(0) as u64) < grace_secs
                    {
                        continue;
                    }
                    if doc.file_name.ends_with(".bin") && !known_ids.contains(&doc.msg_id) {
                        self.db
                            .enqueue_tg_delete(primary_id, acc.channel_id, doc.msg_id, now_ms)?;
                        channel_orphans += 1;
                        channel_orphan_bytes = channel_orphan_bytes.saturating_add(doc.size);
                    }
                }
            }
        }

        let _ = self.flush_pending_deletes().await?;
        let remaining_deletes = self.db.vault_stats()?.pending_tg_deletes;

        let report = OrphanReport {
            orphan_blobs: purge.deleted_blobs + channel_orphans,
            orphan_blob_bytes: purge.reclaimed_bytes.saturating_add(channel_orphan_bytes),
            unreferenced_versions: 0,
            stale_pending_packs: stale_removed,
            stale_pending_pack_bytes: stale_bytes,
            queued_tg_deletes: remaining_deletes,
            cleaned: true,
            scanned_at: now_ms,
        };
        self.activity.record(
            ActivityKind::Maintenance,
            format!("Cleaned {} orphan blob(s)", report.orphan_blobs),
            Some(format!("Removed {} stale pack file(s)", report.stale_pending_packs)),
            None,
        );
        Ok(report)
    }

    /// Drains queued Telegram message deletions in batches grouped by `(account_id, channel_id)`.
    pub async fn flush_pending_deletes(&self) -> Result<u64> {
        let pending = self.db.list_pending_tg_deletes(500)?;
        if pending.is_empty() {
            return Ok(0);
        }

        let mut grouped: HashMap<(AccountId, i64), Vec<(i64, i64)>> = HashMap::new();
        for row in pending {
            grouped
                .entry((row.account_id, row.channel_id))
                .or_default()
                .push((row.id, row.tg_msg_id));
        }

        let mut deleted_total = 0u64;
        for ((account_id, channel_id), items) in grouped {
            let Some(transport) = self.tg_pool.get(account_id) else {
                continue;
            };
            let Some(acc) = self.db.get_account(account_id)? else {
                continue;
            };
            if acc.channel_id != channel_id {
                continue;
            }
            let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
            let msg_ids: Vec<i64> = items.iter().map(|(_, mid)| *mid).collect();
            match transport.delete_messages(ch, &msg_ids).await {
                Ok(_) => {
                    for (row_id, _) in items {
                        self.db.remove_pending_tg_delete(row_id)?;
                        deleted_total += 1;
                    }
                }
                Err(err) => {
                    warn!(account_id = %account_id, error = %err, "pending Telegram delete batch failed");
                    for (row_id, _) in items {
                        let _ = self.db.record_tg_delete_retry(row_id, &err.to_string());
                    }
                }
            }
        }
        Ok(deleted_total)
    }

    /// Verifies catalog extent integrity, presence of every uploaded blob on Telegram,
    /// and mirror replica coverage for enabled backup accounts.
    pub async fn verify_vault(&self) -> Result<VerifyReport> {
        let Some((primary_id, transport)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);

        let uploaded_blobs = self.db.list_uploaded_blobs()?;
        let dangling_extents = self.db.count_dangling_extents()?;
        let docs = transport
            .list_channel_docs(ch, &ListDocsFilter::default())
            .await?;
        let remote_msg_sizes: HashMap<i64, u64> =
            docs.into_iter().map(|d| (d.msg_id, d.size)).collect();

        let mut missing_blobs = 0u64;
        let mut corrupt_blobs = 0u64;
        let mut issues = Vec::new();

        for blob in &uploaded_blobs {
            match remote_msg_sizes.get(&blob.tg_msg_id) {
                None => {
                    missing_blobs += 1;
                    issues.push(format!(
                        "missing blob {} (tg_msg_id={})",
                        blob.blob_id, blob.tg_msg_id
                    ));
                }
                Some(&remote_size) if remote_size != blob.cipher_size => {
                    corrupt_blobs += 1;
                    issues.push(format!(
                        "size mismatch for blob {} (expected {}, remote {})",
                        blob.blob_id, blob.cipher_size, remote_size
                    ));
                }
                Some(_) => {}
            }
        }

        let mut missing_replicas = 0u64;
        for backup in self.db.list_accounts()? {
            if backup.role == AccountRole::Backup && backup.enabled {
                let c = self.db.count_account_replicas(backup.account_id)?;
                if c.pending_blobs > 0 {
                    missing_replicas += c.pending_blobs;
                    issues.push(format!(
                        "backup '{}' missing {} replica(s)",
                        backup.label, c.pending_blobs
                    ));
                }
            }
        }

        if dangling_extents > 0 {
            issues.push(format!("found {dangling_extents} dangling version extent(s)"));
        }

        // Validate staged pending_packs referenced by local un-uploaded blobs.
        let pending_packs = self.db.list_pending_packs()?;
        let mut checked_staged = 0u64;
        for pack in pending_packs {
            checked_staged += 1;
            if !pack.local_path.exists() {
                missing_blobs += 1;
                issues.push(format!(
                    "missing staged pack file for blob {} at {}",
                    pack.blob_id,
                    pack.local_path.display()
                ));
                continue;
            }
            match fs::metadata(&pack.local_path) {
                Ok(meta) if meta.len() < pack.bytes_written => {
                    corrupt_blobs += 1;
                    issues.push(format!(
                        "truncated staged pack {} (expected >= {}, found {})",
                        pack.blob_id,
                        pack.bytes_written,
                        meta.len()
                    ));
                }
                Err(err) => {
                    corrupt_blobs += 1;
                    issues.push(format!(
                        "cannot stat staged pack {}: {err}",
                        pack.blob_id
                    ));
                }
                _ => {}
            }
        }

        // Report orphaned `tg_msg_id = 0` blobs lacking both `pending_packs` and `blob_replicas`.
        let unbacked_staged = self.db.list_unbacked_staged_blobs()?;
        let checked_unbacked = unbacked_staged.len() as u64;
        for blob in unbacked_staged {
            missing_blobs += 1;
            issues.push(format!(
                "missing backing for unuploaded blob {} (tg_msg_id=0, no pending pack or replica)",
                blob.blob_id
            ));
        }

        let ok = missing_blobs == 0 && corrupt_blobs == 0 && dangling_extents == 0;
        let report = VerifyReport {
            checked_blobs: uploaded_blobs.len() as u64 + checked_staged + checked_unbacked,
            missing_blobs,
            corrupt_blobs,
            missing_replicas,
            dangling_extents,
            ok,
            issues,
            verified_at: unix_now_ms(),
        };
        self.activity.record(
            ActivityKind::Maintenance,
            if ok {
                format!("Verified {} blob(s) OK", report.checked_blobs)
            } else {
                format!("Verify found issues on {} blob(s)", missing_blobs + corrupt_blobs)
            },
            if missing_replicas > 0 {
                Some(format!("{missing_replicas} pending replica(s)"))
            } else {
                None
            },
            None,
        );
        Ok(report)
    }
}
