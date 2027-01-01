//! Multi-Account Backup Mirroring worker (`forwardMessages(drop_author = true)` + Promote).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tm_core::{
    AccountId, AccountMirrorEntry, AccountRole, ActivityKind, Blob, BlobReplica,
    DEFAULT_MIRROR_BATCH_SIZE, MirrorStatus, Result, TmError,
};
use tm_db::{Database, PromotionReport};
use tm_tg::{ChannelRef, TgPool};
use tracing::{info, warn};

use crate::activity::ActivityLog;
use crate::time_util::unix_now_ms;

#[derive(Debug, Clone, Default)]
struct MirrorFailureState {
    failed_blobs: u64,
    last_error: Option<String>,
}

/// Summary of promoting a backup account to primary (surfacing any unmirrored blob count).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromoteOutcome {
    pub report: PromotionReport,
    pub pending_blobs_before_promote: u64,
}

/// Replicates uploaded blobs and `.tm2db` snapshots from the Primary channel to every enabled
/// Backup account's private channel using server-side `forwardMessages(drop_author = true)`.
pub struct MirrorWorker {
    db: Arc<Database>,
    tg_pool: Arc<TgPool>,
    activity: Arc<ActivityLog>,
    failures: Mutex<HashMap<AccountId, MirrorFailureState>>,
}

impl MirrorWorker {
    pub fn new(db: Arc<Database>, tg_pool: Arc<TgPool>, activity: Arc<ActivityLog>) -> Self {
        Self {
            db,
            tg_pool,
            activity,
            failures: Mutex::new(HashMap::new()),
        }
    }

    fn set_failure(&self, account_id: AccountId, failed_blobs: u64, last_error: Option<String>) {
        if let Ok(mut g) = self.failures.lock() {
            if failed_blobs == 0 && last_error.is_none() {
                g.remove(&account_id);
            } else {
                g.insert(
                    account_id,
                    MirrorFailureState {
                        failed_blobs,
                        last_error,
                    },
                );
            }
        }
    }

    /// Mirrors a single newly uploaded blob (e.g. a compacted pack) to all enabled Backup channels.
    /// Returns `true` only if every enabled Backup account now holds a verified replica.
    pub async fn mirror_single_blob(&self, blob: &Blob) -> Result<bool> {
        let backups: Vec<_> = self
            .db
            .list_accounts()?
            .into_iter()
            .filter(|a| a.role == AccountRole::Backup && a.enabled)
            .collect();
        if backups.is_empty() {
            return Ok(true);
        }
        let Some((primary_id, primary_transport)) = self.tg_pool.primary() else {
            return Ok(false);
        };
        let Some(primary_acc) = self.db.get_account(primary_id)? else {
            return Ok(false);
        };
        let primary_ch = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);

        let mut all_ok = true;
        for backup in backups {
            if backup.channel_id == 0 {
                all_ok = false;
                self.set_failure(
                    backup.account_id,
                    1,
                    Some("backup channel is not configured".to_string()),
                );
                continue;
            }
            let backup_ch = ChannelRef::new(backup.channel_id, backup.channel_access_hash);
            match primary_transport
                .forward_copy_batch(primary_ch, backup_ch, &[blob.tg_msg_id])
                .await
            {
                Ok(forwarded) => {
                    if let Some(doc) = forwarded.get(&blob.tg_msg_id) {
                        self.db.upsert_blob_replica(&BlobReplica {
                            account_id: backup.account_id,
                            blob_id: blob.blob_id,
                            replica_msg_id: doc.msg_id,
                            tg_file_id: doc.file_id,
                            tg_access_hash: doc.access_hash,
                            tg_dc_id: doc.dc_id,
                            tg_file_ref: doc.file_ref.clone(),
                        })?;
                    } else {
                        all_ok = false;
                        warn!(
                            backup_id = %backup.account_id,
                            blob_id = %blob.blob_id,
                            msg_id = blob.tg_msg_id,
                            "mirror forward omitted compacted blob"
                        );
                        self.set_failure(
                            backup.account_id,
                            1,
                            Some(format!("forward omitted blob {}", blob.blob_id)),
                        );
                    }
                }
                Err(err) => {
                    all_ok = false;
                    warn!(
                        backup_id = %backup.account_id,
                        blob_id = %blob.blob_id,
                        error = %err,
                        "failed to mirror compacted blob before old pack delete"
                    );
                    self.set_failure(backup.account_id, 1, Some(err.to_string()));
                }
            }
        }
        Ok(all_ok)
    }

    /// Replicates all missing live blobs to every enabled Backup account in batches of 50.
    /// Returns the total number of new `blob_replicas` committed.
    pub async fn sync_all_mirrors(&self) -> Result<u64> {
        let Some((primary_id, primary_transport)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let primary_acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        let primary_ch = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);

        let accounts = self.db.list_accounts()?;
        let mut total_replicated = 0u64;

        for backup in accounts {
            if backup.role != AccountRole::Backup || !backup.enabled {
                continue;
            }
            if backup.channel_id == 0 {
                continue;
            }
            let backup_ch = ChannelRef::new(backup.channel_id, backup.channel_access_hash);
            let missing = self.db.find_missing_replicas(backup.account_id, 500)?;
            if missing.is_empty() {
                continue;
            }

            let mut replicated_for_acc = 0u64;
            let mut failed_for_acc = 0u64;
            let mut last_err_for_acc: Option<String> = None;
            for chunk in missing.chunks(DEFAULT_MIRROR_BATCH_SIZE) {
                let msg_ids: Vec<i64> = chunk.iter().map(|b| b.tg_msg_id).collect();
                match primary_transport
                    .forward_copy_batch(primary_ch, backup_ch, &msg_ids)
                    .await
                {
                    Ok(forwarded) => {
                        for blob in chunk {
                            if let Some(doc) = forwarded.get(&blob.tg_msg_id) {
                                let replica = BlobReplica {
                                    account_id: backup.account_id,
                                    blob_id: blob.blob_id,
                                    replica_msg_id: doc.msg_id,
                                    tg_file_id: doc.file_id,
                                    tg_access_hash: doc.access_hash,
                                    tg_dc_id: doc.dc_id,
                                    tg_file_ref: doc.file_ref.clone(),
                                };
                                self.db.upsert_blob_replica(&replica)?;
                                replicated_for_acc += 1;
                            } else {
                                failed_for_acc += 1;
                                let msg = format!(
                                    "forward omitted blob {} (tg_msg_id={})",
                                    blob.blob_id, blob.tg_msg_id
                                );
                                warn!(backup_id = %backup.account_id, blob_id = %blob.blob_id, msg_id = blob.tg_msg_id, "mirror forward omitted blob");
                                last_err_for_acc = Some(msg);
                            }
                        }
                    }
                    Err(err) => {
                        failed_for_acc += chunk.len() as u64;
                        last_err_for_acc = Some(err.to_string());
                        warn!(backup_id = %backup.account_id, error = %err, "mirror batch forward failed");
                        self.activity.record(
                            ActivityKind::Error,
                            format!("Mirror failed for {}", backup.label),
                            Some(err.to_string()),
                            None,
                        );
                        break;
                    }
                }
            }
            self.set_failure(backup.account_id, failed_for_acc, last_err_for_acc);

            if replicated_for_acc > 0 {
                let _ = self.db.set_local_kv(
                    &format!("mirror.last_at.{}", backup.account_id),
                    &unix_now_ms().to_string(),
                );
                total_replicated += replicated_for_acc;
                info!(backup_id = %backup.account_id, count = replicated_for_acc, "mirrored blobs to backup");
                self.activity.record(
                    ActivityKind::Mirror,
                    format!("Mirrored {replicated_for_acc} blob(s) to {}", backup.label),
                    None,
                    None,
                );
            }
        }

        Ok(total_replicated)
    }

    /// Server-side forwards a `.tm2db` snapshot message ID to all enabled Backup channels.
    pub async fn mirror_snapshot_msg(&self, snapshot_msg_id: i64) -> Result<u64> {
        let Some((primary_id, primary_transport)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let primary_acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        let primary_ch = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);

        let mut forwarded_count = 0u64;
        for backup in self.db.list_accounts()? {
            if backup.role != AccountRole::Backup || !backup.enabled || backup.channel_id == 0 {
                continue;
            }
            let backup_ch = ChannelRef::new(backup.channel_id, backup.channel_access_hash);
            match primary_transport
                .forward_copy_batch(primary_ch, backup_ch, &[snapshot_msg_id])
                .await
            {
                Ok(forwarded) if forwarded.contains_key(&snapshot_msg_id) => {
                    forwarded_count += 1;
                }
                Ok(_) => {
                    let msg = format!("snapshot mirror omitted msg_id={snapshot_msg_id}");
                    warn!(backup_id = %backup.account_id, msg_id = snapshot_msg_id, "{msg}");
                    self.set_failure(backup.account_id, 1, Some(msg));
                }
                Err(err) => {
                    warn!(backup_id = %backup.account_id, msg_id = snapshot_msg_id, error = %err, "failed to mirror snapshot");
                    self.set_failure(backup.account_id, 1, Some(err.to_string()));
                }
            }
        }
        Ok(forwarded_count)
    }

    /// Returns live mirroring progress and replica coverage for all configured accounts.
    pub fn mirror_status(&self) -> Result<MirrorStatus> {
        let accounts = self.db.list_accounts()?;
        let primary_account_id = accounts
            .iter()
            .find(|a| a.role == AccountRole::Primary)
            .map(|a| a.account_id);
        let total_live_blobs = self.db.list_uploaded_blobs()?.len() as u64;
        let unlocated_blobs = self.db.count_unlocated_blobs()?;
        let failure_map = self
            .failures
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();

        let mut entries = Vec::with_capacity(accounts.len());
        for acc in accounts {
            let (replicated_blobs, pending_blobs) = if acc.role == AccountRole::Primary {
                (total_live_blobs, unlocated_blobs)
            } else {
                let c = self.db.count_account_replicas(acc.account_id)?;
                (c.replicated_blobs, c.pending_blobs)
            };
            let fail = failure_map.get(&acc.account_id);
            let last_mirrored_at = self
                .db
                .get_local_kv(&format!("mirror.last_at.{}", acc.account_id))?
                .and_then(|s| s.parse::<i64>().ok());
            entries.push(AccountMirrorEntry {
                account_id: acc.account_id,
                label: acc.label,
                role: acc.role,
                channel_title: acc.channel_title,
                enabled: acc.enabled,
                replicated_blobs,
                pending_blobs,
                failed_blobs: fail.map(|f| f.failed_blobs).unwrap_or(0),
                last_mirrored_at,
                last_error: fail.and_then(|f| f.last_error.clone()).or_else(|| {
                    if acc.role == AccountRole::Primary && unlocated_blobs > 0 {
                        Some(format!(
                            "{unlocated_blobs} blob(s) lack coordinates on current primary"
                        ))
                    } else {
                        None
                    }
                }),
            });
        }

        Ok(MirrorStatus {
            primary_account_id,
            total_live_blobs,
            accounts: entries,
        })
    }

    /// Atomically promotes a Backup account to Primary in both SQLite (`blobs` <-> `blob_replicas`)
    /// and `TgPool`, requiring a live connected transport for `account_id` before mutating DB.
    pub fn promote_backup_to_primary(&self, account_id: AccountId) -> Result<PromoteOutcome> {
        self.promote_backup_to_primary_checked(account_id, false)
    }

    /// Promotes a Backup account to Primary, optionally permitting partial replica coverage.
    pub fn promote_backup_to_primary_checked(
        &self,
        account_id: AccountId,
        allow_partial: bool,
    ) -> Result<PromoteOutcome> {
        if self.tg_pool.get(account_id).is_none() {
            return Err(TmError::AuthRequired(format!(
                "backup account {account_id} must be connected before promoting to Primary"
            )));
        }
        let counts = self.db.count_account_replicas(account_id)?;
        let report = self
            .db
            .promote_backup_to_primary_checked(account_id, allow_partial)?;
        self.tg_pool.promote_to_primary(account_id)?;
        self.set_failure(account_id, 0, None);
        let detail = if report.unmirrored_blobs > 0 || counts.pending_blobs > 0 {
            format!(
                "Swapped {} blob(s); warning: {} blob(s) had no replica on promoted account",
                report.swapped_blobs,
                report.unmirrored_blobs.max(counts.pending_blobs)
            )
        } else {
            format!("Swapped {} blob(s) with 100% replica coverage", report.swapped_blobs)
        };
        self.activity.record(
            ActivityKind::Mirror,
            format!("Promoted account {account_id} to Primary"),
            Some(detail),
            None,
        );
        Ok(PromoteOutcome {
            report,
            pending_blobs_before_promote: counts.pending_blobs,
        })
    }
}
