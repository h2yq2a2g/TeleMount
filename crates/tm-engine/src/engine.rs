//! Top-level `StorageEngine` facade uniting all TeleMount v2 core engine subsystems.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tm_core::{
    AccountId, BackupSnapshotInfo, CacheUsageSummary, CompactReport, ConflictId,
    ConflictResolution, DashboardOverview, Node, NodeId, OrphanReport, Result, SyncConflict,
    TM2B_SALT_SIZE, TmError, VerifyReport, VersionEntry, VersionId,
};
use tm_crypto::MasterKeys;
use tm_db::{Database, OrphanPurgeResult, SnapshotImportReport};
use tm_tg::{ChannelRef, TgPool};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::activity::ActivityLog;
use crate::maintenance::MaintenanceWorker;
use crate::mirror::{MirrorWorker, PromoteOutcome};
use crate::packer::{PackCompactor, PackManager};
use crate::reader::VaultReader;
use crate::sync::{RemoteChangeHook, SyncCoordinator, SyncPullReport};
use crate::time_util::unix_now_ms;
use crate::trash::{DeleteOutcome, EmptyTrashResult, TrashManager};
use crate::upload::{UploadOutcome, UploadPipeline};
use crate::versions::VersionManager;

const SHUTDOWN_PHASE_TIMEOUT: Duration = Duration::from_secs(5);

/// Main TeleMount v2 storage and synchronization engine facade.
pub struct StorageEngine {
    db: Arc<Database>,
    keys: Arc<MasterKeys>,
    tg_pool: Arc<TgPool>,
    data_dir: PathBuf,
    activity: Arc<ActivityLog>,
    packer: Arc<PackManager>,
    compactor: Arc<PackCompactor>,
    uploader: Arc<UploadPipeline>,
    reader: Arc<VaultReader>,
    versions: Arc<VersionManager>,
    trash: Arc<TrashManager>,
    mirror: Arc<MirrorWorker>,
    sync: Arc<SyncCoordinator>,
    maintenance: Arc<MaintenanceWorker>,
    paused: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    inflight_uploads: Arc<AtomicUsize>,
    wake: Arc<Notify>,
}

impl StorageEngine {
    /// Constructs a `StorageEngine` and recovers any leftover staging packs from prior runs.
    pub fn new(
        db: Arc<Database>,
        keys: Arc<MasterKeys>,
        vault_salt: [u8; TM2B_SALT_SIZE],
        tg_pool: Arc<TgPool>,
        data_dir: impl AsRef<Path>,
        remote_hook: Option<RemoteChangeHook>,
    ) -> Result<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        let initial_paused = db
            .load_local_config()?
            .map(|c| c.sync_paused)
            .unwrap_or(false);
        let paused = Arc::new(AtomicBool::new(initial_paused));
        let shutdown = Arc::new(AtomicBool::new(false));
        let inflight_uploads = Arc::new(AtomicUsize::new(0));
        let wake = Arc::new(Notify::new());
        let activity = Arc::new(ActivityLog::default());

        let packer = Arc::new(PackManager::new(
            Arc::clone(&db),
            Arc::clone(&keys),
            &data_dir,
            Arc::clone(&activity),
            Arc::clone(&inflight_uploads),
        )?);
        let recovered = packer.recover_pending_packs(unix_now_ms())?;
        if recovered > 0 {
            info!(recovered, "recovered pending staging pack(s)");
        }

        let reader = Arc::new(VaultReader::new(
            Arc::clone(&db),
            Arc::clone(&keys),
            Arc::clone(&tg_pool),
        ));
        let mirror = Arc::new(MirrorWorker::new(
            Arc::clone(&db),
            Arc::clone(&tg_pool),
            Arc::clone(&activity),
        ));
        let compactor = Arc::new(PackCompactor::new(
            Arc::clone(&db),
            Arc::clone(&tg_pool),
            Arc::clone(&reader),
            Arc::clone(&mirror),
            packer.packs_dir().to_path_buf(),
            Arc::clone(&activity),
            Arc::clone(&inflight_uploads),
        ));
        let uploader = Arc::new(UploadPipeline::new(
            Arc::clone(&db),
            Arc::clone(&keys),
            Arc::clone(&tg_pool),
            Arc::clone(&packer),
            Arc::clone(&activity),
            Arc::clone(&paused),
            Arc::clone(&inflight_uploads),
        ));
        let versions = Arc::new(VersionManager::new(
            Arc::clone(&db),
            Arc::clone(&reader),
            Arc::clone(&activity),
            remote_hook.clone(),
        ));
        let trash = Arc::new(TrashManager::new(
            Arc::clone(&db),
            Arc::clone(&activity),
            remote_hook.clone(),
        ));
        let sync = Arc::new(SyncCoordinator::new(
            Arc::clone(&db),
            Arc::clone(&keys),
            vault_salt,
            Arc::clone(&tg_pool),
            Arc::clone(&activity),
            remote_hook,
        ));
        let maintenance = Arc::new(MaintenanceWorker::new(
            Arc::clone(&db),
            Arc::clone(&tg_pool),
            Arc::clone(&packer),
            Arc::clone(&activity),
            Arc::clone(&inflight_uploads),
        ));

        Ok(Self {
            db,
            keys,
            tg_pool,
            data_dir,
            activity,
            packer,
            compactor,
            uploader,
            reader,
            versions,
            trash,
            mirror,
            sync,
            maintenance,
            paused,
            shutdown,
            inflight_uploads,
            wake,
        })
    }

    pub fn db(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn keys(&self) -> &Arc<MasterKeys> {
        &self.keys
    }

    pub fn tg_pool(&self) -> &Arc<TgPool> {
        &self.tg_pool
    }

    pub fn activity(&self) -> &Arc<ActivityLog> {
        &self.activity
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    pub fn pause_sync(&self) -> Result<()> {
        self.paused.store(true, Ordering::Relaxed);
        if let Some(mut cfg) = self.db.load_local_config()? {
            cfg.sync_paused = true;
            self.db.save_local_config(&cfg)?;
        }
        Ok(())
    }

    pub fn resume_sync(&self) -> Result<()> {
        self.paused.store(false, Ordering::Relaxed);
        if let Some(mut cfg) = self.db.load_local_config()? {
            cfg.sync_paused = false;
            self.db.save_local_config(&cfg)?;
        }
        self.wake.notify_one();
        Ok(())
    }

    // ---- Upload / Pack / Read ----

    pub async fn upload_from_path(
        &self,
        parent_id: NodeId,
        name: &str,
        local_path: &Path,
        target_node_id: Option<NodeId>,
        mtime_override: Option<i64>,
    ) -> Result<UploadOutcome> {
        let outcome = self
            .uploader
            .upload_from_path(parent_id, name, local_path, target_node_id, mtime_override)
            .await?;
        self.wake.notify_one();
        Ok(outcome)
    }

    pub async fn flush_packs(&self, force_seal_active: bool) -> Result<usize> {
        if force_seal_active {
            let _ = self.packer.seal_active()?;
        } else {
            let idle_secs = self.db.load_vault_settings()?.pack_idle_secs;
            let _ = self.packer.seal_if_idle(idle_secs, unix_now_ms())?;
        }
        let Some((primary_id, _)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        let ch = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
        let threads = self
            .db
            .load_local_config()?
            .map(|c| c.upload_threads)
            .unwrap_or(tm_core::DEFAULT_UPLOAD_THREADS);
        let uploaded = self.packer.flush_sealed_packs(&self.tg_pool, ch, threads).await?;
        if !uploaded.is_empty() {
            let _ = self.mirror.sync_all_mirrors().await;
        }
        Ok(uploaded.len())
    }

    pub async fn read_file_range(&self, node_id: NodeId, offset: u64, len: u64) -> Result<Vec<u8>> {
        self.reader.read_file_range(node_id, offset, len).await
    }

    pub async fn compact_packs(&self, threshold_override: Option<f64>) -> Result<CompactReport> {
        let threads = self
            .db
            .load_local_config()?
            .map(|c| c.upload_threads)
            .unwrap_or(tm_core::DEFAULT_UPLOAD_THREADS);
        self.compactor.compact(threshold_override, threads).await
    }

    // ---- Versions & Trash ----

    pub fn list_versions(&self, node_id: NodeId) -> Result<Vec<VersionEntry>> {
        self.versions.list_versions(node_id)
    }

    pub fn restore_version(&self, node_id: NodeId, version_id: VersionId) -> Result<Node> {
        self.versions.restore_version(node_id, version_id)
    }

    pub async fn download_version_to_path(&self, version_id: VersionId, dest: &Path) -> Result<u64> {
        self.versions.download_version_to_path(version_id, dest).await
    }

    pub async fn download_node_version_to_path(
        &self,
        node_id: NodeId,
        version_id: VersionId,
        dest: &Path,
    ) -> Result<u64> {
        self.versions
            .download_node_version_to_path(Some(node_id), version_id, dest)
            .await
    }

    pub fn prune_versions(&self) -> Result<Vec<VersionId>> {
        self.versions.prune_versions()
    }

    pub fn delete_node(&self, node_id: NodeId) -> Result<DeleteOutcome> {
        self.trash.delete_node(node_id)
    }

    /// Deletes a node originating from a local CfApi/Explorer delete or move-out-of-sync-root,
    /// without firing `RemoteChangeEvent::{Soft,Hard}Deleted` back into CfApi.
    pub fn delete_node_local(&self, node_id: NodeId) -> Result<DeleteOutcome> {
        self.trash.delete_node_local(node_id)
    }

    /// Deletes a node with an explicit `emit_remote_hook` flag.
    pub fn delete_node_with_hook(
        &self,
        node_id: NodeId,
        emit_remote_hook: bool,
    ) -> Result<DeleteOutcome> {
        self.trash.delete_node_with_hook(node_id, emit_remote_hook)
    }

    pub fn list_trash(&self) -> Result<Vec<tm_core::TrashEntry>> {
        self.trash.list_trash()
    }

    pub fn restore_from_trash(&self, node_id: NodeId) -> Result<Node> {
        self.trash.restore_from_trash(node_id)
    }

    pub fn hard_delete(&self, node_id: NodeId) -> Result<OrphanPurgeResult> {
        self.trash.hard_delete(node_id)
    }

    pub fn hard_delete_with_hook(
        &self,
        node_id: NodeId,
        emit_remote_hook: bool,
    ) -> Result<OrphanPurgeResult> {
        self.trash.hard_delete_with_hook(node_id, emit_remote_hook)
    }

    pub fn empty_trash(&self) -> Result<EmptyTrashResult> {
        self.trash.empty_trash()
    }

    pub fn purge_expired_trash(&self) -> Result<OrphanPurgeResult> {
        self.trash.purge_expired_trash()
    }

    // ---- Mirror ----

    pub async fn sync_all_mirrors(&self) -> Result<u64> {
        self.mirror.sync_all_mirrors().await
    }

    pub fn mirror_status(&self) -> Result<tm_core::MirrorStatus> {
        self.mirror.mirror_status()
    }

    pub fn promote_backup_to_primary(&self, account_id: AccountId) -> Result<PromoteOutcome> {
        self.mirror.promote_backup_to_primary(account_id)
    }

    pub fn promote_backup_to_primary_checked(
        &self,
        account_id: AccountId,
        allow_partial: bool,
    ) -> Result<PromoteOutcome> {
        self.mirror
            .promote_backup_to_primary_checked(account_id, allow_partial)
    }

    // ---- Multi-Device Sync & Snapshots ----

    pub async fn push_outbox(&self) -> Result<Option<i64>> {
        self.sync.push_outbox().await
    }

    pub async fn pull_remote_ops(&self) -> Result<SyncPullReport> {
        self.sync.pull_remote_ops().await
    }

    pub fn resolve_conflict(
        &self,
        conflict_id: ConflictId,
        resolution: ConflictResolution,
    ) -> Result<SyncConflict> {
        self.sync
            .resolve_conflict(conflict_id, resolution, &self.versions, &self.trash)
    }

    pub async fn create_checkpoint_snapshot(&self) -> Result<BackupSnapshotInfo> {
        // Flush sealed packs and outbox first, then pull remote ops so `watermark_msg_id`
        // advances past our pushed OpLog (and any concurrent remote ops) BEFORE exporting.
        if self.tg_pool.primary().is_some() {
            if let Err(err) = self.flush_packs(true).await {
                warn!(error = %err, "pack flush before snapshot failed; exporting committed blobs only");
            }
            if let Err(err) = self.sync.push_outbox().await {
                warn!(error = %err, "outbox push before snapshot failed");
            }
            self.sync.pull_remote_ops().await?;
        }
        let info = self.sync.create_checkpoint_snapshot().await?;
        if let Err(err) = self.mirror.mirror_snapshot_msg(info.tg_msg_id).await {
            warn!(error = %err, "failed to mirror checkpoint snapshot");
        }
        Ok(info)
    }

    pub async fn list_snapshots(&self) -> Result<Vec<BackupSnapshotInfo>> {
        self.sync.list_snapshots().await
    }

    pub async fn restore_from_snapshot(
        &self,
        snapshot_msg_id: i64,
        passphrase: &str,
    ) -> Result<(SnapshotImportReport, SyncPullReport)> {
        self.sync
            .restore_from_snapshot(snapshot_msg_id, passphrase)
            .await
    }

    /// Runs a full sync tick: seal/flush packs -> pull remote ops -> push outbox -> mirror -> deletes.
    pub async fn sync_now(&self) -> Result<SyncPullReport> {
        if self.is_paused() {
            return Err(TmError::Paused);
        }
        if let Err(err) = self.flush_packs(true).await {
            warn!(error = %err, "pack flush during sync_now failed");
            self.activity.record(
                tm_core::ActivityKind::Error,
                "Pack flush failed during sync",
                Some(err.to_string()),
                None,
            );
        }
        let pull = self.sync.pull_remote_ops().await?;
        let _ = self.sync.push_outbox().await?;
        let _ = self.mirror.sync_all_mirrors().await;
        let _ = self.maintenance.flush_pending_deletes().await;
        Ok(pull)
    }

    // ---- Maintenance ----

    pub fn scan_orphans(&self) -> Result<OrphanReport> {
        self.maintenance.scan_orphans()
    }

    pub async fn clean_orphans(&self) -> Result<OrphanReport> {
        let mut scan_remote_channel = true;
        if self.tg_pool.primary().is_some()
            && self.inflight_uploads.load(Ordering::Acquire) == 0
            && let Err(err) = self.sync.pull_remote_ops().await
        {
            warn!(error = %err, "pull_remote_ops before clean_orphans failed; skipping remote orphan scan");
            scan_remote_channel = false;
        }
        self.maintenance
            .clean_orphans_inner(
                crate::maintenance::DEFAULT_ORPHAN_GRACE_SECS,
                scan_remote_channel,
            )
            .await
    }

    pub async fn clean_orphans_with_grace(&self, grace_secs: u64) -> Result<OrphanReport> {
        let mut scan_remote_channel = true;
        if self.tg_pool.primary().is_some()
            && self.inflight_uploads.load(Ordering::Acquire) == 0
            && let Err(err) = self.sync.pull_remote_ops().await
        {
            warn!(error = %err, "pull_remote_ops before clean_orphans failed; skipping remote orphan scan");
            scan_remote_channel = false;
        }
        self.maintenance
            .clean_orphans_inner(grace_secs, scan_remote_channel)
            .await
    }

    pub async fn verify_vault(&self) -> Result<VerifyReport> {
        self.maintenance.verify_vault().await
    }

    pub async fn flush_pending_deletes(&self) -> Result<u64> {
        self.maintenance.flush_pending_deletes().await
    }

    // ---- Dashboard ----

    /// Builds the `DashboardOverview` DTO consumed by the Tauri Overview tab.
    pub fn dashboard_overview(&self, sync_root_mounted: bool) -> Result<DashboardOverview> {
        let cfg = self.db.load_local_config()?.unwrap_or_default();
        let stats = self.db.vault_stats()?;
        let accounts = self.db.list_accounts()?;
        let connected_accounts = accounts
            .iter()
            .filter(|a| {
                self.tg_pool
                    .get(a.account_id)
                    .is_some_and(|t| t.connection_state().is_connected())
            })
            .count() as u32;
        let (upload_speed_bps, download_speed_bps) = self.tg_pool.aggregate_speeds();
        let sync_status = self.sync.sync_status()?;
        let active_channel_title = accounts
            .iter()
            .find(|a| a.role == tm_core::AccountRole::Primary)
            .map(|a| a.channel_title.clone())
            .filter(|t| !t.is_empty());
        let now_ms = unix_now_ms();
        let flood_wait = self.tg_pool.recent_flood_waits().into_iter().rev().find_map(|ev| {
            let elapsed_secs = now_ms.saturating_sub(ev.timestamp_ms).max(0) as u64 / 1_000;
            let remaining = ev.seconds.saturating_sub(elapsed_secs);
            if remaining > 0 {
                Some(tm_core::FloodWaitInfo {
                    seconds_remaining: remaining,
                    reason: Some(ev.operation),
                    occurred_at: ev.timestamp_ms,
                })
            } else {
                None
            }
        });

        Ok(DashboardOverview {
            sync_root: cfg.sync_root.to_string_lossy().into_owned(),
            data_dir: self.data_dir.to_string_lossy().into_owned(),
            sync_root_mounted,
            sync_paused: self.is_paused(),
            connected_accounts,
            total_accounts: accounts.len() as u32,
            total_files: stats.total_files,
            total_dirs: stats.total_dirs,
            logical_bytes: stats.logical_bytes,
            upload_speed_bps,
            download_speed_bps,
            cache: CacheUsageSummary {
                limit_bytes: cfg.cache_limit_bytes,
                hydrated_unpinned_bytes: stats.hydrated_unpinned_bytes,
                pinned_bytes: stats.pinned_bytes,
                total_on_disk_bytes: stats
                    .hydrated_unpinned_bytes
                    .saturating_add(stats.pinned_bytes),
                cloud_only_files: stats.cloud_only_files,
                cached_files: stats.cached_files,
                pinned_files: stats.pinned_files,
            },
            sync_status,
            active_transfers: self.tg_pool.aggregate_transfers(),
            recent_activity: self.activity.list(50),
            trash_count: stats.trash_count,
            active_channel_title,
            flood_wait,
        })
    }

    // ---- Background Scheduler & Shutdown ----

    /// Spawns a lightweight background loop flushing idle packs, OpLog outbox, mirrors, deletes,
    /// and periodically enforcing trash expiry and version retention policies.
    pub fn spawn_background_loop(self: &Arc<Self>, tick_interval: Duration) -> JoinHandle<()> {
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            let mut last_retention_at: Option<std::time::Instant> = None;
            let retention_interval = Duration::from_secs(3600);
            while !engine.shutdown.load(Ordering::Relaxed) {
                tokio::select! {
                    _ = engine.wake.notified() => {}
                    _ = tokio::time::sleep(tick_interval) => {}
                }
                if engine.shutdown.load(Ordering::Relaxed) || engine.is_paused() {
                    continue;
                }
                if let Err(err) = engine.flush_packs(false).await {
                    warn!(error = %err, "background pack flush failed");
                }
                let outbox_ok = match engine.sync.push_outbox().await {
                    Ok(_) => true,
                    Err(err) => {
                        warn!(error = %err, "background outbox push failed");
                        false
                    }
                };
                if let Err(err) = engine.mirror.sync_all_mirrors().await {
                    warn!(error = %err, "background mirror sync failed");
                }
                // Only flush pending Telegram deletes when outbox push succeeded so peers
                // always receive `RelocatePackExtents` / delete OpLogs before blobs vanish.
                if outbox_ok {
                    if let Err(err) = engine.maintenance.flush_pending_deletes().await {
                        warn!(error = %err, "background delete flush failed");
                    }
                } else {
                    warn!("skipping background delete flush because outbox push failed");
                }
                let run_retention = last_retention_at
                    .map(|t| t.elapsed() >= retention_interval)
                    .unwrap_or(true);
                if run_retention {
                    last_retention_at = Some(std::time::Instant::now());
                    if let Err(err) = engine.purge_expired_trash() {
                        warn!(error = %err, "background expired trash purge failed");
                    }
                    if let Err(err) = engine.prune_versions() {
                        warn!(error = %err, "background version pruning failed");
                    }
                }
            }
        })
    }

    /// Gracefully stops background loops, runs bounded best-effort flush phases (never hanging
    /// Quit), checkpoints SQLite WAL, and shuts down Telegram transports with timeout.
    pub async fn shutdown_flush(&self) -> Result<()> {
        self.shutdown.store(true, Ordering::Relaxed);
        self.wake.notify_waiters();

        if self.tg_pool.primary().is_some() {
            if tokio::time::timeout(SHUTDOWN_PHASE_TIMEOUT, self.flush_packs(true))
                .await
                .is_err()
            {
                warn!("shutdown pack flush timed out");
            }
            let outbox_ok = match tokio::time::timeout(
                SHUTDOWN_PHASE_TIMEOUT,
                self.sync.push_outbox(),
            )
            .await
            {
                Ok(Ok(_)) => true,
                Ok(Err(err)) => {
                    warn!(error = %err, "shutdown outbox push failed");
                    false
                }
                Err(_) => {
                    warn!("shutdown outbox push timed out");
                    false
                }
            };
            if outbox_ok
                && tokio::time::timeout(
                    SHUTDOWN_PHASE_TIMEOUT,
                    self.maintenance.flush_pending_deletes(),
                )
                .await
                .is_err()
            {
                warn!("shutdown delete flush timed out");
            }
        }
        let _ = self.db.wal_checkpoint();
        if tokio::time::timeout(SHUTDOWN_PHASE_TIMEOUT, self.tg_pool.shutdown_all())
            .await
            .is_err()
        {
            warn!("shutdown Telegram transport teardown timed out");
        }
        Ok(())
    }
}
