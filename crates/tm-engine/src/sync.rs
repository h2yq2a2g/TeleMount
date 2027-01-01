//! Multi-Device Sync: UUIDv7 `OpLogEnvelope` (`tm2-op-*`), `.tm2db` watermark snapshots,
//! and deterministic conflict resolution keeping both a conflict copy and version history.

use std::sync::Arc;

use tm_core::{
    ActivityKind, BackupSnapshotInfo, Blob, ConflictId, ConflictResolution, DeviceId, Node,
    NodeId, NodeVersion, OPLOG_FILE_PREFIX, OpLogEnvelope, Result, SNAPSHOT_FILE_EXT,
    SNAPSHOT_FILE_PREFIX, SyncConflict, SyncOp, SyncStatus, TM2B_SALT_SIZE, TmError, VersionId,
    format_conflict_filename,
};
use tm_crypto::{MasterKeys, MetadataKind, open_metadata, seal_metadata};
use tm_db::{Database, SnapshotImportReport};
use tm_tg::{ChannelRef, ListDocsFilter, TgPool, UploadRequest};
use tracing::{info, warn};

use crate::activity::ActivityLog;
use crate::time_util::{format_ymd_utc, unix_now_ms};
use crate::trash::TrashManager;
use crate::versions::VersionManager;

/// Remote catalog mutation event emitted so `tm-cfapi` can refresh NTFS placeholders.
#[derive(Debug, Clone)]
pub enum RemoteChangeEvent {
    DirCreated {
        node: Node,
        rel_path: String,
    },
    FileUpdated {
        node: Node,
        version: NodeVersion,
        rel_path: String,
    },
    MovedOrRenamed {
        node_id: NodeId,
        old_rel_path: String,
        new_rel_path: String,
        is_dir: bool,
    },
    SoftDeleted {
        node_id: NodeId,
        rel_path: String,
        is_dir: bool,
    },
    Restored {
        node: Node,
        rel_path: String,
    },
    HardDeleted {
        node_id: NodeId,
        rel_path: String,
        is_dir: bool,
    },
}

/// Internal classification for applying one remote `SyncOp`.
enum ApplyOpOutcome {
    Applied { conflicted: bool },
    DeferredParentMissing,
}

/// Callback invoked whenever multi-device sync (or version restore) updates the local catalog.
pub type RemoteChangeHook = Arc<dyn Fn(RemoteChangeEvent) + Send + Sync>;

/// Summary returned after pulling and replaying remote OpLog messages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncPullReport {
    pub files_applied: u64,
    pub ops_applied: u64,
    pub conflicts_detected: u64,
    pub new_watermark_msg_id: i64,
}

/// Coordinates multi-device OpLog push/pull, `.tm2db` checkpoint snapshots, and conflict handling.
pub struct SyncCoordinator {
    db: Arc<Database>,
    keys: Arc<MasterKeys>,
    vault_salt: [u8; TM2B_SALT_SIZE],
    tg_pool: Arc<TgPool>,
    activity: Arc<ActivityLog>,
    remote_hook: Option<RemoteChangeHook>,
}

impl SyncCoordinator {
    pub fn new(
        db: Arc<Database>,
        keys: Arc<MasterKeys>,
        vault_salt: [u8; TM2B_SALT_SIZE],
        tg_pool: Arc<TgPool>,
        activity: Arc<ActivityLog>,
        remote_hook: Option<RemoteChangeHook>,
    ) -> Self {
        Self {
            db,
            keys,
            vault_salt,
            tg_pool,
            activity,
            remote_hook,
        }
    }

    /// Flushes ready `sync_outbox` ops into a compressed, `MetaKey`-encrypted `tm2-op-*` message.
    ///
    /// Stops before any `SyncOp::UpsertFile` whose referenced `Blob` still has `tg_msg_id == 0`
    /// so uncommitted pack references never leak to other devices.
    pub async fn push_outbox(&self) -> Result<Option<i64>> {
        let pending = self.db.list_pending_outbox(500)?;
        if pending.is_empty() {
            return Ok(None);
        }

        let mut ready_ops = Vec::with_capacity(pending.len());
        let mut max_seq = 0i64;
        let seq_start = pending[0].seq.max(0) as u64;

        'outer: for entry in pending {
            let op = match entry.op {
                SyncOp::UpsertFile {
                    node,
                    version,
                    extents,
                    blobs,
                    base_version_id,
                } => {
                    let mut missing_any = false;
                    let mut refreshed_blobs = Vec::with_capacity(blobs.len());
                    for b in &blobs {
                        match self.db.get_blob(b.blob_id)? {
                            Some(current) => {
                                if !current.is_uploaded() {
                                    if self.db.get_pending_pack(b.blob_id)?.is_some() {
                                        // Wait for PackManager to commit this staged pack before emitting to peers.
                                        break 'outer;
                                    }
                                    // Unuploaded blob has no `pending_packs` row (e.g. lost staging file
                                    // or unlocated blob after partial promotion): do not head-of-line wedge.
                                    missing_any = true;
                                    break;
                                }
                                refreshed_blobs.push(current);
                            }
                            None => {
                                missing_any = true;
                                break;
                            }
                        }
                    }

                    if missing_any {
                        // Try resolving live extents from the version (e.g. pack compacted before push).
                        let live_extents = self.db.get_version_extents(version.version_id)?;
                        if live_extents.is_empty() && !extents.is_empty() {
                            warn!(
                                seq = entry.seq,
                                node_id = %node.node_id,
                                version_id = %version.version_id,
                                "skipping obsolete outbox UpsertFile whose blobs/extents no longer exist"
                            );
                            max_seq = entry.seq;
                            continue;
                        }
                        let mut resolved_blobs = Vec::new();
                        let mut obsolete = false;
                        for ext in &live_extents {
                            match self.db.get_blob(ext.blob_id)? {
                                Some(b) => {
                                    if !b.is_uploaded() {
                                        if self.db.get_pending_pack(ext.blob_id)?.is_some() {
                                            break 'outer;
                                        }
                                        obsolete = true;
                                        break;
                                    }
                                    if !resolved_blobs.iter().any(|x: &Blob| x.blob_id == b.blob_id) {
                                        resolved_blobs.push(b);
                                    }
                                }
                                None => {
                                    obsolete = true;
                                    break;
                                }
                            }
                        }
                        if obsolete {
                            warn!(
                                seq = entry.seq,
                                node_id = %node.node_id,
                                version_id = %version.version_id,
                                "skipping obsolete outbox UpsertFile with purged blob reference"
                            );
                            max_seq = entry.seq;
                            continue;
                        }
                        SyncOp::UpsertFile {
                            node,
                            version,
                            extents: live_extents,
                            blobs: resolved_blobs,
                            base_version_id,
                        }
                    } else {
                        SyncOp::UpsertFile {
                            node,
                            version,
                            extents,
                            blobs: refreshed_blobs,
                            base_version_id,
                        }
                    }
                }
                other => other,
            };
            max_seq = entry.seq;
            ready_ops.push(op);
        }

        if ready_ops.is_empty() {
            if max_seq > 0 {
                self.db.mark_outbox_flushed(max_seq, 0)?;
                let _ = self.db.delete_flushed_outbox();
            }
            return Ok(None);
        }

        let (primary_ch, transport) = self.primary_channel_and_transport()?;
        let cfg = self.db.load_local_config()?.unwrap_or_default();
        let watermark = self.db.load_watermark_msg_id()?;
        let now_ms = unix_now_ms();
        let env = OpLogEnvelope::new(
            cfg.device_id,
            cfg.device_name,
            seq_start,
            now_ms,
            watermark,
            ready_ops,
        );

        let raw = postcard::to_allocvec(&env)
            .map_err(|e| TmError::Serialization(format!("postcard OpLog encode: {e}")))?;
        let sealed = seal_metadata(MetadataKind::OpLog, &self.keys, &self.vault_salt, &raw)?;

        let dev_hex = cfg.device_id.to_hyphenated();
        let dev_short = &dev_hex[..8.min(dev_hex.len())];
        let file_name = format!("{OPLOG_FILE_PREFIX}{now_ms}-{dev_short}.bin");
        let mut req = UploadRequest::new(file_name.clone(), "tm2-oplog", sealed.len() as u64);
        req.threads = cfg.upload_threads.min(2);

        let doc = transport
            .upload_blob(primary_ch, req, Box::new(std::io::Cursor::new(sealed)))
            .await?;

        self.db.mark_outbox_flushed(max_seq, doc.msg_id)?;
        let _ = self.db.delete_flushed_outbox();
        // Record our own OpLog in `sync_applied` ONLY — never advance `watermark_msg_id` here,
        // otherwise concurrent remote OpLogs with msg_id < doc.msg_id would be permanently skipped.
        self.db
            .record_sync_applied(doc.msg_id, &file_name, cfg.device_id, env.ops.len() as u32, now_ms)?;
        let _ = self.db.set_local_kv("sync.last_at", &now_ms.to_string());

        info!(msg_id = doc.msg_id, ops = env.ops.len(), "pushed OpLog envelope");
        Ok(Some(doc.msg_id))
    }

    /// Scans remote `tm2-op-*` messages strictly newer than `watermark_msg_id`,
    /// decrypts them, and replays their operations deterministically.
    pub async fn pull_remote_ops(&self) -> Result<SyncPullReport> {
        let (primary_ch, transport) = self.primary_channel_and_transport()?;
        let watermark = self.db.load_watermark_msg_id()?;
        let cfg = self.db.load_local_config()?.unwrap_or_default();
        let filter = ListDocsFilter {
            prefix: Some(OPLOG_FILE_PREFIX.to_string()),
            min_msg_id: watermark,
            max_msg_id: 0,
            limit: 0,
        };
        let mut docs = transport.list_channel_docs(primary_ch, &filter).await?;
        docs.sort_by_key(|d| d.msg_id);

        let mut report = SyncPullReport {
            new_watermark_msg_id: watermark,
            ..Default::default()
        };

        for doc in docs {
            if doc.msg_id <= watermark || self.db.is_sync_applied(doc.msg_id)? {
                report.new_watermark_msg_id = report.new_watermark_msg_id.max(doc.msg_id);
                continue;
            }
            let bytes = transport.download_full(primary_ch, &doc.locator()).await?;
            let (_, _, plain) = open_metadata(Some(MetadataKind::OpLog), &self.keys, &bytes)?;
            let env: OpLogEnvelope = postcard::from_bytes(&plain)
                .map_err(|e| TmError::Serialization(format!("postcard OpLog decode: {e}")))?;

            let mut envelope_deferred = false;
            if env.device_id != cfg.device_id {
                for op in &env.ops {
                    match self.apply_remote_op(op, env.device_id, &env.device_name, &cfg.device_name) {
                        Ok(ApplyOpOutcome::Applied { conflicted }) => {
                            report.ops_applied += 1;
                            if conflicted {
                                report.conflicts_detected += 1;
                            }
                        }
                        Ok(ApplyOpOutcome::DeferredParentMissing) => {
                            envelope_deferred = true;
                            warn!(
                                msg_id = doc.msg_id,
                                device = %env.device_name,
                                "deferring remote OpLog envelope due to missing parent node"
                            );
                            break;
                        }
                        Err(err) => {
                            warn!(
                                msg_id = doc.msg_id,
                                device = %env.device_name,
                                error = %err,
                                "remote OpLog op failed; skipping to avoid permanent head-of-line wedge"
                            );
                        }
                    }
                }
                if !envelope_deferred {
                    report.files_applied += 1;
                }
            }

            if envelope_deferred {
                // Stop immediately so later dependent envelopes are never applied or recorded
                // in `sync_applied` out of causal order before the missing parent arrives.
                break;
            }

            let now_ms = unix_now_ms();
            self.db.record_sync_applied(
                doc.msg_id,
                &doc.file_name,
                env.device_id,
                env.ops.len() as u32,
                now_ms,
            )?;
            report.new_watermark_msg_id = report.new_watermark_msg_id.max(doc.msg_id);
        }

        if report.new_watermark_msg_id > watermark {
            self.db.save_watermark_msg_id(report.new_watermark_msg_id)?;
        }
        let _ = self.db.set_local_kv("sync.last_at", &unix_now_ms().to_string());
        if report.ops_applied > 0 {
            self.activity.record(
                ActivityKind::Sync,
                format!("Synced {} remote change(s)", report.ops_applied),
                if report.conflicts_detected > 0 {
                    Some(format!("{} conflict(s) preserved", report.conflicts_detected))
                } else {
                    None
                },
                None,
            );
        }

        Ok(report)
    }

    fn capture_rel_path(&self, node_id: NodeId) -> String {
        self.db
            .get_node_path(node_id)
            .map(|p| p.trim_start_matches('/').to_string())
            .unwrap_or_default()
    }

    fn pick_unique_conflict_name(
        &self,
        parent_id: NodeId,
        base_name: &str,
        device_name: &str,
        date_ymd: &str,
    ) -> Result<String> {
        let taken: std::collections::HashSet<String> = self
            .db
            .list_children(parent_id)?
            .into_iter()
            .map(|n| n.name.to_lowercase())
            .collect();
        let candidate = format_conflict_filename(base_name, device_name, date_ymd);
        if !taken.contains(&candidate.to_lowercase()) {
            return Ok(candidate);
        }
        for idx in 2..=1000u32 {
            let suffixed = if let Some(dot) = candidate.rfind('.')
                && dot > 0
            {
                let (stem, ext) = candidate.split_at(dot);
                format!("{stem} ({idx}){ext}")
            } else {
                format!("{candidate} ({idx})")
            };
            if !taken.contains(&suffixed.to_lowercase()) {
                return Ok(suffixed);
            }
        }
        Ok(format!("{candidate}-{}", NodeId::new().to_hyphenated()))
    }

    fn apply_remote_op(
        &self,
        op: &SyncOp,
        remote_device_id: DeviceId,
        remote_device_name: &str,
        local_device_name: &str,
    ) -> Result<ApplyOpOutcome> {
        if let Some(remote_lc) = sync_op_lamport_clock(op) {
            self.db.observe_lamport_clock(remote_lc)?;
        }
        let date_ymd = format_ymd_utc(unix_now_ms());
        match op {
            SyncOp::CreateDir { node } => {
                let res = self.db.apply_remote_create_dir(node);
                let applied = match res {
                    Ok(n) => n,
                    Err(TmError::NotFound(_)) => return Ok(ApplyOpOutcome::DeferredParentMissing),
                    Err(TmError::Conflict(_)) | Err(TmError::AlreadyExists(_)) => {
                        let parent_id = node.parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
                        let unique_name = self.pick_unique_conflict_name(
                            parent_id,
                            &node.name,
                            remote_device_name,
                            &date_ymd,
                        )?;
                        let mut renamed = node.clone();
                        renamed.name = unique_name;
                        self.db.apply_remote_create_dir(&renamed)?
                    }
                    Err(err) => return Err(err),
                };
                let rel_path = self.capture_rel_path(applied.node_id);
                self.emit(RemoteChangeEvent::DirCreated {
                    node: applied,
                    rel_path,
                });
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
            SyncOp::UpsertFile {
                node,
                version,
                extents,
                blobs,
                base_version_id,
            } => self.apply_remote_upsert_file(
                node,
                version,
                extents,
                blobs,
                *base_version_id,
                remote_device_id,
                remote_device_name,
                local_device_name,
            ),
            SyncOp::MoveOrRename {
                node_id,
                new_parent_id,
                new_name,
                lamport_clock,
                updated_at,
            } => {
                if let Some(existing) = self.db.get_node(*node_id)?
                    && *lamport_clock >= existing.lamport_clock
                {
                    let old_rel_path = self.capture_rel_path(*node_id);
                    let parent = new_parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
                    let applied = match self.db.rename_or_move_node(
                        *node_id,
                        parent,
                        new_name,
                        *updated_at,
                        *lamport_clock,
                    ) {
                        Ok(n) => n,
                        Err(TmError::NotFound(_)) => {
                            return Ok(ApplyOpOutcome::DeferredParentMissing);
                        }
                        Err(TmError::Conflict(_)) | Err(TmError::AlreadyExists(_)) => {
                            let unique_name = self.pick_unique_conflict_name(
                                parent,
                                new_name,
                                remote_device_name,
                                &date_ymd,
                            )?;
                            self.db.rename_or_move_node(
                                *node_id,
                                parent,
                                &unique_name,
                                *updated_at,
                                *lamport_clock,
                            )?
                        }
                        Err(err) => return Err(err),
                    };
                    let new_rel_path = self.capture_rel_path(applied.node_id);
                    self.emit(RemoteChangeEvent::MovedOrRenamed {
                        node_id: *node_id,
                        old_rel_path,
                        new_rel_path,
                        is_dir: existing.is_dir,
                    });
                }
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
            SyncOp::SoftDelete {
                node_id,
                deleted_at,
                lamport_clock,
                ..
            } => {
                // Modify/Restore wins over SoftDelete at equal lamport clock so concurrent
                // edit vs soft-delete converges deterministically across both devices.
                if let Some(existing) = self.db.get_node(*node_id)?
                    && *lamport_clock > existing.lamport_clock
                {
                    let was_active = existing.deleted_at.is_none()
                        && self.db.is_node_active(*node_id).unwrap_or(false);
                    let rel_path = if was_active {
                        self.capture_rel_path(*node_id)
                    } else {
                        String::new()
                    };
                    self.db
                        .soft_delete_node(*node_id, *deleted_at, *lamport_clock)?;
                    if was_active && !rel_path.is_empty() {
                        self.emit(RemoteChangeEvent::SoftDeleted {
                            node_id: *node_id,
                            rel_path,
                            is_dir: existing.is_dir,
                        });
                    }
                }
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
            SyncOp::Restore {
                node_id,
                parent_id,
                name,
                lamport_clock,
                updated_at,
            } => {
                if let Some(existing) = self.db.get_node(*node_id)?
                    && *lamport_clock >= existing.lamport_clock
                {
                    let restored = match self.db.restore_node(
                        *node_id,
                        *parent_id,
                        Some(name.as_str()),
                        *updated_at,
                        *lamport_clock,
                    ) {
                        Ok(n) => n,
                        Err(TmError::Conflict(_)) | Err(TmError::AlreadyExists(_)) => {
                            let target_parent = parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
                            let unique_name = self.pick_unique_conflict_name(
                                target_parent,
                                name,
                                remote_device_name,
                                &date_ymd,
                            )?;
                            self.db.restore_node(
                                *node_id,
                                Some(target_parent),
                                Some(unique_name.as_str()),
                                *updated_at,
                                *lamport_clock,
                            )?
                        }
                        Err(TmError::NotFound(_)) | Err(TmError::InvalidInput(_)) => {
                            match self.db.restore_node(
                                *node_id,
                                Some(tm_db::ROOT_NODE_ID),
                                Some(name.as_str()),
                                *updated_at,
                                *lamport_clock,
                            ) {
                                Ok(n) => n,
                                Err(TmError::Conflict(_)) | Err(TmError::AlreadyExists(_)) => {
                                    let unique_name = self.pick_unique_conflict_name(
                                        tm_db::ROOT_NODE_ID,
                                        name,
                                        remote_device_name,
                                        &date_ymd,
                                    )?;
                                    self.db.restore_node(
                                        *node_id,
                                        Some(tm_db::ROOT_NODE_ID),
                                        Some(unique_name.as_str()),
                                        *updated_at,
                                        *lamport_clock,
                                    )?
                                }
                                Err(err) => return Err(err),
                            }
                        }
                        Err(err) => return Err(err),
                    };
                    let rel_path = self.capture_rel_path(restored.node_id);
                    self.emit(RemoteChangeEvent::Restored {
                        node: restored,
                        rel_path,
                    });
                }
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
            SyncOp::HardDelete {
                node_id,
                lamport_clock,
            } => {
                if let Some(existing) = self.db.get_node(*node_id)?
                    && *lamport_clock >= existing.lamport_clock
                {
                    // Never emit HardDeleted when the node was already trashed (its placeholder
                    // was removed on SoftDelete; unlinking by orig_parent_id would wipe active
                    // same-named files or folders!).
                    let was_active = existing.deleted_at.is_none()
                        && self.db.is_node_active(*node_id).unwrap_or(false);
                    let rel_path = if was_active {
                        self.capture_rel_path(*node_id)
                    } else {
                        String::new()
                    };
                    let deleted_ids = self.db.hard_delete_node_returning_ids(*node_id)?;
                    let _ = self.db.delete_local_node_states_for_ids(&deleted_ids);
                    let _ = self.db.purge_orphan_blobs_and_enqueue_deletes(unix_now_ms())?;
                    if was_active && !rel_path.is_empty() {
                        self.emit(RemoteChangeEvent::HardDeleted {
                            node_id: *node_id,
                            rel_path,
                            is_dir: existing.is_dir,
                        });
                    }
                }
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
            SyncOp::PruneVersion { version_id, .. } => {
                let candidate_blobs: Vec<tm_core::BlobId> = self
                    .db
                    .get_version_extents(*version_id)?
                    .into_iter()
                    .map(|e| e.blob_id)
                    .collect();
                if self.db.delete_version_if_not_current(*version_id)? {
                    for bid in candidate_blobs {
                        let _ = self.db.delete_blob_if_unreferenced_local(bid)?;
                    }
                }
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
            SyncOp::RelocatePackExtents {
                old_blob_id,
                new_blob,
                relocations,
            } => {
                let moves: Vec<tm_db::PackCompactionMove> = relocations
                    .iter()
                    .map(|r| tm_db::PackCompactionMove {
                        old_blob_offset: r.old_blob_offset,
                        new_blob_offset: r.new_blob_offset,
                        new_cipher_len: r.new_cipher_len,
                    })
                    .collect();
                let _ = self
                    .db
                    .relocate_pack_extents(*old_blob_id, new_blob, &moves)?;
                let _ = self.db.delete_blob_if_unreferenced_local(*old_blob_id)?;
                Ok(ApplyOpOutcome::Applied { conflicted: false })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_remote_upsert_file(
        &self,
        node: &Node,
        version: &NodeVersion,
        extents: &[tm_core::VersionExtent],
        blobs: &[Blob],
        base_version_id: Option<VersionId>,
        remote_device_id: DeviceId,
        remote_device_name: &str,
        local_device_name: &str,
    ) -> Result<ApplyOpOutcome> {
        let date_ymd = format_ymd_utc(unix_now_ms());
        let Some(local_node) = self.db.get_node(node.node_id)? else {
            match self
                .db
                .apply_remote_file_version(node, version, blobs, extents, true)
            {
                Ok(()) => {
                    let rel_path = self.capture_rel_path(node.node_id);
                    self.emit(RemoteChangeEvent::FileUpdated {
                        node: node.clone(),
                        version: version.clone(),
                        rel_path,
                    });
                    return Ok(ApplyOpOutcome::Applied { conflicted: false });
                }
                Err(TmError::NotFound(_)) => return Ok(ApplyOpOutcome::DeferredParentMissing),
                Err(TmError::Conflict(_)) | Err(TmError::AlreadyExists(_)) => {
                    let parent_id = node.parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
                    let unique_name = self.pick_unique_conflict_name(
                        parent_id,
                        &node.name,
                        remote_device_name,
                        &date_ymd,
                    )?;
                    let mut renamed = node.clone();
                    renamed.name = unique_name;
                    self.db
                        .apply_remote_file_version(&renamed, version, blobs, extents, true)?;
                    let rel_path = self.capture_rel_path(renamed.node_id);
                    self.emit(RemoteChangeEvent::FileUpdated {
                        node: renamed,
                        version: version.clone(),
                        rel_path,
                    });
                    return Ok(ApplyOpOutcome::Applied { conflicted: true });
                }
                Err(err) => return Err(err),
            }
        };

        // Determine effective node metadata respecting concurrent Edit vs SoftDelete convergence:
        // SoftDelete wins only if strictly greater Lamport clock; Edit wins at equal or greater clock.
        let keep_trashed =
            local_node.deleted_at.is_some() && node.lamport_clock < local_node.lamport_clock;
        let effective_node = if keep_trashed {
            let mut preserved = node.clone();
            preserved.parent_id = local_node.parent_id;
            preserved.deleted_at = local_node.deleted_at;
            preserved.orig_parent_id = local_node.orig_parent_id;
            preserved.lamport_clock = local_node.lamport_clock;
            preserved
        } else {
            node.clone()
        };

        let local_vid = local_node.current_version_id;
        // Fast-forward when no divergence from base version or duplicate replay.
        if local_vid.is_none()
            || local_vid == base_version_id
            || local_vid == Some(version.version_id)
        {
            let applied_node = match self.db.apply_remote_file_version(
                &effective_node,
                version,
                blobs,
                extents,
                true,
            ) {
                Ok(()) => effective_node,
                Err(TmError::NotFound(_)) => return Ok(ApplyOpOutcome::DeferredParentMissing),
                Err(TmError::Conflict(_)) | Err(TmError::AlreadyExists(_)) => {
                    let parent_id = effective_node.parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
                    let unique_name = self.pick_unique_conflict_name(
                        parent_id,
                        &effective_node.name,
                        remote_device_name,
                        &date_ymd,
                    )?;
                    let mut renamed = effective_node;
                    renamed.name = unique_name;
                    self.db
                        .apply_remote_file_version(&renamed, version, blobs, extents, true)?;
                    renamed
                }
                Err(err) => return Err(err),
            };
            if applied_node.deleted_at.is_none() {
                let rel_path = self.capture_rel_path(applied_node.node_id);
                self.emit(RemoteChangeEvent::FileUpdated {
                    node: applied_node,
                    version: version.clone(),
                    rel_path,
                });
            }
            return Ok(ApplyOpOutcome::Applied { conflicted: false });
        }

        let Some(local_vid) = local_vid else {
            return Ok(ApplyOpOutcome::Applied { conflicted: false });
        };
        let Some(local_ver) = self.db.get_version(local_vid)? else {
            self.db
                .apply_remote_file_version(&effective_node, version, blobs, extents, true)?;
            return Ok(ApplyOpOutcome::Applied { conflicted: false });
        };

        // Identical content hash is not a real conflict (also makes deterministic conflict-copy
        // OpLogs broadcast by both sides completely idempotent).
        if local_ver.content_hash == version.content_hash {
            if (version.mtime, version.version_id) > (local_ver.mtime, local_ver.version_id) {
                let _ = self.db.apply_remote_file_version(
                    &effective_node,
                    version,
                    blobs,
                    extents,
                    true,
                );
            }
            return Ok(ApplyOpOutcome::Applied { conflicted: false });
        }

        // Conflict detected! Deterministic winner: higher mtime, tie-broken by device_id.
        let remote_wins = (version.mtime, remote_device_id.to_hyphenated())
            > (local_ver.mtime, local_ver.device_id.to_hyphenated());
        let now_ms = unix_now_ms();
        let parent_id = local_node.parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
        let lamport = self.db.next_lamport_clock()?;
        let losing_version_id = if remote_wins {
            local_ver.version_id
        } else {
            version.version_id
        };
        // Deterministic conflict-copy NodeId shared by both sides so concurrent conflict resolution
        // on 2 devices converges to a single copy and never spawns nested double conflict copies.
        let copy_node_id = deterministic_conflict_copy_node_id(local_node.node_id, losing_version_id);

        let existing_copy = self.db.get_node(copy_node_id)?;
        let (copy_node, created_copy_info) = if remote_wins {
            // Preserve local version as a conflict copy node AND keep it in node_versions history.
            let local_extents = self.db.get_version_extents(local_ver.version_id)?;
            let mut local_blobs = Vec::new();
            for ext in &local_extents {
                if let Some(b) = self.db.get_blob(ext.blob_id)?
                    && !local_blobs.iter().any(|x: &Blob| x.blob_id == b.blob_id)
                {
                    local_blobs.push(b);
                }
            }
            let (copy, created) = if let Some(ex) = existing_copy {
                (ex, None)
            } else {
                let copy_name = self.pick_unique_conflict_name(
                    parent_id,
                    &local_node.name,
                    local_device_name,
                    &date_ymd,
                )?;
                let (copy, copy_ver) = self.db.upsert_file_version(
                    Some(copy_node_id),
                    parent_id,
                    &copy_name,
                    local_ver.content_hash,
                    local_ver.plain_size,
                    local_ver.mtime,
                    local_ver.device_id,
                    now_ms,
                    lamport,
                    &local_blobs,
                    &local_extents,
                )?;
                (copy, Some((copy_ver, local_blobs)))
            };
            self.db
                .apply_remote_file_version(&effective_node, version, blobs, extents, true)?;
            if effective_node.deleted_at.is_none() {
                let rel_path = self.capture_rel_path(effective_node.node_id);
                self.emit(RemoteChangeEvent::FileUpdated {
                    node: effective_node,
                    version: version.clone(),
                    rel_path,
                });
            }
            (copy, created)
        } else {
            // Local wins: keep remote version in node_versions history AND emit conflict copy.
            self.db
                .apply_remote_file_version(&effective_node, version, blobs, extents, false)?;
            let (copy, created) = if let Some(ex) = existing_copy {
                (ex, None)
            } else {
                let copy_name = self.pick_unique_conflict_name(
                    parent_id,
                    &local_node.name,
                    remote_device_name,
                    &date_ymd,
                )?;
                let (copy, copy_ver) = self.db.upsert_file_version(
                    Some(copy_node_id),
                    parent_id,
                    &copy_name,
                    version.content_hash,
                    version.plain_size,
                    version.mtime,
                    version.device_id,
                    now_ms,
                    lamport,
                    blobs,
                    extents,
                )?;
                (copy, Some((copy_ver, blobs.to_vec())))
            };
            (copy, created)
        };

        if let Some((copy_version, copy_blobs)) = created_copy_info {
            let copy_rel_path = self.capture_rel_path(copy_node.node_id);
            self.emit(RemoteChangeEvent::FileUpdated {
                node: copy_node.clone(),
                version: copy_version.clone(),
                rel_path: copy_rel_path,
            });
            let copy_extents = self.db.get_version_extents(copy_version.version_id)?;
            let _ = self.db.enqueue_sync_op(
                &SyncOp::UpsertFile {
                    node: copy_node.clone(),
                    version: copy_version,
                    extents: copy_extents,
                    blobs: copy_blobs,
                    base_version_id: None,
                },
                now_ms,
            );
        }

        self.db.upsert_sync_conflict(&SyncConflict {
            conflict_id: ConflictId::new(),
            node_id: local_node.node_id,
            file_name: local_node.name.clone(),
            local_version_id: local_ver.version_id,
            remote_version_id: version.version_id,
            remote_device_name: remote_device_name.to_string(),
            conflict_copy_node_id: Some(copy_node.node_id),
            detected_at: now_ms,
            resolution: ConflictResolution::Unresolved,
        })?;

        self.activity.record(
            ActivityKind::Conflict,
            format!("Conflict on {}", local_node.name),
            Some(format!("Kept copy as {}", copy_node.name)),
            Some(local_node.node_id),
        );
        Ok(ApplyOpOutcome::Applied { conflicted: true })
    }

    /// Resolves a recorded sync conflict by applying the winning version and/or trashing the copy.
    pub fn resolve_conflict(
        &self,
        conflict_id: ConflictId,
        resolution: ConflictResolution,
        versions: &VersionManager,
        trash: &TrashManager,
    ) -> Result<SyncConflict> {
        if resolution == ConflictResolution::Unresolved {
            return Err(TmError::InvalidInput(
                "conflict resolution cannot be set back to unresolved".into(),
            ));
        }
        let mut conflict = self
            .db
            .list_sync_conflicts(false)?
            .into_iter()
            .find(|c| c.conflict_id == conflict_id)
            .ok_or_else(|| TmError::NotFound(format!("conflict {conflict_id}")))?;

        match resolution {
            ConflictResolution::KeptBoth => {}
            ConflictResolution::KeptLocal => {
                let _ = versions.restore_version(conflict.node_id, conflict.local_version_id)?;
                if let Some(copy_id) = conflict.conflict_copy_node_id
                    && self
                        .db
                        .get_node(copy_id)?
                        .is_some_and(|n| n.deleted_at.is_none())
                {
                    let _ = trash.delete_node(copy_id)?;
                }
            }
            ConflictResolution::KeptRemote => {
                let _ = versions.restore_version(conflict.node_id, conflict.remote_version_id)?;
                if let Some(copy_id) = conflict.conflict_copy_node_id
                    && self
                        .db
                        .get_node(copy_id)?
                        .is_some_and(|n| n.deleted_at.is_none())
                {
                    let _ = trash.delete_node(copy_id)?;
                }
            }
            ConflictResolution::Unresolved => {}
        }

        self.db.resolve_sync_conflict(conflict_id, resolution)?;
        conflict.resolution = resolution;
        self.activity.record(
            ActivityKind::Conflict,
            format!("Resolved conflict on {}", conflict.file_name),
            Some(format!("{resolution:?}")),
            Some(conflict.node_id),
        );
        Ok(conflict)
    }

    /// Exports the 6 catalog tables as `tm2-snap-<watermark>.tm2db` at a consistent read watermark,
    /// uploads it to Telegram, and prunes older snapshots beyond `snapshot_keep_count`.
    pub async fn create_checkpoint_snapshot(&self) -> Result<BackupSnapshotInfo> {
        let (primary_ch, transport) = self.primary_channel_and_transport()?;
        let (watermark, bytes) = self
            .db
            .export_catalog_snapshot_at_current_watermark(&self.keys, &self.vault_salt)?;
        let file_name = format!("{SNAPSHOT_FILE_PREFIX}{watermark}{SNAPSHOT_FILE_EXT}");
        let cfg = self.db.load_local_config()?.unwrap_or_default();
        let mut req = UploadRequest::new(file_name.clone(), "tm2-snapshot", bytes.len() as u64);
        req.threads = cfg.upload_threads.min(2);

        let doc = transport
            .upload_blob(primary_ch, req, Box::new(std::io::Cursor::new(bytes)))
            .await?;
        let now_ms = unix_now_ms();
        let _ = self.db.set_local_kv("sync.last_snapshot_at", &now_ms.to_string());

        let info = BackupSnapshotInfo {
            tg_msg_id: doc.msg_id,
            file_name,
            watermark_msg_id: watermark,
            cipher_size: doc.size,
            created_at: now_ms,
            account_id: self.tg_pool.primary().map(|(id, _)| id),
        };

        // Keep only the latest `snapshot_keep_count` snapshots.
        let keep = self.db.load_vault_settings()?.snapshot_keep_count as usize;
        if keep > 0 {
            let mut existing = self.list_snapshots().await?;
            existing.sort_by_key(|a| std::cmp::Reverse(a.tg_msg_id));
            if existing.len() > keep {
                let stale_ids: Vec<i64> = existing[keep..].iter().map(|s| s.tg_msg_id).collect();
                if let Err(err) = transport.delete_messages(primary_ch, &stale_ids).await {
                    warn!(error = %err, "failed to prune old .tm2db snapshots");
                }
            }
        }

        self.activity.record(
            ActivityKind::Backup,
            format!("Created snapshot {}", info.file_name),
            Some(format!("{} bytes (watermark {watermark})", info.cipher_size)),
            None,
        );
        Ok(info)
    }

    /// Lists `.tm2db` checkpoint snapshots stored on the Primary channel (newest first).
    pub async fn list_snapshots(&self) -> Result<Vec<BackupSnapshotInfo>> {
        let (primary_ch, transport) = self.primary_channel_and_transport()?;
        let filter = ListDocsFilter {
            prefix: Some(SNAPSHOT_FILE_PREFIX.to_string()),
            min_msg_id: 0,
            max_msg_id: 0,
            limit: 0,
        };
        let docs = transport.list_channel_docs(primary_ch, &filter).await?;
        let acc_id = self.tg_pool.primary().map(|(id, _)| id);
        let mut out: Vec<BackupSnapshotInfo> = docs
            .into_iter()
            .filter(|d| d.file_name.ends_with(SNAPSHOT_FILE_EXT))
            .map(|d| {
                let watermark_msg_id = parse_snapshot_watermark(&d.file_name).unwrap_or(0);
                BackupSnapshotInfo {
                    tg_msg_id: d.msg_id,
                    file_name: d.file_name,
                    watermark_msg_id,
                    cipher_size: d.size,
                    created_at: d.date.saturating_mul(1_000),
                    account_id: acc_id,
                }
            })
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.tg_msg_id));
        Ok(out)
    }

    /// Restores the catalog from a `.tm2db` snapshot message ID (preserving all local-only tables),
    /// saves its watermark, and replays all OpLog messages with `msg_id > watermark_msg_id`.
    pub async fn restore_from_snapshot(
        &self,
        snapshot_msg_id: i64,
        passphrase: &str,
    ) -> Result<(SnapshotImportReport, SyncPullReport)> {
        let (primary_ch, transport) = self.primary_channel_and_transport()?;
        let meta = transport.refresh_doc_meta(primary_ch, snapshot_msg_id).await?;
        let bytes = transport.download_full(primary_ch, &meta.locator()).await?;
        let report = self.db.import_catalog_snapshot_for_channel(
            &bytes,
            passphrase,
            Some(primary_ch.channel_id),
        )?;
        self.db.save_watermark_msg_id(report.watermark_msg_id)?;
        // Clear `sync_applied` above watermark so delta OpLogs replay completely on restore.
        let _ = self.db.delete_sync_applied_above(report.watermark_msg_id)?;

        // Replay delta OpLogs strictly after the snapshot's watermark.
        let pull = self.pull_remote_ops().await?;
        self.activity.record(
            ActivityKind::Backup,
            format!("Restored snapshot {}", meta.file_name),
            Some(format!(
                "{} nodes + {} replayed op(s)",
                report.nodes_imported, pull.ops_applied
            )),
            None,
        );
        Ok((report, pull))
    }

    /// Returns the live multi-device `SyncStatus` summary for the dashboard.
    pub fn sync_status(&self) -> Result<SyncStatus> {
        let cfg = self.db.load_local_config()?.unwrap_or_default();
        let stats = self.db.vault_stats()?;
        let applied_op_files = self.db.list_sync_applied(10_000)?.len() as u64;
        let last_sync_at = self
            .db
            .get_local_kv("sync.last_at")?
            .and_then(|s| s.parse::<i64>().ok());
        let last_snapshot_at = self
            .db
            .get_local_kv("sync.last_snapshot_at")?
            .and_then(|s| s.parse::<i64>().ok());
        let connected = self
            .tg_pool
            .primary()
            .is_some_and(|(_, t)| t.connection_state().is_connected());

        Ok(SyncStatus {
            device_id: cfg.device_id,
            device_name: cfg.device_name,
            last_watermark_msg_id: self.db.load_watermark_msg_id()?,
            pending_outbox_ops: stats.pending_outbox_ops,
            applied_op_files,
            unresolved_conflicts: stats.unresolved_conflicts,
            last_sync_at,
            last_snapshot_at,
            paused: cfg.sync_paused,
            connected,
            last_error: None,
        })
    }

    fn primary_channel_and_transport(&self) -> Result<(ChannelRef, Arc<dyn tm_tg::TgTransport>)> {
        let Some((primary_id, transport)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        Ok((ChannelRef::new(acc.channel_id, acc.channel_access_hash), transport))
    }

    fn emit(&self, event: RemoteChangeEvent) {
        if let Some(hook) = &self.remote_hook {
            hook(event);
        }
    }
}

/// Parses `tm2-snap-<watermark>.tm2db` -> `Some(watermark)`.
pub fn parse_snapshot_watermark(file_name: &str) -> Option<i64> {
    file_name
        .strip_prefix(SNAPSHOT_FILE_PREFIX)?
        .strip_suffix(SNAPSHOT_FILE_EXT)?
        .parse::<i64>()
        .ok()
}

fn sync_op_lamport_clock(op: &SyncOp) -> Option<i64> {
    match op {
        SyncOp::CreateDir { node } | SyncOp::UpsertFile { node, .. } => Some(node.lamport_clock),
        SyncOp::MoveOrRename { lamport_clock, .. }
        | SyncOp::SoftDelete { lamport_clock, .. }
        | SyncOp::Restore { lamport_clock, .. }
        | SyncOp::HardDelete { lamport_clock, .. }
        | SyncOp::PruneVersion { lamport_clock, .. } => Some(*lamport_clock),
        SyncOp::RelocatePackExtents { .. } => None,
    }
}

/// Derives a deterministic RFC 4122 UUIDv4-shaped `NodeId` from `(node_id, losing_version_id)`
/// using BLAKE3 so two devices resolving the same conflict independently converge on the same copy.
pub(crate) fn deterministic_conflict_copy_node_id(
    node_id: NodeId,
    losing_version_id: VersionId,
) -> NodeId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"telemount:conflict-copy:v1:");
    hasher.update(node_id.as_uuid().as_bytes());
    hasher.update(b":");
    hasher.update(losing_version_id.as_uuid().as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    bytes[6] = (bytes[6] & 0x0F) | 0x40;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    NodeId::from_uuid(uuid::Uuid::from_bytes(bytes))
}
