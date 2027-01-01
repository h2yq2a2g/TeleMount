//! Single soft-delete Trash manager with temp/junk filtering (`IgnoreMatcher`).

use std::sync::Arc;

use tm_core::{
    ActivityKind, IgnoreMatcher, Node, NodeId, Result, SyncOp, SyncState, TmError, TrashEntry,
};
use tm_db::{Database, OrphanPurgeResult};

use crate::activity::ActivityLog;
use crate::sync::{RemoteChangeEvent, RemoteChangeHook};
use crate::time_util::unix_now_ms;

/// Outcome of emptying the Trash (true deleted item count + orphan blob purge summary).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmptyTrashResult {
    pub removed_items: u64,
    pub purge: OrphanPurgeResult,
}

/// Outcome of deleting a node via the single Trash policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteOutcome {
    /// Temp/junk file or never-synced dirty file was permanently removed without entering Trash.
    HardDeletedBypassTrash,
    /// Synced node was soft-deleted into the single Trash.
    MovedToTrash,
}

/// Manages soft-deletes, temp/junk bypass, Trash listing, Restore, and expiry purging.
pub struct TrashManager {
    db: Arc<Database>,
    matcher: IgnoreMatcher,
    activity: Arc<ActivityLog>,
    remote_hook: Option<RemoteChangeHook>,
}

impl TrashManager {
    pub fn new(
        db: Arc<Database>,
        activity: Arc<ActivityLog>,
        remote_hook: Option<RemoteChangeHook>,
    ) -> Self {
        Self {
            db,
            matcher: IgnoreMatcher::default_trash(),
            activity,
            remote_hook,
        }
    }

    fn emit(&self, evt: RemoteChangeEvent) {
        if let Some(hook) = &self.remote_hook {
            hook(evt);
        }
    }

    fn capture_rel_path(&self, node_id: NodeId) -> String {
        self.db
            .get_node_path(node_id)
            .map(|p| p.trim_start_matches('/').to_string())
            .unwrap_or_default()
    }

    /// Deletes `node_id` following the Single Trash policy and emitting `RemoteChangeEvent`
    /// notifications so CfApi updates local placeholders (used by UI / LocalSync / remote callers).
    /// - Temp/junk files (`~$*`, `*.tmp`, `*.part`, `Thumbs.db`, etc.) or never-synced dirty files
    ///   are permanently removed immediately (never polluting Trash or Telegram).
    /// - Synced files/directories are soft-deleted (`deleted_at = now`, `orig_parent_id`).
    pub fn delete_node(&self, node_id: NodeId) -> Result<DeleteOutcome> {
        self.delete_node_with_hook(node_id, true)
    }

    /// Deletes `node_id` originating from a local Explorer/CfApi delete or move-out-of-sync-root,
    /// suppressing the `RemoteChangeEvent` callback so CfApi does not delete the folder/file on disk
    /// before `ACK_RENAME`/`ACK_DELETE` completes.
    pub fn delete_node_local(&self, node_id: NodeId) -> Result<DeleteOutcome> {
        self.delete_node_with_hook(node_id, false)
    }

    /// Deletes `node_id` following the Single Trash policy, optionally emitting `RemoteChangeEvent`.
    pub fn delete_node_with_hook(
        &self,
        node_id: NodeId,
        emit_remote_hook: bool,
    ) -> Result<DeleteOutcome> {
        let node = self
            .db
            .get_node(node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        let was_active =
            node.deleted_at.is_none() && self.db.is_node_active(node_id).unwrap_or(false);
        let rel_path = if emit_remote_hook && was_active {
            self.capture_rel_path(node_id)
        } else {
            String::new()
        };
        let now_ms = unix_now_ms();
        let local_state = self.db.get_local_node_state(node_id)?;
        let never_synced_dirty = !node.is_dir
            && node.current_version_id.is_none()
            && local_state
                .as_ref()
                .is_some_and(|s| matches!(s.sync_state, SyncState::Dirty | SyncState::Error));
        let is_junk = !node.is_dir && self.matcher.is_ignored_str(&node.name);

        if is_junk || never_synced_dirty {
            let deleted_ids = self.db.hard_delete_node_returning_ids(node_id)?;
            let _ = self.db.delete_local_node_states_for_ids(&deleted_ids);
            if is_junk && node.current_version_id.is_some() {
                let lamport = self.db.next_lamport_clock()?;
                self.db.enqueue_sync_op(
                    &SyncOp::HardDelete {
                        node_id,
                        lamport_clock: lamport,
                    },
                    now_ms,
                )?;
            }
            let _ = self.db.purge_orphan_blobs_and_enqueue_deletes(now_ms)?;
            if emit_remote_hook && was_active && !rel_path.is_empty() {
                self.emit(RemoteChangeEvent::HardDeleted {
                    node_id,
                    rel_path,
                    is_dir: node.is_dir,
                });
            }
            return Ok(DeleteOutcome::HardDeletedBypassTrash);
        }

        let lamport = self.db.next_lamport_clock()?;
        let trashed = self.db.soft_delete_node(node_id, now_ms, lamport)?;
        self.db.enqueue_sync_op(
            &SyncOp::SoftDelete {
                node_id,
                orig_parent_id: trashed.orig_parent_id,
                deleted_at: now_ms,
                lamport_clock: lamport,
            },
            now_ms,
        )?;
        self.activity.record(
            ActivityKind::Delete,
            format!("Moved {} to Trash", trashed.name),
            None,
            Some(node_id),
        );
        if emit_remote_hook && was_active && !rel_path.is_empty() {
            self.emit(RemoteChangeEvent::SoftDeleted {
                node_id,
                rel_path,
                is_dir: node.is_dir,
            });
        }
        Ok(DeleteOutcome::MovedToTrash)
    }

    /// Lists all trashed nodes with their original parent path, logical size, and expiration time.
    pub fn list_trash(&self) -> Result<Vec<TrashEntry>> {
        let settings = self.db.load_vault_settings()?;
        let retention_ms = (settings.trash_retention_days as i64).saturating_mul(86_400_000);
        let nodes = self.db.list_trash()?;
        let mut out = Vec::with_capacity(nodes.len());

        for n in nodes {
            let deleted_at = n.deleted_at.unwrap_or(0);
            let orig_parent_path = match n.orig_parent_id {
                Some(pid) => self
                    .db
                    .get_node_path(pid)
                    .unwrap_or_else(|_| "/".to_string()),
                None => "/".to_string(),
            };
            let plain_size = match n.current_version_id {
                Some(vid) => self
                    .db
                    .get_version(vid)?
                    .map(|v| v.plain_size)
                    .unwrap_or(0),
                None => 0,
            };
            out.push(TrashEntry {
                node_id: n.node_id,
                name: n.name,
                is_dir: n.is_dir,
                plain_size,
                orig_parent_id: n.orig_parent_id,
                orig_parent_path,
                deleted_at,
                expires_at: deleted_at.saturating_add(retention_ms),
            });
        }
        Ok(out)
    }

    /// Restores a trashed node back to its original parent (or root if unavailable).
    pub fn restore_from_trash(&self, node_id: NodeId) -> Result<Node> {
        let now_ms = unix_now_ms();
        let lamport = self.db.next_lamport_clock()?;
        let restored = self.db.restore_node(node_id, None, None, now_ms, lamport)?;
        let rel_path = self.capture_rel_path(node_id);
        self.db.enqueue_sync_op(
            &SyncOp::Restore {
                node_id,
                parent_id: restored.parent_id,
                name: restored.name.clone(),
                lamport_clock: lamport,
                updated_at: now_ms,
            },
            now_ms,
        )?;
        self.activity.record(
            ActivityKind::Restore,
            format!("Restored {} from Trash", restored.name),
            None,
            Some(node_id),
        );
        if !rel_path.is_empty() {
            self.emit(RemoteChangeEvent::Restored {
                node: restored.clone(),
                rel_path,
            });
        }
        Ok(restored)
    }

    /// Permanently deletes a single node, emits `HardDelete` OpLog, and purges zero-ref blobs.
    ///
    /// Never emits `RemoteChangeEvent::HardDeleted` when the node was already trashed (`deleted_at.is_some()`)
    /// or inside a trashed folder, preventing unlinking an active same-named file or folder on disk.
    pub fn hard_delete(&self, node_id: NodeId) -> Result<OrphanPurgeResult> {
        self.hard_delete_with_hook(node_id, true)
    }

    /// Permanently deletes a single node with an explicit `emit_remote_hook` toggle.
    pub fn hard_delete_with_hook(
        &self,
        node_id: NodeId,
        emit_remote_hook: bool,
    ) -> Result<OrphanPurgeResult> {
        let now_ms = unix_now_ms();
        let existing = self.db.get_node(node_id)?;
        let was_active = existing.as_ref().is_some_and(|n| n.deleted_at.is_none())
            && self.db.is_node_active(node_id).unwrap_or(false);
        let rel_path = if emit_remote_hook && was_active {
            self.capture_rel_path(node_id)
        } else {
            String::new()
        };
        let is_dir = existing.as_ref().is_some_and(|n| n.is_dir);
        let name = existing
            .map(|n| n.name)
            .unwrap_or_else(|| node_id.to_hyphenated());
        let lamport = self.db.next_lamport_clock()?;
        let deleted_ids = self.db.hard_delete_node_returning_ids(node_id)?;
        let _ = self.db.delete_local_node_states_for_ids(&deleted_ids);
        self.db.enqueue_sync_op(
            &SyncOp::HardDelete {
                node_id,
                lamport_clock: lamport,
            },
            now_ms,
        )?;
        let purge = self.db.purge_orphan_blobs_and_enqueue_deletes(now_ms)?;
        self.activity.record(
            ActivityKind::Delete,
            format!("Permanently deleted {name}"),
            Some(format!("{} orphan blob(s) queued", purge.deleted_blobs)),
            Some(node_id),
        );
        if emit_remote_hook && was_active && !rel_path.is_empty() && !deleted_ids.is_empty() {
            self.emit(RemoteChangeEvent::HardDeleted {
                node_id,
                rel_path,
                is_dir,
            });
        }
        Ok(purge)
    }

    /// Permanently empties all entries in Trash and purges newly orphaned blobs.
    ///
    /// Never emits `RemoteChangeEvent::HardDeleted` because every trashed entry already had
    /// its disk placeholder removed on `SoftDelete`.
    pub fn empty_trash(&self) -> Result<EmptyTrashResult> {
        let now_ms = unix_now_ms();
        let deleted_ids = self.db.empty_trash_returning_ids()?;
        let _ = self.db.delete_local_node_states_for_ids(&deleted_ids);
        for &id in &deleted_ids {
            let lamport = self.db.next_lamport_clock()?;
            self.db.enqueue_sync_op(
                &SyncOp::HardDelete {
                    node_id: id,
                    lamport_clock: lamport,
                },
                now_ms,
            )?;
        }
        let purge = self.db.purge_orphan_blobs_and_enqueue_deletes(now_ms)?;
        let removed_items = deleted_ids.len() as u64;
        if removed_items > 0 || purge.deleted_blobs > 0 {
            self.activity.record(
                ActivityKind::Delete,
                format!("Emptied Trash ({removed_items} item(s))"),
                Some(format!("{} orphan blob(s) queued", purge.deleted_blobs)),
                None,
            );
        }
        Ok(EmptyTrashResult {
            removed_items,
            purge,
        })
    }

    /// Automatically hard-deletes trashed entries older than `vault_settings.trash_retention_days`.
    ///
    /// Never emits `RemoteChangeEvent::HardDeleted` because expired Trash entries already had
    /// their disk placeholders removed on `SoftDelete`.
    pub fn purge_expired_trash(&self) -> Result<OrphanPurgeResult> {
        let settings = self.db.load_vault_settings()?;
        if settings.trash_retention_days == 0 {
            return Ok(OrphanPurgeResult {
                deleted_blobs: 0,
                reclaimed_bytes: 0,
                queued_tg_deletes: 0,
            });
        }
        let now_ms = unix_now_ms();
        let cutoff = now_ms.saturating_sub((settings.trash_retention_days as i64) * 86_400_000);
        let expired: Vec<Node> = self
            .db
            .list_trash()?
            .into_iter()
            .filter(|n| n.deleted_at.is_some_and(|ts| ts < cutoff))
            .collect();
        for node in &expired {
            let deleted_ids = self.db.hard_delete_node_returning_ids(node.node_id)?;
            if !deleted_ids.is_empty() {
                let _ = self.db.delete_local_node_states_for_ids(&deleted_ids);
                let lamport = self.db.next_lamport_clock()?;
                self.db.enqueue_sync_op(
                    &SyncOp::HardDelete {
                        node_id: node.node_id,
                        lamport_clock: lamport,
                    },
                    now_ms,
                )?;
            }
        }
        self.db.purge_orphan_blobs_and_enqueue_deletes(now_ms)
    }
}
