//! File Version History listing, instant restore, copy download, and retention pruning.

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use tm_core::{
    ActivityKind, Node, NodeId, Result, SyncOp, TG_GET_FILE_CHUNK_SIZE, TmError, VersionEntry,
    VersionId,
};
use tm_db::Database;

use crate::activity::ActivityLog;
use crate::reader::VaultReader;
use crate::sync::{RemoteChangeEvent, RemoteChangeHook};
use crate::time_util::unix_now_ms;

/// High-level manager for zero-overhead immutable file version history.
pub struct VersionManager {
    db: Arc<Database>,
    reader: Arc<VaultReader>,
    activity: Arc<ActivityLog>,
    remote_hook: Option<RemoteChangeHook>,
}

impl VersionManager {
    pub fn new(
        db: Arc<Database>,
        reader: Arc<VaultReader>,
        activity: Arc<ActivityLog>,
        remote_hook: Option<RemoteChangeHook>,
    ) -> Self {
        Self {
            db,
            reader,
            activity,
            remote_hook,
        }
    }

    /// Lists all versions for `node_id` (newest first) ready for the Tauri Version Browser.
    pub fn list_versions(&self, node_id: NodeId) -> Result<Vec<VersionEntry>> {
        let node = self
            .db
            .get_node(node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        let local_cfg = self.db.load_local_config()?;
        let versions = self.db.list_versions(node_id)?;
        let out = versions
            .into_iter()
            .map(|v| {
                let device_name = match &local_cfg {
                    Some(cfg) if cfg.device_id == v.device_id => cfg.device_name.clone(),
                    _ => {
                        let s = v.device_id.to_hyphenated();
                        format!("Device-{}", &s[..8.min(s.len())])
                    }
                };
                VersionEntry {
                    version_id: v.version_id,
                    node_id: v.node_id,
                    name: node.name.clone(),
                    plain_size: v.plain_size,
                    mtime: v.mtime,
                    created_at: v.created_at,
                    device_id: v.device_id,
                    device_name,
                    is_current: node.current_version_id == Some(v.version_id),
                }
            })
            .collect();
        Ok(out)
    }

    /// Restores a previous version immediately by minting a new `NodeVersion` at `now_ms`
    /// reusing the old version's `content_hash` and extents (0 bytes transferred, wins conflict order).
    pub fn restore_version(&self, node_id: NodeId, version_id: VersionId) -> Result<Node> {
        let now_ms = unix_now_ms();
        let prev_node = self
            .db
            .get_node(node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        let old_version = self
            .db
            .get_version(version_id)?
            .ok_or_else(|| TmError::NotFound(format!("version {version_id}")))?;
        if old_version.node_id != node_id {
            return Err(TmError::InvalidInput(format!(
                "version {version_id} does not belong to node {node_id}"
            )));
        }
        let base_version_id = prev_node.current_version_id;
        let parent_id = prev_node.parent_id.unwrap_or(tm_db::ROOT_NODE_ID);
        let device_id = self
            .db
            .load_local_config()?
            .map(|c| c.device_id)
            .unwrap_or(old_version.device_id);
        let extents = self.db.get_version_extents(version_id)?;
        let mut blobs = Vec::new();
        for ext in &extents {
            if let Some(b) = self.db.get_blob(ext.blob_id)?
                && !blobs.iter().any(|x: &tm_core::Blob| x.blob_id == b.blob_id)
            {
                blobs.push(b);
            }
        }
        let lamport = self.db.next_lamport_clock()?;
        let (updated, new_version) = self.db.upsert_file_version(
            Some(node_id),
            parent_id,
            &prev_node.name,
            old_version.content_hash,
            old_version.plain_size,
            now_ms,
            device_id,
            now_ms,
            lamport,
            &blobs,
            &extents,
        )?;
        let new_extents = self.db.get_version_extents(new_version.version_id)?;
        self.db.enqueue_sync_op(
            &SyncOp::UpsertFile {
                node: updated.clone(),
                version: new_version.clone(),
                extents: new_extents,
                blobs,
                base_version_id,
            },
            now_ms,
        )?;
        self.activity.record(
            ActivityKind::Restore,
            format!("Restored version of {}", updated.name),
            Some(format!("version {version_id} -> {}", new_version.version_id)),
            Some(node_id),
        );
        if let Some(hook) = &self.remote_hook {
            let rel_path = self
                .db
                .get_node_path(node_id)
                .map(|p| p.trim_start_matches('/').to_string())
                .unwrap_or_default();
            if !rel_path.is_empty() {
                hook(RemoteChangeEvent::FileUpdated {
                    node: updated.clone(),
                    version: new_version,
                    rel_path,
                });
            }
        }
        Ok(updated)
    }

    /// Downloads any historical version to an arbitrary local destination path using
    /// a unique sibling temp file + atomic rename, verifying `expected_node_id` if provided.
    pub async fn download_version_to_path(
        &self,
        version_id: VersionId,
        dest_path: &Path,
    ) -> Result<u64> {
        self.download_node_version_to_path(None, version_id, dest_path)
            .await
    }

    /// Downloads a historical version belonging to `expected_node_id` (if `Some`) to `dest_path`.
    pub async fn download_node_version_to_path(
        &self,
        expected_node_id: Option<NodeId>,
        version_id: VersionId,
        dest_path: &Path,
    ) -> Result<u64> {
        let version = self
            .db
            .get_version(version_id)?
            .ok_or_else(|| TmError::NotFound(format!("version {version_id}")))?;
        if let Some(expected) = expected_node_id
            && version.node_id != expected
        {
            return Err(TmError::InvalidInput(format!(
                "version {version_id} does not belong to node {expected}"
            )));
        }

        let dest = dest_path.to_path_buf();
        let file_name = dest
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "version".to_string());
        let tmp_name = format!("{file_name}.{}.tm2dl.tmp", NodeId::new().to_hyphenated());
        let tmp_path = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.join(&tmp_name))
            .unwrap_or_else(|| Path::new(&tmp_name).to_path_buf());

        let tmp_create = tmp_path.clone();
        let dest_parent = dest.parent().map(Path::to_path_buf);
        let mut file = tokio::task::spawn_blocking(move || -> std::result::Result<File, TmError> {
            if let Some(parent) = dest_parent
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            Ok(File::create(&tmp_create)?)
        })
        .await
        .map_err(|e| TmError::Internal(format!("version temp create failed: {e}")))??;

        let mut offset = 0u64;
        let stream_res: Result<File> = async {
            while offset < version.plain_size {
                let take = (version.plain_size - offset).min(TG_GET_FILE_CHUNK_SIZE as u64);
                let chunk = self
                    .reader
                    .read_version_range(version_id, offset, take)
                    .await?;
                if chunk.is_empty() {
                    return Err(TmError::InvalidFormat(format!(
                        "short version download: expected {} bytes, stopped at {offset}",
                        version.plain_size
                    )));
                }
                let len = chunk.len() as u64;
                file = tokio::task::spawn_blocking(move || -> std::result::Result<File, TmError> {
                    file.write_all(&chunk)?;
                    Ok(file)
                })
                .await
                .map_err(|e| TmError::Internal(format!("version write failed: {e}")))??;
                offset = offset.saturating_add(len);
            }
            if offset != version.plain_size {
                return Err(TmError::InvalidFormat(format!(
                    "short version download: expected {} bytes, wrote {offset}",
                    version.plain_size
                )));
            }
            Ok(file)
        }
        .await;

        let file = match stream_res {
            Ok(f) => f,
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(err);
            }
        };

        let tmp_fin = tmp_path.clone();
        let dest_fin = dest;
        let finish_res = tokio::task::spawn_blocking(move || -> std::result::Result<(), TmError> {
            let mut f = file;
            f.flush()?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp_fin, &dest_fin)?;
            Ok(())
        })
        .await
        .map_err(|e| TmError::Internal(format!("version finalize failed: {e}")))?;

        if let Err(err) = finish_res {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(err);
        }
        Ok(offset)
    }

    /// Prunes non-current versions exceeding `vault_settings.max_versions` or `version_retention_days`.
    pub fn prune_versions(&self) -> Result<Vec<VersionId>> {
        let settings = self.db.load_vault_settings()?;
        let now_ms = unix_now_ms();
        let pruned = self.db.prune_versions(
            settings.max_versions,
            settings.version_retention_days,
            now_ms,
        )?;
        for vid in &pruned {
            let lamport = self.db.next_lamport_clock()?;
            self.db.enqueue_sync_op(
                &SyncOp::PruneVersion {
                    version_id: *vid,
                    lamport_clock: lamport,
                },
                now_ms,
            )?;
        }
        if !pruned.is_empty() {
            self.activity.record(
                ActivityKind::Maintenance,
                format!("Pruned {} old version(s)", pruned.len()),
                None,
                None,
            );
        }
        Ok(pruned)
    }
}
