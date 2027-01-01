//! Encrypted `.tm2db` catalog snapshot export and atomic import (`postcard` + Zstd + AES-256-GCM).
//!
//! Only the 6 catalog tables are exported/replaced. All 11 local-only tables remain strictly untouched.

use std::collections::{HashMap, HashSet, VecDeque};

use rusqlite::{TransactionBehavior, params};
use tm_core::{
    Blob, BlobId, BlobReplica, Node, NodeId, NodeVersion, Result, TM2B_SALT_SIZE, TmError,
    VersionExtent, VersionId,
};
use tm_crypto::{
    MasterKeys, MetadataKind, open_metadata, open_metadata_with_passphrase, seal_metadata,
};

use crate::Database;
use crate::blobs::{BLOB_COLS, row_to_blob};
use crate::catalog::{row_to_extent, row_to_node, row_to_version};
use crate::local::{load_vault_settings_conn, load_watermark_msg_id_conn, save_vault_settings_conn};
use crate::replicas::row_to_replica;
use crate::schema::{map_sql_err, seed_root_and_defaults, unix_now_ms};
use crate::types::{CatalogSnapshot, SNAPSHOT_PAYLOAD_VERSION, SnapshotImportReport};

impl Database {
    /// Exports the 6 catalog tables into a `postcard` payload sealed with Zstd + `MetaKey` AES-256-GCM.
    ///
    /// Excludes uncommitted blobs (`tg_msg_id == 0`) and any versions/extents depending on them.
    /// Local-only tables (`local_node_state`, `accounts`, `local_config`, etc.) are NEVER included.
    pub fn export_catalog_snapshot(
        &self,
        watermark_msg_id: i64,
        master_keys: &MasterKeys,
        vault_salt: &[u8; TM2B_SALT_SIZE],
    ) -> Result<Vec<u8>> {
        let (_, bytes) =
            self.export_catalog_snapshot_inner(Some(watermark_msg_id), master_keys, vault_salt)?;
        Ok(bytes)
    }

    /// Reads `watermark_msg_id` and exports the 6 catalog tables inside a single read transaction,
    /// excluding uncommitted blobs (`tg_msg_id == 0`) and returning `(watermark_msg_id, bytes)`.
    pub fn export_catalog_snapshot_at_current_watermark(
        &self,
        master_keys: &MasterKeys,
        vault_salt: &[u8; TM2B_SALT_SIZE],
    ) -> Result<(i64, Vec<u8>)> {
        self.export_catalog_snapshot_inner(None, master_keys, vault_salt)
    }

    fn export_catalog_snapshot_inner(
        &self,
        override_watermark: Option<i64>,
        master_keys: &MasterKeys,
        vault_salt: &[u8; TM2B_SALT_SIZE],
    ) -> Result<(i64, Vec<u8>)> {
        let (watermark_msg_id, snapshot) = {
            let mut conn = self.lock()?;
            let tx = conn.transaction().map_err(map_sql_err)?;
            let watermark_msg_id = match override_watermark {
                Some(w) => w,
                None => load_watermark_msg_id_conn(&tx)?,
            };

            // Only export committed blobs (tg_msg_id > 0) so restored DBs never contain ghost files.
            let blobs: Vec<Blob> = {
                let mut stmt = tx
                    .prepare(&format!(
                        "SELECT {BLOB_COLS} FROM blobs WHERE tg_msg_id > 0 ORDER BY created_at ASC"
                    ))
                    .map_err(map_sql_err)?;
                let rows = stmt.query_map([], row_to_blob).map_err(map_sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sql_err)?);
                }
                out
            };
            let committed_blob_ids: HashSet<BlobId> = blobs.iter().map(|b| b.blob_id).collect();

            let all_extents: Vec<VersionExtent> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT version_id, seq, blob_id, blob_offset, cipher_len, plain_len
                         FROM version_extents ORDER BY version_id ASC, seq ASC",
                    )
                    .map_err(map_sql_err)?;
                let rows = stmt.query_map([], row_to_extent).map_err(map_sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sql_err)?);
                }
                out
            };
            let mut uncommitted_version_ids: HashSet<VersionId> = HashSet::new();
            for ext in &all_extents {
                if !committed_blob_ids.contains(&ext.blob_id) {
                    uncommitted_version_ids.insert(ext.version_id);
                }
            }
            let version_extents: Vec<VersionExtent> = all_extents
                .into_iter()
                .filter(|ext| {
                    !uncommitted_version_ids.contains(&ext.version_id)
                        && committed_blob_ids.contains(&ext.blob_id)
                })
                .collect();

            let node_versions: Vec<NodeVersion> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT version_id, node_id, content_hash, plain_size, mtime, device_id, created_at
                         FROM node_versions ORDER BY created_at ASC",
                    )
                    .map_err(map_sql_err)?;
                let rows = stmt.query_map([], row_to_version).map_err(map_sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    let ver = row.map_err(map_sql_err)?;
                    if !uncommitted_version_ids.contains(&ver.version_id) {
                        out.push(ver);
                    }
                }
                out
            };
            let mut latest_committed_by_node: HashMap<NodeId, VersionId> = HashMap::new();
            for ver in &node_versions {
                // `node_versions` is ordered ASC by created_at, so later entries overwrite earlier ones.
                latest_committed_by_node.insert(ver.node_id, ver.version_id);
            }

            let raw_nodes: Vec<Node> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT node_id, parent_id, name, is_dir, current_version_id,
                                created_at, updated_at, deleted_at, orig_parent_id, lamport_clock
                         FROM nodes
                         ORDER BY CASE WHEN parent_id IS NULL THEN 0 ELSE 1 END, created_at ASC",
                    )
                    .map_err(map_sql_err)?;
                let rows = stmt.query_map([], row_to_node).map_err(map_sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(map_sql_err)?);
                }
                out
            };
            let mut nodes = Vec::with_capacity(raw_nodes.len());
            for mut node in raw_nodes {
                if !node.is_dir
                    && let Some(cv) = node.current_version_id
                    && uncommitted_version_ids.contains(&cv)
                {
                    if let Some(fallback_vid) = latest_committed_by_node.get(&node.node_id) {
                        node.current_version_id = Some(*fallback_vid);
                    } else {
                        // Brand-new file backed solely by staged blobs; omit from snapshot.
                        continue;
                    }
                }
                nodes.push(node);
            }

            let blob_replicas: Vec<BlobReplica> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref
                         FROM blob_replicas ORDER BY account_id ASC, blob_id ASC",
                    )
                    .map_err(map_sql_err)?;
                let rows = stmt.query_map([], row_to_replica).map_err(map_sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    let rep = row.map_err(map_sql_err)?;
                    if committed_blob_ids.contains(&rep.blob_id) {
                        out.push(rep);
                    }
                }
                out
            };

            let vault_settings = load_vault_settings_conn(&tx)?;

            let snap = CatalogSnapshot {
                schema_version: SNAPSHOT_PAYLOAD_VERSION,
                watermark_msg_id,
                exported_at: unix_now_ms(),
                nodes,
                node_versions,
                blobs,
                version_extents,
                blob_replicas,
                vault_settings,
            };
            tx.commit().map_err(map_sql_err)?;
            (watermark_msg_id, snap)
        };

        let raw = postcard::to_allocvec(&snapshot)
            .map_err(|e| TmError::Serialization(format!("postcard snapshot encode: {e}")))?;
        let sealed = seal_metadata(MetadataKind::Snapshot, master_keys, vault_salt, &raw)?;
        Ok((watermark_msg_id, sealed))
    }

    /// Decrypts a `.tm2db` snapshot using `passphrase` and atomically replaces ONLY the 6 catalog tables.
    ///
    /// All 11 local-only tables (`local_node_state`, `accounts`, `local_config`, `upload_checkpoints`,
    /// `pending_packs`, `sync_outbox`, `sync_applied`, `sync_conflicts`, `local_sync_pairs`,
    /// `local_sync_entries`, `pending_tg_deletes`) remain completely preserved.
    pub fn import_catalog_snapshot(
        &self,
        bytes: &[u8],
        passphrase: &str,
    ) -> Result<SnapshotImportReport> {
        let (_, master_keys, vault_salt, plain) =
            open_metadata_with_passphrase(Some(MetadataKind::Snapshot), passphrase, bytes)?;
        self.apply_snapshot_bytes(&plain, master_keys, vault_salt)
    }

    /// Decrypts a `.tm2db` snapshot with already-derived `MasterKeys` and atomically replaces ONLY catalog tables.
    pub fn import_catalog_snapshot_with_keys(
        &self,
        bytes: &[u8],
        master_keys: &MasterKeys,
    ) -> Result<SnapshotImportReport> {
        let (_, vault_salt, plain) =
            open_metadata(Some(MetadataKind::Snapshot), master_keys, bytes)?;
        let keys_copy = MasterKeys::from_master_key(*master_keys.master_key());
        self.apply_snapshot_bytes(&plain, keys_copy, vault_salt)
    }

    fn apply_snapshot_bytes(
        &self,
        plain: &[u8],
        master_keys: MasterKeys,
        vault_salt: [u8; TM2B_SALT_SIZE],
    ) -> Result<SnapshotImportReport> {
        let snapshot: CatalogSnapshot = postcard::from_bytes(plain)
            .map_err(|e| TmError::Serialization(format!("postcard snapshot decode: {e}")))?;
        if snapshot.schema_version != SNAPSHOT_PAYLOAD_VERSION {
            return Err(TmError::InvalidFormat(format!(
                "unsupported snapshot schema version: {}",
                snapshot.schema_version
            )));
        }

        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;

        // Clear catalog tables only, in FK-safe order.
        tx.execute("DELETE FROM version_extents", [])
            .map_err(map_sql_err)?;
        tx.execute("DELETE FROM blob_replicas", [])
            .map_err(map_sql_err)?;
        tx.execute("UPDATE nodes SET current_version_id = NULL", [])
            .map_err(map_sql_err)?;
        tx.execute("DELETE FROM node_versions", [])
            .map_err(map_sql_err)?;
        tx.execute("DELETE FROM nodes", []).map_err(map_sql_err)?;
        tx.execute("DELETE FROM blobs", []).map_err(map_sql_err)?;
        tx.execute("DELETE FROM vault_settings", [])
            .map_err(map_sql_err)?;

        // Insert blobs first (referenced by version_extents and blob_replicas).
        for blob in &snapshot.blobs {
            tx.execute(
                "INSERT INTO blobs
                 (blob_id, kind, tg_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref, cipher_size, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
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
        }

        for rep in &snapshot.blob_replicas {
            tx.execute(
                "INSERT INTO blob_replicas
                 (account_id, blob_id, replica_msg_id, tg_file_id, tg_access_hash, tg_dc_id, tg_file_ref)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    rep.account_id.to_hyphenated(),
                    rep.blob_id.to_hyphenated(),
                    rep.replica_msg_id,
                    rep.tg_file_id,
                    rep.tg_access_hash,
                    rep.tg_dc_id,
                    rep.tg_file_ref.as_slice(),
                ],
            )
            .map_err(map_sql_err)?;
        }

        // Insert nodes top-down in BFS order with their real `parent_id` so non-deferrable
        // `idx_nodes_unique_active_name` never collides on same-named siblings in different folders.
        let node_ids: HashSet<NodeId> = snapshot.nodes.iter().map(|n| n.node_id).collect();
        let mut children_by_parent: HashMap<Option<NodeId>, Vec<&Node>> = HashMap::new();
        for node in &snapshot.nodes {
            if let Some(pid) = node.parent_id
                && !node_ids.contains(&pid)
            {
                return Err(TmError::InvalidFormat(format!(
                    "snapshot node {} references missing parent {pid}",
                    node.node_id
                )));
            }
            children_by_parent.entry(node.parent_id).or_default().push(node);
        }

        let mut queue: VecDeque<&Node> = VecDeque::new();
        if let Some(roots) = children_by_parent.remove(&None) {
            queue.extend(roots);
        }
        let mut inserted_nodes = 0usize;
        while let Some(node) = queue.pop_front() {
            tx.execute(
                "INSERT INTO nodes
                 (node_id, parent_id, name, is_dir, current_version_id, created_at, updated_at, deleted_at, orig_parent_id, lamport_clock)
                 VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?7, ?8, ?9)",
                params![
                    node.node_id.to_hyphenated(),
                    node.parent_id.map(|p| p.to_hyphenated()),
                    &node.name,
                    i64::from(node.is_dir),
                    node.created_at,
                    node.updated_at,
                    node.deleted_at,
                    node.orig_parent_id.map(|p| p.to_hyphenated()),
                    node.lamport_clock,
                ],
            )
            .map_err(map_sql_err)?;
            inserted_nodes += 1;
            if let Some(children) = children_by_parent.remove(&Some(node.node_id)) {
                queue.extend(children);
            }
        }
        if inserted_nodes != snapshot.nodes.len() {
            return Err(TmError::InvalidFormat(
                "snapshot contains a cycle in node parent_id references".into(),
            ));
        }

        for ver in &snapshot.node_versions {
            tx.execute(
                "INSERT INTO node_versions
                 (version_id, node_id, content_hash, plain_size, mtime, device_id, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    ver.version_id.to_hyphenated(),
                    ver.node_id.to_hyphenated(),
                    ver.content_hash.as_slice(),
                    ver.plain_size as i64,
                    ver.mtime,
                    ver.device_id.to_hyphenated(),
                    ver.created_at,
                ],
            )
            .map_err(map_sql_err)?;
        }

        for ext in &snapshot.version_extents {
            tx.execute(
                "INSERT INTO version_extents (version_id, seq, blob_id, blob_offset, cipher_len, plain_len)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    ext.version_id.to_hyphenated(),
                    ext.seq as i64,
                    ext.blob_id.to_hyphenated(),
                    ext.blob_offset as i64,
                    ext.cipher_len as i64,
                    ext.plain_len as i64,
                ],
            )
            .map_err(map_sql_err)?;
        }

        for node in &snapshot.nodes {
            if let Some(cv) = node.current_version_id {
                tx.execute(
                    "UPDATE nodes SET current_version_id = ?2 WHERE node_id = ?1",
                    params![node.node_id.to_hyphenated(), cv.to_hyphenated()],
                )
                .map_err(map_sql_err)?;
            }
        }

        save_vault_settings_conn(&tx, &snapshot.vault_settings, snapshot.exported_at)?;
        seed_root_and_defaults(&tx)?;

        tx.commit().map_err(map_sql_err)?;

        Ok(SnapshotImportReport {
            watermark_msg_id: snapshot.watermark_msg_id,
            vault_salt,
            master_keys,
            nodes_imported: snapshot.nodes.len(),
            versions_imported: snapshot.node_versions.len(),
            blobs_imported: snapshot.blobs.len(),
            extents_imported: snapshot.version_extents.len(),
            replicas_imported: snapshot.blob_replicas.len(),
        })
    }
}
