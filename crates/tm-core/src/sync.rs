//! Multi-device sync types: UUIDv7 OpLog envelopes, operations, conflicts, and status DTOs.

use serde::{Deserialize, Serialize};

use crate::format::OPLOG_SCHEMA_VERSION;
use crate::ids::{BlobId, ConflictId, DeviceId, NodeId, VersionId};
use crate::models::{Blob, Node, NodeVersion, VersionExtent};

/// Relocation instruction emitted when compacting a sparse pack blob into a new pack blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackRelocation {
    pub old_blob_offset: u64,
    pub new_blob_offset: u64,
    pub new_cipher_len: u64,
}

/// Individual metadata mutation carried inside an encrypted `tm2-op-*` OpLog file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncOp {
    /// Creates a directory node identified by UUIDv7.
    CreateDir { node: Node },
    /// Creates or updates a file node along with its new immutable version, extents, and referenced blobs.
    UpsertFile {
        node: Node,
        version: NodeVersion,
        extents: Vec<VersionExtent>,
        blobs: Vec<Blob>,
        base_version_id: Option<VersionId>,
    },
    /// Moves or renames a node (O(1) single-op directory move thanks to UUIDv7 `node_id`).
    MoveOrRename {
        node_id: NodeId,
        new_parent_id: Option<NodeId>,
        new_name: String,
        lamport_clock: i64,
        updated_at: i64,
    },
    /// Moves a node into the single soft-delete Trash.
    SoftDelete {
        node_id: NodeId,
        orig_parent_id: Option<NodeId>,
        deleted_at: i64,
        lamport_clock: i64,
    },
    /// Restores a node from Trash into `parent_id` with `name`.
    Restore {
        node_id: NodeId,
        parent_id: Option<NodeId>,
        name: String,
        lamport_clock: i64,
        updated_at: i64,
    },
    /// Permanently deletes a node and allows GC once no other refs remain.
    HardDelete { node_id: NodeId, lamport_clock: i64 },
    /// Prunes a historical version record during retention cleanup.
    PruneVersion {
        version_id: VersionId,
        lamport_clock: i64,
    },
    /// Relocates live extents from a compacted sparse pack into a replacement pack blob.
    RelocatePackExtents {
        old_blob_id: BlobId,
        new_blob: Blob,
        relocations: Vec<PackRelocation>,
    },
}

/// Serialized envelope compressed with Zstd and encrypted with `MetaKey` as `tm2-op-<ts>-<dev>.bin`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpLogEnvelope {
    pub schema_version: u8,
    pub device_id: DeviceId,
    pub device_name: String,
    pub seq_start: u64,
    pub created_at: i64,
    /// Watermark message ID of the latest checkpoint snapshot known to the writer.
    pub base_watermark_msg_id: i64,
    pub ops: Vec<SyncOp>,
}

impl OpLogEnvelope {
    pub fn new(
        device_id: DeviceId,
        device_name: String,
        seq_start: u64,
        created_at: i64,
        base_watermark_msg_id: i64,
        ops: Vec<SyncOp>,
    ) -> Self {
        Self {
            schema_version: OPLOG_SCHEMA_VERSION,
            device_id,
            device_name,
            seq_start,
            created_at,
            base_watermark_msg_id,
            ops,
        }
    }
}

/// Current resolution state for a recorded sync conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictResolution {
    Unresolved,
    KeptBoth,
    KeptLocal,
    KeptRemote,
}

/// Conflict recorded when two devices modify the same `node_id` from a common `base_version_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncConflict {
    pub conflict_id: ConflictId,
    pub node_id: NodeId,
    pub file_name: String,
    pub local_version_id: VersionId,
    pub remote_version_id: VersionId,
    pub remote_device_name: String,
    pub conflict_copy_node_id: Option<NodeId>,
    pub detected_at: i64,
    pub resolution: ConflictResolution,
}

/// Summary of multi-device sync state surfaced in the dashboard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    pub device_id: DeviceId,
    pub device_name: String,
    pub last_watermark_msg_id: i64,
    pub pending_outbox_ops: u64,
    pub applied_op_files: u64,
    pub unresolved_conflicts: u64,
    pub last_sync_at: Option<i64>,
    pub last_snapshot_at: Option<i64>,
    pub paused: bool,
    pub connected: bool,
    pub last_error: Option<String>,
}

/// Formats a losing conflict copy name:
/// `report.docx` -> `report (Conflict - PC-B 2027-01-01).docx`.
pub fn format_conflict_filename(name: &str, device_name: &str, date_ymd: &str) -> String {
    let clean_device: String = device_name
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
                '-'
            } else {
                c
            }
        })
        .collect();
    let tag = format!(" (Conflict - {} {})", clean_device.trim(), date_ymd);

    if let Some(dot) = name.rfind('.')
        && dot > 0
    {
        let (stem, ext) = name.split_at(dot);
        return format!("{stem}{tag}{ext}");
    }
    format!("{name}{tag}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_filename_preserves_extension_and_sanitizes_device() {
        assert_eq!(
            format_conflict_filename("tenfile.docx", "PC-B", "2027-01-01"),
            "tenfile (Conflict - PC-B 2027-01-01).docx"
        );
        assert_eq!(
            format_conflict_filename("archive.tar.gz", "Laptop/Home", "2027-01-01"),
            "archive.tar (Conflict - Laptop-Home 2027-01-01).gz"
        );
        assert_eq!(
            format_conflict_filename("README", "Work:PC", "2027-01-01"),
            "README (Conflict - Work-PC 2027-01-01)"
        );
        assert_eq!(
            format_conflict_filename(".env", "PC-2", "2027-01-01"),
            ".env (Conflict - PC-2 2027-01-01)"
        );
        assert_eq!(
            format_conflict_filename("notes.txt", "PC\x00B\n1\x1f", "2027-01-01"),
            "notes (Conflict - PC-B-1- 2027-01-01).txt"
        );
    }

    #[test]
    fn relocate_pack_extents_op_roundtrips_json() {
        let new_blob = Blob {
            blob_id: BlobId::new(),
            kind: crate::models::BlobKind::Pack,
            tg_msg_id: 99,
            tg_file_id: 100,
            tg_access_hash: 200,
            tg_dc_id: 5,
            tg_file_ref: vec![1, 2, 3],
            cipher_size: 4096,
            created_at: 1234,
        };
        let op = SyncOp::RelocatePackExtents {
            old_blob_id: BlobId::new(),
            new_blob,
            relocations: vec![PackRelocation {
                old_blob_offset: 512,
                new_blob_offset: 0,
                new_cipher_len: 1024,
            }],
        };
        let json = serde_json::to_string(&op).expect("serialize");
        let back: SyncOp = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(op, back);
    }

    #[test]
    fn oplog_envelope_roundtrips_json() {
        let node = Node {
            node_id: NodeId::new(),
            parent_id: None,
            name: "docs".into(),
            is_dir: true,
            current_version_id: None,
            created_at: 1000,
            updated_at: 1000,
            deleted_at: None,
            orig_parent_id: None,
            lamport_clock: 5,
        };
        let env = OpLogEnvelope::new(
            DeviceId::new(),
            "Desktop".into(),
            1,
            1000,
            99,
            vec![SyncOp::CreateDir { node }],
        );
        assert_eq!(env.schema_version, OPLOG_SCHEMA_VERSION);
        let json = serde_json::to_string(&env).expect("serialize");
        let back: OpLogEnvelope = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(env, back);
    }
}
