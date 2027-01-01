//! Database-specific helper records, snapshot payloads, and reporting structs.

use serde::{Deserialize, Serialize};
use tm_core::{
    AccountId, Blob, DeviceId, Node, NodeId, NodeVersion, SyncOp, TM2B_HASH_SIZE,
    VaultSettings, VersionExtent, VersionId,
};
use tm_crypto::MasterKeys;

/// Well-known deterministic root node ID shared by every device and `.tm2db` snapshot.
pub const ROOT_NODE_ID: NodeId = NodeId::nil();

/// Current version of the `CatalogSnapshot` postcard schema (v2 adds `primary_channel_id`
/// and per-replica `channel_id` for cross-PC restore and Backup disaster recovery).
pub const SNAPSHOT_PAYLOAD_VERSION: u16 = 2;

/// Mirror replica pointer paired with the stable Telegram `channel_id` that hosts the replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobReplicaWithChannel {
    pub replica: tm_core::BlobReplica,
    pub channel_id: i64,
}

/// Live deduplication match returned by `Database::find_dedup_by_hash`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupMatch {
    pub version_id: VersionId,
    pub plain_size: u64,
    pub extents: Vec<VersionExtent>,
}

/// Space accounting for an immutable pack blob.
#[derive(Debug, Clone, PartialEq)]
pub struct PackAccounting {
    pub blob: Blob,
    pub live_bytes: u64,
    pub dead_bytes: u64,
    pub dead_ratio: f64,
    pub live_extent_count: u64,
}

/// Relocation instruction for compacting live pack entries into a new pack blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackCompactionMove {
    pub old_blob_offset: u64,
    pub new_blob_offset: u64,
    pub new_cipher_len: u64,
}

/// Summary returned after purging ref-count zero orphan blobs and queueing Telegram deletes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanPurgeResult {
    pub deleted_blobs: u64,
    pub reclaimed_bytes: u64,
    pub queued_tg_deletes: u64,
}

/// Aggregate replica counts for a single backup account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountReplicaCounts {
    pub replicated_blobs: u64,
    pub pending_blobs: u64,
    pub total_live_blobs: u64,
}

/// Result returned by `Database::promote_backup_to_primary` and `promote_backup_to_primary_checked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromotionReport {
    pub promoted_account_id: AccountId,
    pub demoted_account_id: Option<AccountId>,
    pub swapped_blobs: u64,
    pub unmirrored_blobs: u64,
}

/// Row stored in `sync_outbox`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncOutboxEntry {
    pub seq: i64,
    pub op: SyncOp,
    pub created_at: i64,
    pub flushed_msg_id: Option<i64>,
}

/// Row stored in `sync_applied`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncAppliedRecord {
    pub tg_msg_id: i64,
    pub file_name: String,
    pub device_id: DeviceId,
    pub op_count: u32,
    pub applied_at: i64,
}

/// Row stored in `local_sync_entries`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalSyncEntry {
    pub pair_id: tm_core::SyncPairId,
    pub rel_path: String,
    pub node_id: Option<NodeId>,
    pub size: u64,
    pub mtime: i64,
    pub remote_size: u64,
    pub remote_mtime_ms: i64,
    pub content_hash: Option<[u8; TM2B_HASH_SIZE]>,
    pub synced_at: i64,
}

/// Aggregate vault and cache statistics used for the dashboard overview.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VaultStats {
    pub total_files: u64,
    pub total_dirs: u64,
    pub logical_bytes: u64,
    pub trash_count: u64,
    pub total_versions: u64,
    pub total_blobs: u64,
    pub total_blob_bytes: u64,
    pub pending_packs: u64,
    pub unresolved_conflicts: u64,
    pub pending_outbox_ops: u64,
    pub pending_tg_deletes: u64,
    pub cloud_only_files: u64,
    pub cached_files: u64,
    pub pinned_files: u64,
    pub hydrated_unpinned_bytes: u64,
    pub pinned_bytes: u64,
}

/// Complete catalog-only payload serialized with `postcard` and sealed inside `.tm2db`.
///
/// Strictly contains the 6 catalog tables and NEVER includes local-only state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub schema_version: u16,
    pub watermark_msg_id: i64,
    pub exported_at: i64,
    pub primary_channel_id: i64,
    pub nodes: Vec<Node>,
    pub node_versions: Vec<NodeVersion>,
    pub blobs: Vec<Blob>,
    pub version_extents: Vec<VersionExtent>,
    pub blob_replicas: Vec<BlobReplicaWithChannel>,
    pub vault_settings: VaultSettings,
}

/// Outcome of importing a `.tm2db` snapshot into the database.
#[derive(Debug)]
pub struct SnapshotImportReport {
    pub watermark_msg_id: i64,
    pub vault_salt: [u8; tm_core::TM2B_SALT_SIZE],
    pub master_keys: MasterKeys,
    pub nodes_imported: usize,
    pub versions_imported: usize,
    pub blobs_imported: usize,
    pub extents_imported: usize,
    pub replicas_imported: usize,
}
