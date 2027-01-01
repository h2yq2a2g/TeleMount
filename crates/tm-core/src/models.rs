//! Domain, catalog, and machine-local models aligned with the single SQLite schema (`telemount.db`).

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::TmError;
use crate::format::{
    BOOTSTRAP_SCHEMA_VERSION, DEFAULT_CACHE_LIMIT_BYTES, DEFAULT_COMPACT_DEAD_RATIO,
    DEFAULT_LARGE_PART_SIZE_BYTES, DEFAULT_MAX_VERSIONS, DEFAULT_PACK_IDLE_SECS,
    DEFAULT_PACK_TARGET_BYTES, DEFAULT_READ_AHEAD_BYTES, DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
    DEFAULT_SNAPSHOT_KEEP_COUNT, DEFAULT_TRASH_RETENTION_DAYS, DEFAULT_UPLOAD_THREADS,
    DEFAULT_VERSION_RETENTION_DAYS, TM2B_HASH_SIZE,
};
use crate::ids::{AccountId, BlobId, DeviceId, NodeId, VersionId};

/// Cloud catalog node (file or directory) synced across devices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub node_id: NodeId,
    pub parent_id: Option<NodeId>,
    pub name: String,
    pub is_dir: bool,
    pub current_version_id: Option<VersionId>,
    pub created_at: i64,
    pub updated_at: i64,
    /// Soft-delete timestamp in Unix milliseconds (`Some` = in single Trash).
    pub deleted_at: Option<i64>,
    /// Original parent folder to restore into when recovering from Trash.
    pub orig_parent_id: Option<NodeId>,
    /// Monotonic Lamport clock for deterministic multi-device ordering.
    pub lamport_clock: i64,
}

impl Node {
    /// Returns `true` when this node is currently in the Trash.
    #[inline]
    pub const fn is_trashed(&self) -> bool {
        self.deleted_at.is_some()
    }
}

/// Immutable version record for a file node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeVersion {
    pub version_id: VersionId,
    pub node_id: NodeId,
    /// 32-byte keyed BLAKE3 hash using `DedupMacKey`.
    pub content_hash: [u8; TM2B_HASH_SIZE],
    pub plain_size: u64,
    pub mtime: i64,
    pub device_id: DeviceId,
    pub created_at: i64,
}

/// Immutable blob kind stored on Telegram channels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobKind {
    /// Container blob holding multiple small `TM2B` objects appended sequentially.
    Pack,
    /// Single `TM2B` object holding a slice (or entirety) of a large file.
    Part,
}

impl BlobKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pack => "pack",
            Self::Part => "part",
        }
    }
}

impl fmt::Display for BlobKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for BlobKind {
    type Err = TmError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pack" => Ok(Self::Pack),
            "part" => Ok(Self::Part),
            other => Err(TmError::InvalidInput(format!("unknown blob kind: {other}"))),
        }
    }
}

/// Immutable encrypted blob stored as a Telegram message on the primary channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blob {
    pub blob_id: BlobId,
    pub kind: BlobKind,
    /// `0` while still staging locally before upload completes.
    pub tg_msg_id: i64,
    pub tg_file_id: i64,
    pub tg_access_hash: i64,
    pub tg_dc_id: i32,
    pub tg_file_ref: Vec<u8>,
    pub cipher_size: u64,
    pub created_at: i64,
}

impl Blob {
    /// Returns `true` once the blob has been committed to Telegram.
    #[inline]
    pub const fn is_uploaded(&self) -> bool {
        self.tg_msg_id > 0
    }
}

/// Maps a logical sequence segment of a `NodeVersion` to a byte slice within a `Blob`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionExtent {
    pub version_id: VersionId,
    pub seq: u32,
    pub blob_id: BlobId,
    /// `0` for `BlobKind::Part`, `>= 0` for `BlobKind::Pack`.
    pub blob_offset: u64,
    pub cipher_len: u64,
    pub plain_len: u64,
}

/// Mirror replica pointer for a `Blob` forwarded to a backup account's private channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobReplica {
    pub account_id: AccountId,
    pub blob_id: BlobId,
    pub replica_msg_id: i64,
    pub tg_file_id: i64,
    pub tg_access_hash: i64,
    pub tg_dc_id: i32,
    pub tg_file_ref: Vec<u8>,
}

/// Local Cloud Filter API synchronization state for a catalog node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncState {
    Synced,
    Dirty,
    Uploading,
    Conflict,
    Error,
}

impl SyncState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Synced => "synced",
            Self::Dirty => "dirty",
            Self::Uploading => "uploading",
            Self::Conflict => "conflict",
            Self::Error => "error",
        }
    }
}

impl fmt::Display for SyncState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SyncState {
    type Err = TmError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "synced" => Ok(Self::Synced),
            "dirty" => Ok(Self::Dirty),
            "uploading" => Ok(Self::Uploading),
            "conflict" => Ok(Self::Conflict),
            "error" => Ok(Self::Error),
            other => Err(TmError::InvalidInput(format!("unknown sync state: {other}"))),
        }
    }
}

/// Machine-local CfApi placeholder and LRU cache tracking state (never exported in `.tm2db`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalNodeState {
    pub node_id: NodeId,
    pub sync_state: SyncState,
    pub hydrated_bytes: u64,
    pub pinned: bool,
    pub last_access_ns: i64,
    pub retry_count: u32,
    pub last_error: Option<String>,
}

/// Role of a Telegram account within the account pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountRole {
    Primary,
    Backup,
}

impl AccountRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Backup => "backup",
        }
    }
}

impl fmt::Display for AccountRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AccountRole {
    type Err = TmError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "primary" => Ok(Self::Primary),
            "backup" => Ok(Self::Backup),
            other => Err(TmError::InvalidInput(format!("unknown account role: {other}"))),
        }
    }
}

/// Machine-local Telegram account record. Secrets are always stored DPAPI-encrypted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountRecord {
    pub account_id: AccountId,
    pub role: AccountRole,
    pub label: String,
    pub phone_hint: Option<String>,
    pub api_id: i32,
    /// `api_hash` encrypted via Windows DPAPI (`CurrentUser`).
    pub dpapi_api_hash: Vec<u8>,
    /// `grammers` session blob encrypted via Windows DPAPI (`CurrentUser`).
    pub dpapi_session: Vec<u8>,
    pub channel_id: i64,
    pub channel_access_hash: i64,
    pub channel_title: String,
    pub enabled: bool,
    pub created_at: i64,
}

/// Supported UI languages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Language {
    #[default]
    En,
    Vi,
}

/// Tunable vault/engine settings (advanced settings section in UI).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultSettings {
    pub small_file_threshold_bytes: u64,
    pub pack_target_bytes: u64,
    pub pack_idle_secs: u64,
    pub large_part_size_bytes: u64,
    pub compact_dead_ratio: f64,
    pub max_versions: u32,
    pub version_retention_days: u32,
    pub trash_retention_days: u32,
    pub snapshot_keep_count: u32,
    pub read_ahead_bytes: usize,
}

impl Default for VaultSettings {
    fn default() -> Self {
        Self {
            small_file_threshold_bytes: DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
            pack_target_bytes: DEFAULT_PACK_TARGET_BYTES,
            pack_idle_secs: DEFAULT_PACK_IDLE_SECS,
            large_part_size_bytes: DEFAULT_LARGE_PART_SIZE_BYTES,
            compact_dead_ratio: DEFAULT_COMPACT_DEAD_RATIO,
            max_versions: DEFAULT_MAX_VERSIONS,
            version_retention_days: DEFAULT_VERSION_RETENTION_DAYS,
            trash_retention_days: DEFAULT_TRASH_RETENTION_DAYS,
            snapshot_keep_count: DEFAULT_SNAPSHOT_KEEP_COUNT,
            read_ahead_bytes: DEFAULT_READ_AHEAD_BYTES,
        }
    }
}

/// Machine-local configuration stored inside `telemount.db` (`local_config` table).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalConfig {
    pub sync_root: PathBuf,
    pub data_dir: PathBuf,
    pub cache_limit_bytes: u64,
    pub proxy_url: Option<String>,
    pub upload_threads: u32,
    pub up_limit_kbps: u64,
    pub down_limit_kbps: u64,
    pub language: Language,
    pub autostart: bool,
    pub auto_update: bool,
    pub sync_paused: bool,
    pub device_id: DeviceId,
    pub device_name: String,
    pub vault: VaultSettings,
}

impl Default for LocalConfig {
    fn default() -> Self {
        Self {
            sync_root: PathBuf::new(),
            data_dir: PathBuf::new(),
            cache_limit_bytes: DEFAULT_CACHE_LIMIT_BYTES,
            proxy_url: None,
            upload_threads: DEFAULT_UPLOAD_THREADS,
            up_limit_kbps: 0,
            down_limit_kbps: 0,
            language: Language::En,
            autostart: false,
            auto_update: true,
            sync_paused: false,
            device_id: DeviceId::new(),
            device_name: "Windows-PC".to_string(),
            vault: VaultSettings::default(),
        }
    }
}

/// Tiny `< 1 KB` pointer stored at `%LocalAppData%\TeleMount\bootstrap.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapPointer {
    pub schema_version: u32,
    pub data_dir: PathBuf,
    pub sync_root: PathBuf,
    pub updated_at: i64,
}

impl BootstrapPointer {
    pub fn new(data_dir: PathBuf, sync_root: PathBuf, updated_at: i64) -> Self {
        Self {
            schema_version: BOOTSTRAP_SCHEMA_VERSION,
            data_dir,
            sync_root,
            updated_at,
        }
    }
}

/// Resume checkpoint for an in-progress large-file part upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadCheckpoint {
    pub node_id: NodeId,
    pub content_hash: [u8; TM2B_HASH_SIZE],
    pub part_index: u32,
    pub blob_id: BlobId,
    pub tg_msg_id: i64,
    pub plain_len: u64,
    pub cipher_len: u64,
    pub updated_at: i64,
}

/// Tracks a pack file currently accumulating or awaiting upload under `data_dir/packs/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingPack {
    pub blob_id: BlobId,
    pub local_path: PathBuf,
    pub bytes_written: u64,
    pub entry_count: u32,
    pub sealed: bool,
    pub created_at: i64,
    pub last_append_at: i64,
}

/// Queued remote Telegram message deletion after a blob's ref-count reaches zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingTgDelete {
    pub id: i64,
    pub account_id: AccountId,
    pub channel_id: i64,
    pub tg_msg_id: i64,
    pub queued_at: i64,
    pub retry_count: u32,
    pub last_error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_string_roundtrips() {
        for kind in [BlobKind::Pack, BlobKind::Part] {
            assert_eq!(kind.to_string().parse::<BlobKind>().unwrap(), kind);
        }
        for state in [
            SyncState::Synced,
            SyncState::Dirty,
            SyncState::Uploading,
            SyncState::Conflict,
            SyncState::Error,
        ] {
            assert_eq!(state.to_string().parse::<SyncState>().unwrap(), state);
        }
        for role in [AccountRole::Primary, AccountRole::Backup] {
            assert_eq!(role.to_string().parse::<AccountRole>().unwrap(), role);
        }
        assert!("bogus".parse::<BlobKind>().is_err());
        assert!("bogus".parse::<SyncState>().is_err());
        assert!("bogus".parse::<AccountRole>().is_err());
    }

    #[test]
    fn node_trash_and_blob_upload_flags() {
        let mut node = Node {
            node_id: NodeId::new(),
            parent_id: None,
            name: "report.pdf".into(),
            is_dir: false,
            current_version_id: None,
            created_at: 100,
            updated_at: 100,
            deleted_at: None,
            orig_parent_id: None,
            lamport_clock: 1,
        };
        assert!(!node.is_trashed());
        node.deleted_at = Some(200);
        assert!(node.is_trashed());

        let mut blob = Blob {
            blob_id: BlobId::new(),
            kind: BlobKind::Pack,
            tg_msg_id: 0,
            tg_file_id: 0,
            tg_access_hash: 0,
            tg_dc_id: 5,
            tg_file_ref: Vec::new(),
            cipher_size: 4096,
            created_at: 100,
        };
        assert!(!blob.is_uploaded());
        blob.tg_msg_id = 42;
        assert!(blob.is_uploaded());
    }

    #[test]
    fn bootstrap_pointer_serializes_compact_json() {
        let ptr = BootstrapPointer::new(
            PathBuf::from(r"D:\TeleMountData"),
            PathBuf::from(r"D:\TeleMount"),
            1_700_000_000_000,
        );
        let json = serde_json::to_string(&ptr).expect("serialize");
        assert!(json.len() < 1024);
        assert!(json.contains("\"schemaVersion\":2"));
        let decoded: BootstrapPointer = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ptr, decoded);
    }

    #[test]
    fn local_config_defaults_match_architecture() {
        let cfg = LocalConfig::default();
        assert_eq!(cfg.cache_limit_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(cfg.vault.small_file_threshold_bytes, 32 * 1024 * 1024);
        assert_eq!(cfg.vault.pack_target_bytes, 512 * 1024 * 1024);
        assert_eq!(cfg.vault.pack_idle_secs, 10);
        assert_eq!(cfg.vault.large_part_size_bytes, 1024 * 1024 * 1024);
        assert_eq!(cfg.vault.max_versions, 10);
        assert_eq!(cfg.vault.version_retention_days, 30);
        assert_eq!(cfg.vault.trash_retention_days, 30);
        assert_eq!(cfg.vault.snapshot_keep_count, 5);
        assert_eq!(cfg.language, Language::En);
        assert!(!cfg.sync_paused);
    }
}
