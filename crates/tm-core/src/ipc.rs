//! Tauri v2 IPC DTOs shared between `tm-app` and `ui/src/lib/types.ts` (all camelCase JSON).

use serde::{Deserialize, Serialize};

use crate::error::TmError;
use crate::ids::{AccountId, DeviceId, NodeId, VersionId};
use crate::models::{AccountRole, Language};
use crate::sync::SyncStatus;

/// Structured IPC error payload returned by Tauri commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcError {
    pub code: String,
    pub message: String,
    pub retry_after_secs: Option<u64>,
}

impl From<&TmError> for IpcError {
    fn from(err: &TmError) -> Self {
        Self {
            code: err.error_code().to_string(),
            message: err.to_string(),
            retry_after_secs: err.retry_after_secs(),
        }
    }
}

impl From<TmError> for IpcError {
    fn from(err: TmError) -> Self {
        Self::from(&err)
    }
}

/// 3-step onboarding wizard progress (Storage -> Telegram -> Vault -> Complete).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnboardingStep {
    Storage,
    Telegram,
    Vault,
    Complete,
}

/// Current onboarding readiness returned to the Tauri setup wizard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnboardingState {
    pub step: OnboardingStep,
    pub has_bootstrap: bool,
    pub has_sync_root: bool,
    pub has_data_dir: bool,
    pub has_primary_account: bool,
    pub has_channel: bool,
    pub has_vault_key: bool,
    pub detected_snapshot: Option<BackupSnapshotInfo>,
    pub sync_root: Option<String>,
    pub data_dir: Option<String>,
    pub cache_limit_bytes: u64,
    pub language: Language,
}

/// Direction/kind of an active or recent transfer job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TransferDirection {
    Upload,
    Download,
    Mirror,
    Compact,
}

/// Lifecycle state of a transfer job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TransferStatus {
    Queued,
    Active,
    Paused,
    Completed,
    Failed,
}

/// Real-time transfer row displayed in the Overview tab.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferItem {
    pub id: String,
    pub node_id: Option<NodeId>,
    pub name: String,
    pub direction: TransferDirection,
    pub status: TransferStatus,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub speed_bps: u64,
    pub eta_secs: Option<u64>,
    pub error: Option<String>,
    pub updated_at: i64,
}

/// Category of an in-memory recent activity event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ActivityKind {
    Upload,
    Download,
    Delete,
    Restore,
    Conflict,
    Mirror,
    Sync,
    Backup,
    Maintenance,
    Error,
}

/// Ephemeral (RAM-only) recent activity entry displayed in the Overview tab.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityEntry {
    pub id: String,
    pub kind: ActivityKind,
    pub title: String,
    pub detail: Option<String>,
    pub node_id: Option<NodeId>,
    pub timestamp: i64,
}

/// Disk footprint breakdown for the NTFS Sync Root sparse cache.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheUsageSummary {
    pub limit_bytes: u64,
    pub hydrated_unpinned_bytes: u64,
    pub pinned_bytes: u64,
    pub total_on_disk_bytes: u64,
    pub cloud_only_files: u64,
    pub cached_files: u64,
    pub pinned_files: u64,
}

/// Active Telegram FloodWait cooldown surfaced in the dashboard banner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FloodWaitInfo {
    pub seconds_remaining: u64,
    pub reason: Option<String>,
    pub occurred_at: i64,
}

/// Main dashboard payload for the Overview tab.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DashboardOverview {
    pub sync_root: String,
    pub data_dir: String,
    pub sync_root_mounted: bool,
    pub sync_paused: bool,
    pub connected_accounts: u32,
    pub total_accounts: u32,
    pub total_files: u64,
    pub total_dirs: u64,
    pub logical_bytes: u64,
    pub upload_speed_bps: u64,
    pub download_speed_bps: u64,
    pub cache: CacheUsageSummary,
    pub sync_status: SyncStatus,
    pub active_transfers: Vec<TransferItem>,
    pub recent_activity: Vec<ActivityEntry>,
    pub trash_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_channel_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flood_wait: Option<FloodWaitInfo>,
}

/// Row displayed inside the Version Browser.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionEntry {
    pub version_id: VersionId,
    pub node_id: NodeId,
    pub name: String,
    pub plain_size: u64,
    pub mtime: i64,
    pub created_at: i64,
    pub device_id: DeviceId,
    pub device_name: String,
    pub is_current: bool,
}

/// Row displayed inside the single Trash view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrashEntry {
    pub node_id: NodeId,
    pub name: String,
    pub is_dir: bool,
    pub plain_size: u64,
    pub orig_parent_id: Option<NodeId>,
    pub orig_parent_path: String,
    pub deleted_at: i64,
    pub expires_at: i64,
}

/// Metadata for a `.tm2db` checkpoint snapshot stored on Telegram.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSnapshotInfo {
    pub tg_msg_id: i64,
    pub file_name: String,
    pub watermark_msg_id: i64,
    pub cipher_size: u64,
    pub created_at: i64,
    pub account_id: Option<AccountId>,
}

/// Output of scanning or cleaning orphaned blobs, versions, and pending packs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrphanReport {
    pub orphan_blobs: u64,
    pub orphan_blob_bytes: u64,
    pub unreferenced_versions: u64,
    pub stale_pending_packs: u64,
    pub stale_pending_pack_bytes: u64,
    pub queued_tg_deletes: u64,
    pub cleaned: bool,
    pub scanned_at: i64,
}

/// Output of verifying vault metadata, extents, blobs, and mirror replicas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifyReport {
    pub checked_blobs: u64,
    pub missing_blobs: u64,
    pub corrupt_blobs: u64,
    pub missing_replicas: u64,
    pub dangling_extents: u64,
    pub ok: bool,
    pub issues: Vec<String>,
    pub verified_at: i64,
}

/// Output of compacting sparse packs exceeding the dead-ratio threshold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactReport {
    pub packs_scanned: u64,
    pub packs_compacted: u64,
    pub dead_bytes_reclaimed: u64,
    pub new_packs_created: u64,
    pub duration_ms: u64,
    pub completed_at: i64,
}

/// Per-account mirroring progress entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountMirrorEntry {
    pub account_id: AccountId,
    pub label: String,
    pub role: AccountRole,
    pub channel_title: String,
    pub enabled: bool,
    pub replicated_blobs: u64,
    pub pending_blobs: u64,
    pub failed_blobs: u64,
    pub last_mirrored_at: Option<i64>,
    pub last_error: Option<String>,
}

/// Overall multi-account mirroring health.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorStatus {
    pub primary_account_id: Option<AccountId>,
    pub total_live_blobs: u64,
    pub accounts: Vec<AccountMirrorEntry>,
}

/// Logical drive information returned to the wizard/settings storage picker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveInfo {
    pub mount_point: String,
    pub label: String,
    pub file_system: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub is_ntfs: bool,
    pub is_system_drive: bool,
    pub is_removable: bool,
    pub recommended: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipc_dtos_use_camel_case_json() {
        let drive = DriveInfo {
            mount_point: "D:\\".into(),
            label: "Data".into(),
            file_system: "NTFS".into(),
            total_bytes: 1_000,
            free_bytes: 500,
            is_ntfs: true,
            is_system_drive: false,
            is_removable: false,
            recommended: true,
        };
        let val = serde_json::to_value(&drive).expect("to_value");
        assert_eq!(val["mountPoint"], "D:\\");
        assert_eq!(val["fileSystem"], "NTFS");
        assert_eq!(val["isNtfs"], true);
        assert_eq!(val["isSystemDrive"], false);

        let err = IpcError::from(TmError::FloodWait { seconds: 15 });
        let eval = serde_json::to_value(&err).expect("to_value");
        assert_eq!(eval["code"], "flood_wait");
        assert_eq!(eval["retryAfterSecs"], 15);
    }

    #[test]
    fn onboarding_state_defaults_clean_v2_steps() {
        let state = OnboardingState {
            step: OnboardingStep::Storage,
            has_bootstrap: false,
            has_sync_root: false,
            has_data_dir: false,
            has_primary_account: false,
            has_channel: false,
            has_vault_key: false,
            detected_snapshot: None,
            sync_root: None,
            data_dir: None,
            cache_limit_bytes: 10 * 1024 * 1024 * 1024,
            language: Language::Vi,
        };
        let json = serde_json::to_string(&state).expect("serialize");
        assert!(json.contains("\"step\":\"storage\""));
        assert!(json.contains("\"language\":\"vi\""));
        assert!(!json.to_lowercase().contains("webdav"));
        assert!(!json.to_lowercase().contains("admin"));
    }
}
