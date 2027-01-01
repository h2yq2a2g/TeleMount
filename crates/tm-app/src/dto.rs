//! App-level Tauri v2 IPC DTOs matching `ui/src/lib/types.ts` (camelCase JSON).

use serde::{Deserialize, Serialize};
use tm_core::{
    AccountId, AccountRole, IpcError, LocalConfig, NodeId, SyncFolderMode, TmError,
};

/// IPC command result alias with structured `IpcError`.
pub type IpcResult<T> = std::result::Result<T, IpcError>;

/// Converts any `TmError` into `IpcError`.
#[inline]
pub fn to_ipc_err(err: TmError) -> IpcError {
    IpcError::from(err)
}

/// Converts a UUID string passed over IPC into a typed ID.
pub fn parse_ipc_id<T>(raw: &str, label: &str) -> IpcResult<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    raw.trim()
        .parse::<T>()
        .map_err(|e| IpcError::from(TmError::InvalidInput(format!("invalid {label}: {e}"))))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultFileEntry {
    pub node_id: NodeId,
    pub name: String,
    pub rel_path: String,
    pub plain_size: u64,
    pub updated_at: i64,
    pub version_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuggestedStoragePaths {
    pub sync_root: String,
    pub data_dir: String,
    pub recommended_drive: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageValidationResult {
    pub valid: bool,
    pub is_ntfs: bool,
    pub file_system: String,
    pub free_bytes: u64,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TgAuthStep {
    WaitingQr,
    CodeSent,
    PasswordRequired,
    Authorized,
    Expired,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QrLoginState {
    pub session_key: String,
    pub svg: String,
    pub expires_at: i64,
    pub status: TgAuthStep,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TgAuthStatus {
    pub session_key: String,
    pub step: TgAuthStep,
    pub password_hint: Option<String>,
    pub phone_masked: Option<String>,
    pub account_label: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelSummary {
    pub channel_id: i64,
    /// Decimal string representation of Telegram's signed 64-bit `access_hash`
    /// to avoid IEEE-754 f64 precision loss (> 2^53) across JSON IPC.
    pub access_hash: String,
    pub title: String,
    pub is_private: bool,
    pub is_megagroup: bool,
    pub can_post: bool,
    pub has_snapshot: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSummary {
    pub account_id: AccountId,
    pub role: AccountRole,
    pub label: String,
    pub phone_hint: Option<String>,
    pub channel_id: i64,
    pub channel_title: String,
    pub enabled: bool,
    pub connected: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FreeCacheResult {
    pub files_dehydrated: u64,
    pub bytes_freed: u64,
    pub skipped_locked: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppSettings {
    #[serde(flatten)]
    pub config: LocalConfig,
    pub multi_device_sync_enabled: bool,
    pub multi_device_sync_interval_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyValidationResult {
    pub valid: bool,
    pub scheme: Option<String>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateInfo {
    pub current_version: String,
    pub latest_version: Option<String>,
    pub update_available: bool,
    pub release_notes: Option<String>,
    pub published_at: Option<String>,
    pub checked_at: i64,
    #[serde(default)]
    pub configured: bool,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddSyncPairRequest {
    pub label: String,
    pub local_path: String,
    pub remote_display_path: String,
    pub mode: SyncFolderMode,
    pub ignore_patterns: Vec<String>,
}
