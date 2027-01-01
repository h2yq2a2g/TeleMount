//! Domain types and protocol constants for the Telegram MTProto transport layer.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use grammers_tl_types as tl;
use tm_core::{AccountId, NodeId};

/// Telegram upload/download part size (512 KiB — maximum chunk allowed by `upload.getFile`
/// and `upload.saveBigFilePart`).
pub const MAX_UPLOAD_PART_SIZE: usize = 512 * 1024;
/// Minimum chunk size/alignment for Telegram `upload.getFile` when `precise = true` (4 KiB).
pub const MIN_DOWNLOAD_CHUNK_SIZE: usize = 4 * 1024;
/// Maximum chunk size for a single Telegram `upload.getFile` RPC (512 KiB).
pub const MAX_DOWNLOAD_CHUNK_SIZE: usize = tm_core::TG_GET_FILE_CHUNK_SIZE;
/// Telegram threshold above which `upload.saveBigFilePart` must be used (10 MiB).
pub const BIG_FILE_THRESHOLD_BYTES: u64 = 10 * 1024 * 1024;
/// Telegram non-Premium part-count limit for `upload.saveBigFilePart` (4000 * 512 KiB = 2 GiB).
pub const MAX_UPLOAD_PARTS_STANDARD: i32 = 4000;
/// Telegram Premium part-count limit for `upload.saveBigFilePart` (8000 * 512 KiB = 4 GiB).
pub const MAX_UPLOAD_PARTS_PREMIUM: i32 = 8000;
/// Maximum message IDs forwarded per `messages.forwardMessages` RPC batch.
pub const MAX_FORWARD_BATCH_SIZE: usize = tm_core::DEFAULT_MIRROR_BATCH_SIZE;
/// Maximum message IDs deleted per `channels.deleteMessages` RPC batch.
pub const MAX_DELETE_BATCH_SIZE: usize = 100;
/// Minimum allowed concurrent MTProto upload workers.
pub const MIN_UPLOAD_THREADS: u32 = 1;
/// Maximum allowed concurrent MTProto upload workers.
pub const MAX_UPLOAD_THREADS: u32 = 16;

/// Live connection state of a single Telegram account transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Reconnecting,
    Unauthorized,
    Error(String),
}

impl ConnectionState {
    /// Returns `true` when the transport has an active authorized connection.
    #[inline]
    pub const fn is_connected(&self) -> bool {
        matches!(self, Self::Connected)
    }
}

/// Lightweight handle identifying a Telegram channel (`channel_id` + `access_hash`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChannelRef {
    pub channel_id: i64,
    pub access_hash: i64,
}

impl ChannelRef {
    #[inline]
    pub const fn new(channel_id: i64, access_hash: i64) -> Self {
        Self {
            channel_id,
            access_hash,
        }
    }

    #[inline]
    pub fn to_input_channel(self) -> tl::enums::InputChannel {
        tl::types::InputChannel {
            channel_id: self.channel_id,
            access_hash: self.access_hash,
        }
        .into()
    }

    #[inline]
    pub fn to_input_peer(self) -> tl::enums::InputPeer {
        tl::types::InputPeerChannel {
            channel_id: self.channel_id,
            access_hash: self.access_hash,
        }
        .into()
    }
}

/// Channel metadata returned when listing, resolving, or creating private storage channels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelInfo {
    pub channel_id: i64,
    pub access_hash: i64,
    pub title: String,
    pub username: Option<String>,
    pub is_broadcast: bool,
    pub is_megagroup: bool,
    pub is_creator: bool,
    pub can_post: bool,
}

impl ChannelInfo {
    /// Returns the lightweight `ChannelRef` for subsequent RPC calls.
    #[inline]
    pub const fn as_ref(&self) -> ChannelRef {
        ChannelRef {
            channel_id: self.channel_id,
            access_hash: self.access_hash,
        }
    }
}

/// Complete Telegram document coordinates returned by uploads, forwards, refreshes, and scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadedDoc {
    pub msg_id: i64,
    pub file_id: i64,
    pub access_hash: i64,
    pub dc_id: i32,
    pub file_ref: Vec<u8>,
    pub size: u64,
    pub file_name: String,
    pub caption: String,
    pub mime_type: String,
    /// Unix timestamp in seconds from the Telegram message header.
    pub date: i64,
}

impl UploadedDoc {
    /// Extracts the minimal `DocLocator` needed for `download_chunk` / `download_full`.
    #[inline]
    pub fn locator(&self) -> DocLocator {
        DocLocator {
            msg_id: self.msg_id,
            file_id: self.file_id,
            access_hash: self.access_hash,
            file_ref: self.file_ref.clone(),
            dc_id: self.dc_id,
        }
    }
}

/// Addressing information for random-offset or full document downloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocLocator {
    pub msg_id: i64,
    pub file_id: i64,
    pub access_hash: i64,
    pub file_ref: Vec<u8>,
    pub dc_id: i32,
}

/// Filter passed to `list_channel_docs` for OpLog discovery, `.tm2db` snapshots,
/// orphan scans, and vault verification.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListDocsFilter {
    /// If `Some`, keep only documents whose `file_name` or `caption` starts with this prefix.
    pub prefix: Option<String>,
    /// Exclusive lower bound on `msg_id` (returns messages with `msg_id > min_msg_id`).
    pub min_msg_id: i64,
    /// Optional inclusive upper bound on `msg_id` (`0` = no upper bound).
    pub max_msg_id: i64,
    /// Maximum number of matching documents to return (`0` = unlimited scan).
    pub limit: usize,
}

/// Callback invoked whenever a 512 KiB upload part finishes successfully (for checkpoints).
pub type PartUploadedCallback = Arc<dyn Fn(i32) + Send + Sync>;
/// Callback invoked on upload/download progress updates `(bytes_done, bytes_total)`.
pub type ProgressCallback = Arc<dyn Fn(u64, u64) + Send + Sync>;

/// Parameters controlling a streaming `upload_blob` operation.
#[derive(Clone)]
pub struct UploadRequest {
    pub file_name: String,
    pub caption: String,
    pub mime_type: String,
    pub total_size: u64,
    /// Number of concurrent part-upload workers (clamped to `1..=16`).
    pub threads: u32,
    /// Optional caller-supplied transfer ID for `TransferTracker` correlation.
    pub transfer_id: Option<String>,
    /// Optional catalog node ID for UI transfer rows.
    pub node_id: Option<NodeId>,
    /// Checkpointed Telegram upload `file_id` required when `skip_parts` is non-empty.
    pub file_id: Option<i64>,
    /// Maximum allowed 512 KiB upload parts (defaults to [`MAX_UPLOAD_PARTS_STANDARD`] = 4000).
    pub max_parts: i32,
    /// Zero-based 512 KiB part indices already uploaded in a previous attempt (skipped for resume).
    pub skip_parts: HashSet<i32>,
    /// Optional callback invoked after each part is persisted on Telegram.
    pub on_part_uploaded: Option<PartUploadedCallback>,
    /// Optional callback invoked as cumulative bytes complete.
    pub on_progress: Option<ProgressCallback>,
}

impl UploadRequest {
    /// Constructs a request with sensible defaults (`application/octet-stream`, 4 workers).
    pub fn new(file_name: impl Into<String>, caption: impl Into<String>, total_size: u64) -> Self {
        Self {
            file_name: file_name.into(),
            caption: caption.into(),
            mime_type: "application/octet-stream".to_string(),
            total_size,
            threads: tm_core::DEFAULT_UPLOAD_THREADS,
            transfer_id: None,
            node_id: None,
            file_id: None,
            max_parts: MAX_UPLOAD_PARTS_STANDARD,
            skip_parts: HashSet::new(),
            on_part_uploaded: None,
            on_progress: None,
        }
    }

    /// Clamps requested worker concurrency into `1..=16`.
    #[inline]
    pub fn clamped_threads(&self) -> usize {
        self.threads.clamp(MIN_UPLOAD_THREADS, MAX_UPLOAD_THREADS) as usize
    }
}

impl fmt::Debug for UploadRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadRequest")
            .field("file_name", &self.file_name)
            .field("caption", &self.caption)
            .field("mime_type", &self.mime_type)
            .field("total_size", &self.total_size)
            .field("threads", &self.threads)
            .field("transfer_id", &self.transfer_id)
            .field("node_id", &self.node_id)
            .field("file_id", &self.file_id)
            .field("max_parts", &self.max_parts)
            .field("skip_parts_count", &self.skip_parts.len())
            .finish()
    }
}

/// Basic authenticated Telegram user profile returned after sign-in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthUserInfo {
    pub user_id: i64,
    pub first_name: String,
    pub last_name: Option<String>,
    pub username: Option<String>,
    pub phone: Option<String>,
}

/// Exported QR login challenge ready to display in the Tauri UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QrLoginToken {
    /// Raw Telegram login token bytes.
    pub token: Vec<u8>,
    /// Canonical `tg://login?token=...` deep-link encoded into the QR code.
    pub url: String,
    /// Inline SVG markup (`<svg ...>`).
    pub svg: String,
    /// Ready-to-render `data:image/svg+xml;base64,...` URI.
    pub data_uri: String,
    /// Unix expiration timestamp in seconds.
    pub expires: i64,
}

/// Result of polling `auth.exportLoginToken` during QR login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QrPollResult {
    /// Token is still waiting to be scanned (may carry a refreshed token if rotated).
    Pending(QrLoginToken),
    /// QR login succeeded and the session is now authorized.
    Authorized(AuthUserInfo),
    /// Account has Telegram 2FA Cloud Password enabled; call `check_password`.
    PasswordRequired { hint: Option<String> },
    /// Token expired before being scanned.
    Expired,
}

/// Result of submitting a phone OTP verification code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInOutcome {
    Authorized(AuthUserInfo),
    PasswordRequired { hint: Option<String> },
    SignUpRequired,
}

/// Credentials and network configuration for a Telegram account (secrets redacted in `Debug`).
#[derive(Clone)]
pub struct AccountCredentials {
    pub account_id: AccountId,
    pub api_id: i32,
    pub api_hash: String,
    pub proxy_url: Option<String>,
}

impl fmt::Debug for AccountCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccountCredentials")
            .field("account_id", &self.account_id)
            .field("api_id", &self.api_id)
            .field("api_hash", &"<redacted>")
            .field(
                "proxy_url",
                &self.proxy_url.as_ref().map(|_| "<configured>"),
            )
            .finish()
    }
}

/// Telegram `upload.getFile` chunk boundary (1 MiB): a single request must never cross it.
pub const TG_GET_FILE_BOUNDARY_BYTES: u64 = 1024 * 1024;

/// Computes an aligned `upload.getFile` window for any arbitrary `(offset, limit)` request.
///
/// Returns `(aligned_offset, aligned_limit, slice_start, slice_len)`:
/// - `aligned_offset` is rounded down to a 4 KiB boundary (`precise = true`).
/// - `aligned_limit` is a `4 KiB..=512 KiB` power-of-two divisor of `1 MiB` (`1_048_576 % limit == 0`)
///   clamped so `[aligned_offset, aligned_offset + aligned_limit)` never crosses a 1 MiB boundary
///   (`aligned_offset / 1_048_576 == (aligned_offset + aligned_limit - 1) / 1_048_576`).
/// - `slice_start` is `offset - aligned_offset`.
/// - `slice_len` is how many requested bytes can be satisfied from this single RPC response.
pub fn align_get_file_window(offset: u64, limit: usize) -> (u64, i32, usize, usize) {
    let align = MIN_DOWNLOAD_CHUNK_SIZE as u64;
    let max_chunk = MAX_DOWNLOAD_CHUNK_SIZE as u64;

    if limit == 0 {
        let aligned_off = (offset / align) * align;
        return (aligned_off, MIN_DOWNLOAD_CHUNK_SIZE as i32, 0, 0);
    }

    let aligned_offset = (offset / align) * align;
    let slice_start = (offset - aligned_offset) as usize;

    // Telegram requires `offset / 1 MiB == (offset + limit - 1) / 1 MiB` and `1 MiB % limit == 0`.
    let rem_in_1mib = (TG_GET_FILE_BOUNDARY_BYTES - (aligned_offset % TG_GET_FILE_BOUNDARY_BYTES))
        .min(max_chunk);
    let max_pow2_limit =
        (1u64 << (u64::BITS - 1 - rem_in_1mib.leading_zeros())).clamp(align, max_chunk);

    // Total bytes needed from `aligned_offset` to cover the request (rounded up to a power-of-two
    // divisor of 1 MiB in `4 KiB..=512 KiB`, then clamped within the current 1 MiB chunk).
    let needed = (slice_start as u64).saturating_add(limit as u64);
    let desired_pow2 = needed
        .clamp(align, max_chunk)
        .next_power_of_two()
        .min(max_chunk);
    let aligned_limit = desired_pow2.min(max_pow2_limit) as usize;

    let slice_len = aligned_limit.saturating_sub(slice_start).min(limit);

    (aligned_offset, aligned_limit as i32, slice_start, slice_len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn align_get_file_window_handles_aligned_and_unaligned_ranges() {
        // Aligned 512 KiB read at offset 0.
        assert_eq!(
            align_get_file_window(0, MAX_DOWNLOAD_CHUNK_SIZE),
            (0, MAX_DOWNLOAD_CHUNK_SIZE as i32, 0, MAX_DOWNLOAD_CHUNK_SIZE)
        );

        // Tiny unaligned read inside the first 4 KiB page.
        assert_eq!(align_get_file_window(123, 50), (0, 4096, 123, 50));

        // Read straddling a 4 KiB boundary.
        assert_eq!(align_get_file_window(4090, 20), (0, 8192, 4090, 20));

        // Request larger than 512 KiB caps to 512 KiB window and returns partial slice_len.
        let (off, lim, start, len) = align_get_file_window(4096 + 100, 1024 * 1024);
        assert_eq!(off, 4096);
        assert_eq!(lim, MAX_DOWNLOAD_CHUNK_SIZE as i32);
        assert_eq!(start, 100);
        assert_eq!(len, MAX_DOWNLOAD_CHUNK_SIZE - 100);

        // Zero-length read.
        assert_eq!(align_get_file_window(5000, 0), (4096, 4096, 0, 0));
    }

    fn assert_tg_get_file_invariants(offset: u64, limit: usize) -> (u64, i32, usize, usize) {
        let (aligned_offset, aligned_limit, slice_start, slice_len) =
            align_get_file_window(offset, limit);
        let lim_u64 = u64::try_from(aligned_limit).expect("positive aligned_limit");
        assert_eq!(
            aligned_offset % MIN_DOWNLOAD_CHUNK_SIZE as u64,
            0,
            "aligned_offset {aligned_offset} not 4 KiB aligned for ({offset}, {limit})"
        );
        assert!(
            lim_u64 >= MIN_DOWNLOAD_CHUNK_SIZE as u64 && lim_u64 <= MAX_DOWNLOAD_CHUNK_SIZE as u64,
            "aligned_limit {lim_u64} out of 4 KiB..=512 KiB for ({offset}, {limit})"
        );
        assert!(
            lim_u64.is_power_of_two(),
            "aligned_limit {lim_u64} is not a power of two for ({offset}, {limit})"
        );
        assert_eq!(
            TG_GET_FILE_BOUNDARY_BYTES % lim_u64,
            0,
            "1 MiB not divisible by aligned_limit {lim_u64} for ({offset}, {limit})"
        );
        assert_eq!(
            aligned_offset / TG_GET_FILE_BOUNDARY_BYTES,
            (aligned_offset + lim_u64 - 1) / TG_GET_FILE_BOUNDARY_BYTES,
            "window [{aligned_offset}, {}) crosses 1 MiB boundary for ({offset}, {limit})",
            aligned_offset + lim_u64
        );
        assert!(slice_start + slice_len <= aligned_limit as usize);
        if limit > 0 {
            assert_eq!(offset - aligned_offset, slice_start as u64);
            assert!(slice_len > 0, "must make forward progress for ({offset}, {limit})");
            assert!(slice_len <= limit);
        } else {
            assert_eq!((slice_start, slice_len), (0, 0));
        }
        (aligned_offset, aligned_limit, slice_start, slice_len)
    }

    fn simulate_chunk_loop(offset: u64, limit: usize) -> usize {
        let mut cur = offset;
        let mut remaining = limit;
        let mut steps = 0usize;
        while remaining > 0 {
            let (_off, _lim, _start, slice_len) = assert_tg_get_file_invariants(cur, remaining);
            cur = cur.checked_add(slice_len as u64).unwrap();
            remaining -= slice_len;
            steps += 1;
            assert!(steps <= 64, "too many steps for ({offset}, {limit})");
        }
        assert_eq!(cur, offset + limit as u64);
        steps
    }

    #[test]
    fn align_get_file_window_enforces_1mib_boundary_and_divisors() {
        // 17 MiB TM2B block 264: 64 B header + 264 * (65536 + 16) = 17_305_792.
        let (off, lim, start, len) = assert_tg_get_file_invariants(17_305_792, 524_288);
        assert_eq!(off, 17_305_600);
        assert_eq!(lim, 262_144);
        assert_eq!(start, 192);
        assert_eq!(len, 262_144 - 192);
        assert!(simulate_chunk_loop(17_305_792, 524_288) > 1);

        // 256 KiB TM2B block 3 (32 B header + 3 * 262_160 = 786_512, len = 262_160).
        let (off, lim, start, len) = assert_tg_get_file_invariants(786_512, 262_160);
        assert_eq!(off, 786_432);
        assert_eq!(lim, 262_144);
        assert_eq!(start, 80);
        assert_eq!(len, 262_144 - 80);
        assert_eq!(simulate_chunk_loop(786_512, 262_160), 2);

        // Pack entry straddling the 1 MiB boundary.
        let (off, lim, start, len) = assert_tg_get_file_invariants(1_048_550, 64);
        assert_eq!(off, 1_044_480);
        assert_eq!(lim, 4096);
        assert_eq!(start, 4070);
        assert_eq!(len, 26);
        assert_eq!(simulate_chunk_loop(1_048_550, 64), 2);

        // Large offsets (e.g. > 2 GiB file near a 1 MiB boundary) and small offsets.
        let base_2gib: u64 = 2 * 1024 * 1024 * 1024;
        simulate_chunk_loop(base_2gib - 12_345, 700_000);
        simulate_chunk_loop(base_2gib - 1, 2);
        simulate_chunk_loop(0, 1);
        simulate_chunk_loop(1, 3 * 1024 * 1024 + 777);

        // Exhaustive sweep across every 4 KiB page in a 1 MiB chunk with representative lengths.
        for page in 0..(TG_GET_FILE_BOUNDARY_BYTES / MIN_DOWNLOAD_CHUNK_SIZE as u64) {
            let page_base = page * MIN_DOWNLOAD_CHUNK_SIZE as u64;
            for delta in [0u64, 1, 2048, 4095] {
                let off = page_base + delta;
                for len in [0usize, 1, 64, 4096, 12_000, 65_536, 262_160, 524_288, 1_500_000] {
                    assert_tg_get_file_invariants(off, len);
                }
            }
        }
    }

    #[test]
    fn upload_request_clamps_threads() {
        let mut req = UploadRequest::new("a.bin", "", 1024);
        req.threads = 0;
        assert_eq!(req.clamped_threads(), 1);
        req.threads = 64;
        assert_eq!(req.clamped_threads(), 16);
        req.threads = 6;
        assert_eq!(req.clamped_threads(), 6);
    }

    #[test]
    fn account_credentials_debug_redacts_secrets() {
        let creds = AccountCredentials {
            account_id: AccountId::new(),
            api_id: 12345,
            api_hash: "super-secret-hash".into(),
            proxy_url: Some("socks5://user:pass@127.0.0.1:1080".into()),
        };
        let dbg = format!("{creds:?}");
        assert!(!dbg.contains("super-secret-hash"));
        assert!(!dbg.contains("pass"));
        assert!(dbg.contains("<redacted>"));
    }
}
