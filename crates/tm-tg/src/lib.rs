//! Telegram MTProto transport layer powered by `grammers` 0.12.0.
//!
//! Responsibilities:
//! - Object-safe async [`TgTransport`] trait + deterministic in-memory [`mock::MockTransport`]
//! - Custom DPAPI/SQLite-friendly [`SessionPersistence`] backing [`PersistedSession`]
//! - Proxy URL parsing & validation (`socks4`, `socks5`, `http`, `https`)
//! - QR (`auth.exportLoginToken` / `auth.importLoginToken`), Phone/OTP, and 2FA Cloud Password auth
//! - Parallel MTProto upload (512 KiB chunks, 1..=16 workers, resume skip, live rate limit, FloodWait)
//! - DC-aware random-offset `upload.getFile` downloads with automatic `FILE_REFERENCE_EXPIRED` refresh
//! - Batched server-side `messages.forwardMessages(drop_author = true)` mirroring and [`TgPool`]

pub mod error;
// Ensures critical-section's `std` impl is linked for hickory-proto 0.26.4 (via grammers-mtsender/proxy).
use critical_section as _;
pub mod grammers_transport;
mod md5;
pub mod mock;
pub mod pool;
pub mod proxy;
pub mod qr;
pub mod ratelimit;
pub mod session;
pub mod tracker;
pub mod transport;
pub mod types;

pub use error::{
    file_migrate_dc_id, flood_wait_seconds, is_channel_invalid_error,
    is_file_location_refreshable, is_file_ref_expired, is_tm_file_ref_expired,
    is_transient_rpc_error, is_unauthorized, map_invocation_error, map_sign_in_error,
    migrate_dc_id, rpc_flood_wait_seconds,
};
pub use grammers_transport::{GrammersConfig, GrammersTransport};
pub use mock::{MockHub, MockTransport};
pub use pool::TgPool;
pub use proxy::{ProxyConfig, ProxyScheme, validate_proxy_url};
pub use qr::{base64_encode, base64_url_encode, build_qr_login_token, login_token_url, render_qr_svg};
pub use ratelimit::RateLimiter;
pub use session::{
    MemoryPersistence, PersistedSession, PersistedSessionError, SessionPersistence,
    decode_session_data, encode_session_data,
};
pub use tm_core::{Result, TmError};
pub use tracker::{
    DEFAULT_FLOOD_WAIT_CAPACITY, DEFAULT_TRANSFER_HISTORY_CAPACITY, FloodWaitEvent, TransferTracker,
};
pub use transport::{AccountTransport, BoxFuture, TgTransport};
pub use types::*;
