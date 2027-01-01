//! Unified error type and result alias for TeleMount v2.

use thiserror::Error;

/// Unified result alias used across all TeleMount workspace crates.
pub type Result<T> = std::result::Result<T, TmError>;

/// Unified error type returned by core engine, storage, crypto, transport, and OS layers.
#[derive(Debug, Error)]
pub enum TmError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("invalid format: {0}")]
    InvalidFormat(String),

    #[error("invalid path: {0}")]
    InvalidPath(String),

    #[error("selected volume is not NTFS: {0}")]
    NotNtfs(String),

    #[error("path overlap loop detected: {0}")]
    LoopDetected(String),

    #[error("cryptographic error: {0}")]
    Crypto(String),

    #[error("authentication required: {0}")]
    AuthRequired(String),

    #[error("telegram error: {0}")]
    Telegram(String),

    #[error("telegram flood wait: retry after {seconds}s")]
    FloodWait { seconds: u64 },

    #[error("database error: {0}")]
    Database(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("operation cancelled")]
    Cancelled,

    #[error("sync is paused")]
    Paused,

    #[error("no healthy mirror replica available: {0}")]
    MirrorUnavailable(String),

    #[error("cloud filter sync root error: {0}")]
    SyncRoot(String),

    #[error("configuration error: {0}")]
    Configuration(String),

    #[error("internal error: {0}")]
    Internal(String),
}

impl TmError {
    /// Returns a stable machine-readable error code for IPC responses and i18n lookup.
    pub const fn error_code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not_found",
            Self::AlreadyExists(_) => "already_exists",
            Self::Conflict(_) => "conflict",
            Self::PermissionDenied(_) => "permission_denied",
            Self::InvalidInput(_) => "invalid_input",
            Self::InvalidFormat(_) => "invalid_format",
            Self::InvalidPath(_) => "invalid_path",
            Self::NotNtfs(_) => "not_ntfs",
            Self::LoopDetected(_) => "loop_detected",
            Self::Crypto(_) => "crypto",
            Self::AuthRequired(_) => "auth_required",
            Self::Telegram(_) => "telegram",
            Self::FloodWait { .. } => "flood_wait",
            Self::Database(_) => "database",
            Self::Io(_) => "io",
            Self::Serialization(_) => "serialization",
            Self::Cancelled => "cancelled",
            Self::Paused => "paused",
            Self::MirrorUnavailable(_) => "mirror_unavailable",
            Self::SyncRoot(_) => "sync_root",
            Self::Configuration(_) => "configuration",
            Self::Internal(_) => "internal",
        }
    }

    /// Returns `true` if a caller should retry the failed operation after backoff.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::FloodWait { .. } | Self::Telegram(_) => true,
            Self::Io(err) => matches!(
                err.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::AddrInUse
                    | std::io::ErrorKind::AddrNotAvailable
            ),
            _ => false,
        }
    }

    /// Returns the required wait time in seconds for rate-limited errors, if any.
    pub const fn retry_after_secs(&self) -> Option<u64> {
        match self {
            Self::FloodWait { seconds } => Some(*seconds),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_and_retryability() {
        let fw = TmError::FloodWait { seconds: 42 };
        assert_eq!(fw.error_code(), "flood_wait");
        assert!(fw.is_retryable());
        assert_eq!(fw.retry_after_secs(), Some(42));

        let nf = TmError::NotFound("doc.pdf".into());
        assert_eq!(nf.error_code(), "not_found");
        assert!(!nf.is_retryable());
        assert_eq!(nf.retry_after_secs(), None);

        let ntfs = TmError::NotNtfs("E:\\".into());
        assert_eq!(ntfs.error_code(), "not_ntfs");

        let permanent_io = TmError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "missing",
        ));
        assert!(!permanent_io.is_retryable());
        let denied_io = TmError::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "denied",
        ));
        assert!(!denied_io.is_retryable());
        let timeout_io = TmError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "timed out",
        ));
        assert!(timeout_io.is_retryable());
    }
}
