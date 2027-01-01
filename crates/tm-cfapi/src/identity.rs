//! Compact binary placeholder identity and Windows FILETIME conversion helpers.

use tm_core::{NodeId, Result, TmError};
use uuid::Uuid;

/// 4-byte ASCII magic header stored inside every `CfApi` placeholder's `FileIdentity`.
pub const PLACEHOLDER_IDENTITY_MAGIC: [u8; 4] = *b"TM2P";
/// Current placeholder identity format version.
pub const PLACEHOLDER_IDENTITY_VERSION: u8 = 1;
/// Total encoded length of a `PlaceholderIdentity` buffer.
pub const PLACEHOLDER_IDENTITY_LEN: usize = 24;
/// Flag bit indicating that the placeholder represents a directory.
const FLAG_IS_DIR: u8 = 0x01;
/// Windows FILETIME ticks (100 ns) between 1601-01-01 and 1970-01-01.
const FILETIME_UNIX_EPOCH_TICKS: i128 = 116_444_736_000_000_000;
/// Number of 100 ns ticks in one millisecond.
const TICKS_PER_MS: i128 = 10_000;

/// Metadata embedded inside each NTFS Cloud Filter placeholder's opaque `FileIdentity`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaceholderIdentity {
    pub node_id: NodeId,
    pub is_dir: bool,
}

impl PlaceholderIdentity {
    /// Creates a new placeholder identity for the given node.
    #[inline]
    pub const fn new(node_id: NodeId, is_dir: bool) -> Self {
        Self { node_id, is_dir }
    }

    /// Encodes the identity into a fixed 24-byte layout:
    /// `[0..4] "TM2P" | [4] version=1 | [5] flags | [6..8] reserved | [8..24] UUID bytes`.
    pub fn encode(&self) -> [u8; PLACEHOLDER_IDENTITY_LEN] {
        let mut buf = [0u8; PLACEHOLDER_IDENTITY_LEN];
        buf[..4].copy_from_slice(&PLACEHOLDER_IDENTITY_MAGIC);
        buf[4] = PLACEHOLDER_IDENTITY_VERSION;
        buf[5] = if self.is_dir { FLAG_IS_DIR } else { 0 };
        buf[8..24].copy_from_slice(self.node_id.as_uuid().as_bytes());
        buf
    }

    /// Decodes a `PlaceholderIdentity` from raw `FileIdentity` bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < PLACEHOLDER_IDENTITY_LEN {
            return Err(TmError::InvalidFormat(format!(
                "placeholder identity too short: {} bytes (expected {PLACEHOLDER_IDENTITY_LEN})",
                bytes.len()
            )));
        }
        if bytes[..4] != PLACEHOLDER_IDENTITY_MAGIC {
            return Err(TmError::InvalidFormat(
                "invalid placeholder identity magic".into(),
            ));
        }
        if bytes[4] != PLACEHOLDER_IDENTITY_VERSION {
            return Err(TmError::InvalidFormat(format!(
                "unsupported placeholder identity version: {}",
                bytes[4]
            )));
        }
        let is_dir = (bytes[5] & FLAG_IS_DIR) != 0;
        let mut uuid_bytes = [0u8; 16];
        uuid_bytes.copy_from_slice(&bytes[8..24]);
        let node_id = NodeId::from_uuid(Uuid::from_bytes(uuid_bytes));
        Ok(Self { node_id, is_dir })
    }
}

/// Converts Unix milliseconds to Windows FILETIME (100 ns intervals since 1601-01-01 UTC).
#[inline]
pub fn filetime_from_unix_ms(unix_ms: i64) -> i64 {
    let ticks = (i128::from(unix_ms) * TICKS_PER_MS) + FILETIME_UNIX_EPOCH_TICKS;
    ticks.clamp(0, i128::from(i64::MAX)) as i64
}

/// Converts Windows FILETIME (100 ns intervals since 1601-01-01 UTC) to Unix milliseconds.
#[inline]
pub fn unix_ms_from_filetime(filetime: i64) -> i64 {
    let diff = i128::from(filetime) - FILETIME_UNIX_EPOCH_TICKS;
    (diff / TICKS_PER_MS).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

/// Converts a `SystemTime` to Unix milliseconds (negative values for pre-epoch times, clamped to `i64` range).
pub fn unix_ms_from_system_time(time: std::time::SystemTime) -> i64 {
    match time.duration_since(std::time::UNIX_EPOCH) {
        Ok(dur) => dur.as_millis().min(i64::MAX as u128) as i64,
        Err(err) => {
            let ms = err.duration().as_millis().min(i64::MAX as u128) as i64;
            -ms
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholder_identity_roundtrips_file_and_dir() {
        let file_id = PlaceholderIdentity::new(NodeId::new(), false);
        let encoded = file_id.encode();
        assert_eq!(&encoded[..4], b"TM2P");
        assert_eq!(encoded[4], 1);
        assert_eq!(PlaceholderIdentity::decode(&encoded).unwrap(), file_id);

        let dir_id = PlaceholderIdentity::new(NodeId::new(), true);
        let dir_encoded = dir_id.encode();
        assert_eq!(dir_encoded[5] & FLAG_IS_DIR, FLAG_IS_DIR);
        assert_eq!(PlaceholderIdentity::decode(&dir_encoded).unwrap(), dir_id);
    }

    #[test]
    fn placeholder_identity_rejects_corrupt_buffers() {
        assert!(PlaceholderIdentity::decode(&[0u8; 4]).is_err());

        let mut bad_magic = PlaceholderIdentity::new(NodeId::new(), false).encode();
        bad_magic[0] = b'X';
        assert!(PlaceholderIdentity::decode(&bad_magic).is_err());

        let mut bad_ver = PlaceholderIdentity::new(NodeId::new(), false).encode();
        bad_ver[4] = 99;
        assert!(PlaceholderIdentity::decode(&bad_ver).is_err());
    }

    #[test]
    fn filetime_unix_ms_roundtrips() {
        let epoch_ft = filetime_from_unix_ms(0);
        assert_eq!(epoch_ft, 116_444_736_000_000_000);
        assert_eq!(unix_ms_from_filetime(epoch_ft), 0);

        let sample = 1_767_225_600_123_i64;
        assert_eq!(unix_ms_from_filetime(filetime_from_unix_ms(sample)), sample);
    }
}
