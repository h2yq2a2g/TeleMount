//! Binary format constants for `TM2B` objects, KDF contexts, and default engine thresholds.

/// 4-byte ASCII magic header for every encrypted TeleMount v2 object (pack entry or large part).
pub const TM2B_MAGIC: [u8; 4] = *b"TM2B";
/// Format version byte for `TM2B`.
pub const TM2B_VERSION: u8 = 2;
/// Cipher identifier for AES-256-GCM.
pub const TM2B_CIPHER_AES_256_GCM: u8 = 1;
/// Log2 plaintext block size (`1 << 18` = 256 KiB).
pub const TM2B_BLOCK_SHIFT: u8 = 18;
/// Plaintext block size in bytes (256 KiB).
pub const TM2B_BLOCK_SIZE: usize = 1 << TM2B_BLOCK_SHIFT;
/// Default flags byte (`0` = raw fixed-stride blocks for O(1) random seek).
pub const TM2B_FLAGS_RAW_FIXED_STRIDE: u8 = 0;

/// Fixed authenticated header size in bytes:
/// `[0..4] magic | [4] version | [5] cipher_id | [6] block_shift | [7] flags | [8..24] obj_id | [24..32] plain_size`
pub const TM2B_HEADER_SIZE: usize = 32;
/// AES-256-GCM authentication tag length in bytes.
pub const TM2B_TAG_SIZE: usize = 16;
/// AES-256-GCM nonce length in bytes (`obj_id[0..4] || u64_le(block_idx)`).
pub const TM2B_NONCE_SIZE: usize = 12;
/// Random per-object seed size in bytes.
pub const TM2B_OBJ_ID_SIZE: usize = 16;
/// Ciphertext stride for each full block (`TM2B_BLOCK_SIZE + TM2B_TAG_SIZE`).
pub const TM2B_BLOCK_CIPHER_STRIDE: usize = TM2B_BLOCK_SIZE + TM2B_TAG_SIZE;

/// Salt size in bytes for Argon2id vault derivation.
pub const TM2B_SALT_SIZE: usize = 16;
/// Symmetric key size in bytes (256-bit).
pub const TM2B_KEY_SIZE: usize = 32;
/// Keyed BLAKE3 content hash length in bytes.
pub const TM2B_HASH_SIZE: usize = 32;

/// BLAKE3 KDF domain separation contexts.
pub const TM2B_KDF_DATA_CONTEXT: &str = "telemount-v2-data";
pub const TM2B_KDF_META_CONTEXT: &str = "telemount-v2-meta";
pub const TM2B_KDF_DEDUP_CONTEXT: &str = "telemount-v2-dedup";

/// Argon2id parameters from the architecture specification (`m = 64 MiB, t = 3, p = 4`).
pub const ARGON2_MEMORY_KIB: u32 = 64 * 1024;
pub const ARGON2_TIME_COST: u32 = 3;
pub const ARGON2_PARALLELISM: u32 = 4;

/// Default engine and storage thresholds.
pub const DEFAULT_SMALL_FILE_THRESHOLD_BYTES: u64 = 32 * 1024 * 1024; // 32 MiB
pub const DEFAULT_PACK_TARGET_BYTES: u64 = 512 * 1024 * 1024; // 512 MiB
pub const DEFAULT_PACK_IDLE_SECS: u64 = 10;
pub const DEFAULT_LARGE_PART_SIZE_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB
pub const DEFAULT_COMPACT_DEAD_RATIO: f64 = 0.40;
pub const DEFAULT_CACHE_LIMIT_BYTES: u64 = 10 * 1024 * 1024 * 1024; // 10 GiB
pub const DEFAULT_READ_AHEAD_BYTES: usize = 4 * 1024 * 1024; // 4 MiB
pub const DEFAULT_RAM_READ_BUFFER_BYTES: usize = 32 * 1024 * 1024; // 32 MiB
pub const DEFAULT_MAX_VERSIONS: u32 = 10;
pub const DEFAULT_VERSION_RETENTION_DAYS: u32 = 30;
pub const DEFAULT_TRASH_RETENTION_DAYS: u32 = 30;
pub const DEFAULT_SNAPSHOT_KEEP_COUNT: u32 = 5;
pub const DEFAULT_MIRROR_BATCH_SIZE: usize = 50;
pub const DEFAULT_UPLOAD_THREADS: u32 = 4;
pub const DEFAULT_CFAPI_DEBOUNCE_MS: u64 = 500;
pub const DEFAULT_LOCAL_SYNC_DEBOUNCE_MS: u64 = 1500;

/// Telegram `upload.getFile` optimal read chunk (512 KiB = 2 plaintext crypto blocks).
pub const TG_GET_FILE_CHUNK_SIZE: usize = 512 * 1024;

/// Standard filenames and prefixes.
pub const BOOTSTRAP_DIR_NAME: &str = "TeleMount";
pub const BOOTSTRAP_FILE_NAME: &str = "bootstrap.json";
pub const DB_FILE_NAME: &str = "telemount.db";
pub const PACKS_DIR_NAME: &str = "packs";
pub const LOGS_DIR_NAME: &str = "logs";
pub const PACK_FILE_PREFIX: &str = "pack-";
pub const OPLOG_FILE_PREFIX: &str = "tm2-op-";
pub const SNAPSHOT_FILE_PREFIX: &str = "tm2-snap-";
pub const SNAPSHOT_FILE_EXT: &str = ".tm2db";

/// Current schema version for `bootstrap.json` and `OpLogEnvelope`.
pub const BOOTSTRAP_SCHEMA_VERSION: u32 = 2;
pub const OPLOG_SCHEMA_VERSION: u8 = 2;

/// Number of `TM2B` blocks required to store `plain_size` bytes (`0` for an empty file).
#[inline]
pub const fn tm2b_block_count(plain_size: u64) -> u64 {
    if plain_size == 0 {
        0
    } else {
        plain_size.div_ceil(TM2B_BLOCK_SIZE as u64)
    }
}

/// Total encrypted byte length (header + ciphertext blocks + GCM tags) for `plain_size` bytes.
#[inline]
pub const fn tm2b_cipher_size(plain_size: u64) -> u64 {
    let blocks = tm2b_block_count(plain_size);
    (TM2B_HEADER_SIZE as u64)
        .saturating_add(plain_size)
        .saturating_add(blocks.saturating_mul(TM2B_TAG_SIZE as u64))
}

/// O(1) crypto block index containing `plain_offset`.
#[inline]
pub const fn tm2b_block_index(plain_offset: u64) -> u64 {
    plain_offset >> TM2B_BLOCK_SHIFT
}

/// O(1) ciphertext byte offset of `block_index` inside a blob starting at `blob_offset`.
#[inline]
pub const fn tm2b_block_cipher_offset(blob_offset: u64, block_index: u64) -> u64 {
    blob_offset
        .saturating_add(TM2B_HEADER_SIZE as u64)
        .saturating_add(block_index.saturating_mul(TM2B_BLOCK_CIPHER_STRIDE as u64))
}

/// Plaintext byte length of `block_index` for an object of size `plain_size`.
#[inline]
pub const fn tm2b_block_plain_len(plain_size: u64, block_index: u64) -> usize {
    let start = block_index.saturating_mul(TM2B_BLOCK_SIZE as u64);
    if start >= plain_size {
        return 0;
    }
    let remaining = plain_size - start;
    if remaining >= TM2B_BLOCK_SIZE as u64 {
        TM2B_BLOCK_SIZE
    } else {
        remaining as usize
    }
}

/// Computes the deterministic 12-byte AES-256-GCM nonce for `block_index`:
/// `obj_id[0..4] || u64_le(block_index)`.
#[inline]
pub fn tm2b_block_nonce(obj_id: &[u8; TM2B_OBJ_ID_SIZE], block_index: u64) -> [u8; TM2B_NONCE_SIZE] {
    let mut nonce = [0u8; TM2B_NONCE_SIZE];
    nonce[..4].copy_from_slice(&obj_id[..4]);
    nonce[4..].copy_from_slice(&block_index.to_le_bytes());
    nonce
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tm2b_constants_match_spec() {
        assert_eq!(&TM2B_MAGIC, b"TM2B");
        assert_eq!(TM2B_VERSION, 2);
        assert_eq!(TM2B_BLOCK_SHIFT, 18);
        assert_eq!(TM2B_BLOCK_SIZE, 262_144);
        assert_eq!(TM2B_HEADER_SIZE, 32);
        assert_eq!(TM2B_TAG_SIZE, 16);
        assert_eq!(TM2B_NONCE_SIZE, 12);
        assert_eq!(TM2B_BLOCK_CIPHER_STRIDE, 262_160);
    }

    #[test]
    fn tm2b_seek_and_size_math() {
        assert_eq!(tm2b_block_count(0), 0);
        assert_eq!(tm2b_cipher_size(0), 32);

        assert_eq!(tm2b_block_count(1), 1);
        assert_eq!(tm2b_cipher_size(1), 32 + 1 + 16);

        assert_eq!(tm2b_block_count(TM2B_BLOCK_SIZE as u64), 1);
        assert_eq!(
            tm2b_cipher_size(TM2B_BLOCK_SIZE as u64),
            (TM2B_HEADER_SIZE + TM2B_BLOCK_CIPHER_STRIDE) as u64
        );

        let size = TM2B_BLOCK_SIZE as u64 + 100;
        assert_eq!(tm2b_block_count(size), 2);
        assert_eq!(tm2b_block_index(0), 0);
        assert_eq!(tm2b_block_index(TM2B_BLOCK_SIZE as u64 - 1), 0);
        assert_eq!(tm2b_block_index(TM2B_BLOCK_SIZE as u64), 1);
        assert_eq!(tm2b_block_plain_len(size, 0), TM2B_BLOCK_SIZE);
        assert_eq!(tm2b_block_plain_len(size, 1), 100);
        assert_eq!(tm2b_block_plain_len(size, 2), 0);

        assert_eq!(tm2b_block_cipher_offset(1024, 0), 1056);
        assert_eq!(
            tm2b_block_cipher_offset(1024, 2),
            1024 + 32 + 2 * (TM2B_BLOCK_CIPHER_STRIDE as u64)
        );
    }

    #[test]
    fn tm2b_nonce_layout_is_deterministic() {
        let obj_id = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let n0 = tm2b_block_nonce(&obj_id, 0);
        let n1 = tm2b_block_nonce(&obj_id, 1);
        assert_eq!(&n0[..4], &[1, 2, 3, 4]);
        assert_eq!(&n0[4..], &0u64.to_le_bytes());
        assert_eq!(&n1[4..], &1u64.to_le_bytes());
        assert_ne!(n0, n1);
    }
}
