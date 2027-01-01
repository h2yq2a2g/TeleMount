//! Argon2id master key derivation, BLAKE3 key hierarchy, keyed dedup hashing, and passphrase generation.

use std::fmt;
use std::io::Read;

use argon2::{Algorithm, Argon2, Params, Version};
use rand::TryRng;
use rand::rngs::SysRng;
use tm_core::{
    ARGON2_MEMORY_KIB, ARGON2_PARALLELISM, ARGON2_TIME_COST, Result, TM2B_HASH_SIZE,
    TM2B_KDF_DATA_CONTEXT, TM2B_KDF_DEDUP_CONTEXT, TM2B_KDF_META_CONTEXT, TM2B_KEY_SIZE,
    TM2B_OBJ_ID_SIZE, TM2B_SALT_SIZE, TmError,
};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

/// Unambiguous 32-character alphabet (digits `2..=9` + uppercase letters minus `I` and `O`).
/// Exact power-of-two size eliminates modulo bias when masking random bytes with `0x1F`.
const PASSPHRASE_ALPHABET: &[u8; 32] = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ";
/// 28 chars * 5 bits/char = 140 bits of OS entropy (>= 128-bit target).
const PASSPHRASE_GROUPS: usize = 7;
const PASSPHRASE_GROUP_LEN: usize = 4;
const HASH_READ_BUF_SIZE: usize = 64 * 1024;

/// Zero-knowledge key hierarchy derived from the user passphrase and per-vault 16-byte salt.
///
/// All key material is wiped from memory on drop and redacted from `Debug` output.
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct MasterKeys {
    master_key: [u8; TM2B_KEY_SIZE],
    data_root_key: [u8; TM2B_KEY_SIZE],
    meta_key: [u8; TM2B_KEY_SIZE],
    dedup_mac_key: [u8; TM2B_KEY_SIZE],
}

impl fmt::Debug for MasterKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MasterKeys")
            .field("master_key", &"[REDACTED]")
            .field("data_root_key", &"[REDACTED]")
            .field("meta_key", &"[REDACTED]")
            .field("dedup_mac_key", &"[REDACTED]")
            .finish()
    }
}

impl MasterKeys {
    /// Derives `MasterKeys` using Argon2id (`m = 64 MiB, t = 3, p = 4`) and BLAKE3 sub-key expansion.
    pub fn derive(passphrase: &str, vault_salt: &[u8; TM2B_SALT_SIZE]) -> Result<Self> {
        if passphrase.is_empty() {
            return Err(TmError::InvalidInput("passphrase must not be empty".into()));
        }
        let params = Params::new(
            ARGON2_MEMORY_KIB,
            ARGON2_TIME_COST,
            ARGON2_PARALLELISM,
            Some(TM2B_KEY_SIZE),
        )
        .map_err(|e| TmError::Crypto(format!("invalid Argon2id params: {e}")))?;

        let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
        let mut master_key = Zeroizing::new([0u8; TM2B_KEY_SIZE]);
        argon2
            .hash_password_into(passphrase.as_bytes(), vault_salt, master_key.as_mut())
            .map_err(|e| TmError::Crypto(format!("Argon2id derivation failed: {e}")))?;

        Ok(Self::from_master_key(*master_key))
    }

    /// Expands a previously unsealed 32-byte `MasterKey` (e.g. from Windows DPAPI) into the full hierarchy.
    pub fn from_master_key(master_key: [u8; TM2B_KEY_SIZE]) -> Self {
        let data_root_key = blake3::derive_key(TM2B_KDF_DATA_CONTEXT, &master_key);
        let meta_key = blake3::derive_key(TM2B_KDF_META_CONTEXT, &master_key);
        let dedup_mac_key = blake3::derive_key(TM2B_KDF_DEDUP_CONTEXT, &master_key);
        Self {
            master_key,
            data_root_key,
            meta_key,
            dedup_mac_key,
        }
    }

    /// Borrows the raw 32-byte master key (use only for DPAPI sealing).
    #[inline]
    pub const fn master_key(&self) -> &[u8; TM2B_KEY_SIZE] {
        &self.master_key
    }

    /// Borrows the data root key used to derive per-object AES-256-GCM keys.
    #[inline]
    pub const fn data_root_key(&self) -> &[u8; TM2B_KEY_SIZE] {
        &self.data_root_key
    }

    /// Borrows the metadata key used to seal `.tm2db` snapshots and `tm2-op-*` OpLogs.
    #[inline]
    pub const fn meta_key(&self) -> &[u8; TM2B_KEY_SIZE] {
        &self.meta_key
    }

    /// Borrows the dedup MAC key used for keyed BLAKE3 content hashing.
    #[inline]
    pub const fn dedup_mac_key(&self) -> &[u8; TM2B_KEY_SIZE] {
        &self.dedup_mac_key
    }

    /// Derives the unique 256-bit AES-GCM key for a specific `TM2B` object ID.
    #[inline]
    pub fn derive_object_key(
        &self,
        obj_id: &[u8; TM2B_OBJ_ID_SIZE],
    ) -> Zeroizing<[u8; TM2B_KEY_SIZE]> {
        Zeroizing::new(*blake3::keyed_hash(&self.data_root_key, obj_id).as_bytes())
    }

    /// Computes the keyed BLAKE3 content hash of an in-memory buffer for deduplication.
    #[inline]
    pub fn content_hash(&self, data: &[u8]) -> [u8; TM2B_HASH_SIZE] {
        *blake3::keyed_hash(&self.dedup_mac_key, data).as_bytes()
    }

    /// Returns a streaming keyed BLAKE3 hasher for computing `content_hash` incrementally.
    #[inline]
    pub fn content_hasher(&self) -> ContentHasher {
        ContentHasher {
            inner: blake3::Hasher::new_keyed(&self.dedup_mac_key),
        }
    }

    /// Streams `reader` to EOF and returns its keyed BLAKE3 content hash.
    pub fn content_hash_reader<R: Read>(&self, reader: &mut R) -> Result<[u8; TM2B_HASH_SIZE]> {
        let mut hasher = self.content_hasher();
        let mut buf = Zeroizing::new(vec![0u8; HASH_READ_BUF_SIZE]);
        loop {
            let n = reader.read(buf.as_mut_slice())?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(hasher.finalize())
    }
}

/// Incremental keyed BLAKE3 hasher using `DedupMacKey`.
#[derive(Clone)]
pub struct ContentHasher {
    inner: blake3::Hasher,
}

impl Drop for ContentHasher {
    fn drop(&mut self) {
        // Replace keyed state with an unkeyed hasher until Wave B enables `blake3/zeroize`.
        self.inner.reset();
        self.inner = blake3::Hasher::new();
    }
}

impl ZeroizeOnDrop for ContentHasher {}

impl ContentHasher {
    /// Feeds additional plaintext bytes into the keyed hash state.
    #[inline]
    pub fn update(&mut self, bytes: &[u8]) {
        self.inner.update(bytes);
    }

    /// Finalizes and returns the 32-byte keyed BLAKE3 digest.
    #[inline]
    pub fn finalize(&self) -> [u8; TM2B_HASH_SIZE] {
        *self.inner.finalize().as_bytes()
    }
}

/// Fills `buf` from the operating system CSPRNG.
pub(crate) fn fill_os_random(buf: &mut [u8]) -> Result<()> {
    SysRng
        .try_fill_bytes(buf)
        .map_err(|e| TmError::Crypto(format!("OS CSPRNG failure: {e}")))
}

/// Generates a random 16-byte Argon2id vault salt.
pub fn generate_salt() -> Result<[u8; TM2B_SALT_SIZE]> {
    let mut salt = [0u8; TM2B_SALT_SIZE];
    fill_os_random(&mut salt)?;
    Ok(salt)
}

/// Generates a random 16-byte per-object seed (`obj_id`) for a `TM2B` object.
pub fn generate_obj_id() -> Result<[u8; TM2B_OBJ_ID_SIZE]> {
    let mut obj_id = [0u8; TM2B_OBJ_ID_SIZE];
    fill_os_random(&mut obj_id)?;
    Ok(obj_id)
}

/// Generates a human-copyable vault passphrase carrying 140 bits of OS entropy.
///
/// Format: `XXXX-XXXX-XXXX-XXXX-XXXX-XXXX-XXXX` using an unambiguous 32-character alphabet.
pub fn generate_passphrase() -> Result<String> {
    const TOTAL_CHARS: usize = PASSPHRASE_GROUPS * PASSPHRASE_GROUP_LEN;
    let mut raw = Zeroizing::new([0u8; TOTAL_CHARS]);
    fill_os_random(raw.as_mut())?;

    let mut out = String::with_capacity(TOTAL_CHARS + PASSPHRASE_GROUPS - 1);
    for (idx, byte) in raw.iter().enumerate() {
        if idx > 0 && idx % PASSPHRASE_GROUP_LEN == 0 {
            out.push('-');
        }
        let ch = PASSPHRASE_ALPHABET[(*byte & 0x1F) as usize] as char;
        out.push(ch);
    }
    Ok(out)
}
