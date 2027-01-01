//! Authenticated Zstd + AES-256-GCM metadata envelope (`TM2M`) for `.tm2db` snapshots and OpLogs.
//!
//! Layout:
//! - `[0..4]`   magic      = `"TM2M"`
//! - `[4]`      version    = `2`
//! - `[5]`      kind       = `1` (`Snapshot`) | `2` (`OpLog`)
//! - `[6]`      compress   = `1` (`Zstd`)
//! - `[7]`      flags      = `0`
//! - `[8..24]`  vault_salt = 16-byte Argon2id salt (plaintext so new devices can derive keys)
//! - `[24..36]` nonce      = 12-byte random CSPRNG nonce
//! - `[36..44]` raw_len    = `u64` LE uncompressed payload size (zip-bomb protection)
//! - `[44..]`   ciphertext = AES-256-GCM(`MetaKey`, nonce, `aad = header[0..44]`, zstd(payload)) || tag(16)

use std::io::Read;

use aes_gcm::{
    Aes256Gcm, Key, KeyInit, Nonce, Tag,
    aead::{AeadInOut, consts::U12},
};
use tm_core::{Result, TM2B_NONCE_SIZE, TM2B_SALT_SIZE, TM2B_TAG_SIZE, TM2B_VERSION, TmError};
use zeroize::Zeroizing;

use crate::keys::{MasterKeys, fill_os_random};

pub const TM2M_MAGIC: [u8; 4] = *b"TM2M";
pub const TM2M_COMPRESS_ZSTD: u8 = 1;
pub const TM2M_FLAGS_NONE: u8 = 0;
pub const TM2M_HEADER_SIZE: usize = 44;
/// Upper safety limit on decompressed metadata payload size (512 MiB).
pub const TM2M_MAX_RAW_LEN: u64 = 512 * 1024 * 1024;
const ZSTD_LEVEL: i32 = 3;

/// Type of metadata payload sealed inside a `TM2M` envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MetadataKind {
    /// `.tm2db` catalog checkpoint snapshot.
    Snapshot = 1,
    /// `tm2-op-*` multi-device OpLog batch.
    OpLog = 2,
}

impl MetadataKind {
    fn from_byte(b: u8) -> Result<Self> {
        match b {
            1 => Ok(Self::Snapshot),
            2 => Ok(Self::OpLog),
            other => Err(TmError::InvalidFormat(format!(
                "unknown TM2M metadata kind: {other}"
            ))),
        }
    }
}

/// Parsed 44-byte `TM2M` metadata envelope header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataHeader {
    pub kind: MetadataKind,
    pub vault_salt: [u8; TM2B_SALT_SIZE],
    pub nonce: [u8; TM2B_NONCE_SIZE],
    pub raw_len: u64,
}

impl MetadataHeader {
    pub fn encode(&self) -> [u8; TM2M_HEADER_SIZE] {
        let mut out = [0u8; TM2M_HEADER_SIZE];
        out[0..4].copy_from_slice(&TM2M_MAGIC);
        out[4] = TM2B_VERSION;
        out[5] = self.kind as u8;
        out[6] = TM2M_COMPRESS_ZSTD;
        out[7] = TM2M_FLAGS_NONE;
        out[8..24].copy_from_slice(&self.vault_salt);
        out[24..36].copy_from_slice(&self.nonce);
        out[36..44].copy_from_slice(&self.raw_len.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < TM2M_HEADER_SIZE {
            return Err(TmError::InvalidFormat(format!(
                "TM2M header truncated: expected {TM2M_HEADER_SIZE} bytes, got {}",
                bytes.len()
            )));
        }
        if bytes[0..4] != TM2M_MAGIC {
            return Err(TmError::InvalidFormat("invalid TM2M magic".into()));
        }
        if bytes[4] != TM2B_VERSION {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2M version: {}",
                bytes[4]
            )));
        }
        let kind = MetadataKind::from_byte(bytes[5])?;
        if bytes[6] != TM2M_COMPRESS_ZSTD {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2M compression: {}",
                bytes[6]
            )));
        }
        if bytes[7] != TM2M_FLAGS_NONE {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2M flags: {}",
                bytes[7]
            )));
        }

        let mut vault_salt = [0u8; TM2B_SALT_SIZE];
        vault_salt.copy_from_slice(&bytes[8..24]);
        let mut nonce = [0u8; TM2B_NONCE_SIZE];
        nonce.copy_from_slice(&bytes[24..36]);
        let mut len_bytes = [0u8; 8];
        len_bytes.copy_from_slice(&bytes[36..44]);
        let raw_len = u64::from_le_bytes(len_bytes);
        if raw_len > TM2M_MAX_RAW_LEN {
            return Err(TmError::InvalidFormat(format!(
                "TM2M raw_len {raw_len} exceeds safety limit {TM2M_MAX_RAW_LEN}"
            )));
        }

        Ok(Self {
            kind,
            vault_salt,
            nonce,
            raw_len,
        })
    }
}

/// Extracts the Argon2id `vault_salt` from a `TM2M` envelope header without decrypting.
pub fn peek_metadata_salt(envelope: &[u8]) -> Result<[u8; TM2B_SALT_SIZE]> {
    Ok(MetadataHeader::decode(envelope)?.vault_salt)
}

/// Compresses `plaintext` with Zstd and seals it with `master_keys.meta_key()` under AES-256-GCM.
pub fn seal_metadata(
    kind: MetadataKind,
    master_keys: &MasterKeys,
    vault_salt: &[u8; TM2B_SALT_SIZE],
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let raw_len = plaintext.len() as u64;
    if raw_len > TM2M_MAX_RAW_LEN {
        return Err(TmError::InvalidInput(format!(
            "metadata payload {raw_len} bytes exceeds maximum {TM2M_MAX_RAW_LEN}"
        )));
    }
    let mut compressed = Zeroizing::new(
        zstd::encode_all(plaintext, ZSTD_LEVEL)
            .map_err(|e| TmError::Serialization(format!("zstd compress failed: {e}")))?,
    );

    let mut nonce_bytes = [0u8; TM2B_NONCE_SIZE];
    fill_os_random(&mut nonce_bytes)?;

    let header = MetadataHeader {
        kind,
        vault_salt: *vault_salt,
        nonce: nonce_bytes,
        raw_len,
    };
    let header_bytes = header.encode();

    let raw_key = Zeroizing::new(*master_keys.meta_key());
    let aes_key: &Key<Aes256Gcm> = (&*raw_key).into();
    let cipher = Aes256Gcm::new(aes_key);
    let nonce = Nonce::<U12>::from(nonce_bytes);
    let tag = cipher
        .encrypt_inout_detached(&nonce, &header_bytes, compressed.as_mut_slice().into())
        .map_err(|_| TmError::Crypto("metadata AES-256-GCM encryption failed".into()))?;

    let mut out = Vec::with_capacity(TM2M_HEADER_SIZE + compressed.len() + TM2B_TAG_SIZE);
    out.extend_from_slice(&header_bytes);
    out.extend_from_slice(&compressed);
    out.extend_from_slice(tag.as_slice());
    Ok(out)
}

/// Authenticates, decrypts, and Zstd-decompresses a `TM2M` metadata envelope using `master_keys`.
pub fn open_metadata(
    expected_kind: Option<MetadataKind>,
    master_keys: &MasterKeys,
    envelope: &[u8],
) -> Result<(MetadataKind, [u8; TM2B_SALT_SIZE], Vec<u8>)> {
    let header = MetadataHeader::decode(envelope)?;
    if let Some(exp) = expected_kind
        && header.kind != exp
    {
        return Err(TmError::InvalidFormat(format!(
            "unexpected TM2M kind: expected {:?}, got {:?}",
            exp, header.kind
        )));
    }
    let body = &envelope[TM2M_HEADER_SIZE..];
    if body.len() < TM2B_TAG_SIZE {
        return Err(TmError::InvalidFormat("TM2M ciphertext truncated".into()));
    }
    let ct_len = body.len() - TM2B_TAG_SIZE;
    let mut buf = Zeroizing::new(body[..ct_len].to_vec());
    let tag = Tag::try_from(&body[ct_len..])
        .map_err(|_| TmError::InvalidFormat("invalid TM2M GCM tag length".into()))?;

    let raw_key = Zeroizing::new(*master_keys.meta_key());
    let aes_key: &Key<Aes256Gcm> = (&*raw_key).into();
    let cipher = Aes256Gcm::new(aes_key);
    let nonce = Nonce::<U12>::from(header.nonce);
    cipher
        .decrypt_inout_detached(&nonce, &envelope[..TM2M_HEADER_SIZE], buf.as_mut_slice().into(), &tag)
        .map_err(|_| TmError::Crypto("metadata authentication failed (wrong key or corrupted)".into()))?;

    let decoder = zstd::Decoder::new(std::io::Cursor::new(buf.as_slice()))
        .map_err(|e| TmError::Serialization(format!("zstd init failed: {e}")))?;
    let mut bounded = decoder.take(header.raw_len.saturating_add(1));
    let mut plaintext = Vec::with_capacity(header.raw_len as usize);
    bounded
        .read_to_end(&mut plaintext)
        .map_err(|e| TmError::Serialization(format!("zstd decompress failed: {e}")))?;
    if plaintext.len() as u64 != header.raw_len {
        return Err(TmError::InvalidFormat(format!(
            "TM2M decompressed length mismatch: expected {}, got {}",
            header.raw_len,
            plaintext.len()
        )));
    }

    Ok((header.kind, header.vault_salt, plaintext))
}

/// Derives `MasterKeys` from `passphrase` and the envelope's embedded `vault_salt`, then opens it.
pub fn open_metadata_with_passphrase(
    expected_kind: Option<MetadataKind>,
    passphrase: &str,
    envelope: &[u8],
) -> Result<(MetadataKind, MasterKeys, [u8; TM2B_SALT_SIZE], Vec<u8>)> {
    let header = MetadataHeader::decode(envelope)?;
    if let Some(exp) = expected_kind
        && header.kind != exp
    {
        return Err(TmError::InvalidFormat(format!(
            "unexpected TM2M kind: expected {:?}, got {:?}",
            exp, header.kind
        )));
    }
    if envelope.len() < TM2M_HEADER_SIZE + TM2B_TAG_SIZE {
        return Err(TmError::InvalidFormat("TM2M ciphertext truncated".into()));
    }
    let keys = MasterKeys::derive(passphrase, &header.vault_salt)?;
    let (kind, verified_salt, plaintext) = open_metadata(expected_kind, &keys, envelope)?;
    Ok((kind, keys, verified_salt, plaintext))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_metadata_with_passphrase_rejects_bad_kind_and_truncation_fast() {
        let header = MetadataHeader {
            kind: MetadataKind::OpLog,
            vault_salt: [0x11; TM2B_SALT_SIZE],
            nonce: [0x22; TM2B_NONCE_SIZE],
            raw_len: 10,
        };
        let mut short_env = header.encode().to_vec();
        // Mismatched kind must fail immediately even with empty passphrase!
        let err = open_metadata_with_passphrase(Some(MetadataKind::Snapshot), "", &short_env)
            .unwrap_err();
        assert_eq!(err.error_code(), "invalid_format");

        // Truncated ciphertext (< header + tag) must fail immediately even with empty passphrase!
        short_env.extend_from_slice(&[0u8; TM2B_TAG_SIZE - 1]);
        let err = open_metadata_with_passphrase(Some(MetadataKind::OpLog), "", &short_env)
            .unwrap_err();
        assert_eq!(err.error_code(), "invalid_format");
    }
}
