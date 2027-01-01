//! `TM2B` v2 fixed-stride 256 KiB AES-256-GCM binary framing with O(1) random-access seek.
//!
//! Layout:
//! - `[0..4]`   magic       = `"TM2B"`
//! - `[4]`      version     = `2`
//! - `[5]`      cipher_id   = `1` (AES-256-GCM)
//! - `[6]`      block_shift = `18` (256 KiB plaintext per block)
//! - `[7]`      flags       = `0` (raw fixed-stride)
//! - `[8..24]`  obj_id      = 16-byte random per-object seed
//! - `[24..32]` plain_size  = `u64` LE
//! - Blocks `0..N`: `ciphertext (<= 256 KiB) || gcm_tag (16B)`
//!
//! Nonce for block `i`: `obj_id[0..4] || u64_le(i)` (12 bytes).
//! AAD for block `i`: `header[0..32] || u64_le(i) || is_final_byte` (41 bytes).

use std::io::{Read, Seek, SeekFrom, Write};

use aes_gcm::{
    Aes256Gcm, Key, KeyInit, Nonce, Tag,
    aead::{AeadInOut, consts::U12},
};
use tm_core::{
    Result, TM2B_BLOCK_CIPHER_STRIDE, TM2B_BLOCK_SHIFT, TM2B_BLOCK_SIZE, TM2B_CIPHER_AES_256_GCM,
    TM2B_FLAGS_RAW_FIXED_STRIDE, TM2B_HEADER_SIZE, TM2B_MAGIC, TM2B_NONCE_SIZE, TM2B_OBJ_ID_SIZE,
    TM2B_TAG_SIZE, TM2B_VERSION, TmError, tm2b_block_count, tm2b_block_index, tm2b_block_nonce,
    tm2b_block_plain_len, tm2b_cipher_size,
};
use zeroize::Zeroizing;

use crate::keys::MasterKeys;

const BLOCK_AAD_SIZE: usize = TM2B_HEADER_SIZE + 8 + 1;

/// Parsed and validated 32-byte `TM2B` v2 object header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tm2bHeader {
    pub obj_id: [u8; TM2B_OBJ_ID_SIZE],
    pub plain_size: u64,
}

impl Tm2bHeader {
    /// Creates a new `TM2B` v2 header for an object of size `plain_size`.
    #[inline]
    pub const fn new(obj_id: [u8; TM2B_OBJ_ID_SIZE], plain_size: u64) -> Self {
        Self { obj_id, plain_size }
    }

    /// Serializes this header into its canonical 32-byte wire representation.
    pub fn encode(&self) -> [u8; TM2B_HEADER_SIZE] {
        let mut out = [0u8; TM2B_HEADER_SIZE];
        out[0..4].copy_from_slice(&TM2B_MAGIC);
        out[4] = TM2B_VERSION;
        out[5] = TM2B_CIPHER_AES_256_GCM;
        out[6] = TM2B_BLOCK_SHIFT;
        out[7] = TM2B_FLAGS_RAW_FIXED_STRIDE;
        out[8..24].copy_from_slice(&self.obj_id);
        out[24..32].copy_from_slice(&self.plain_size.to_le_bytes());
        out
    }

    /// Validates and decodes the leading 32 bytes of a `TM2B` v2 header.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < TM2B_HEADER_SIZE {
            return Err(TmError::InvalidFormat(format!(
                "TM2B header truncated: expected {TM2B_HEADER_SIZE} bytes, got {}",
                bytes.len()
            )));
        }
        if bytes[0..4] != TM2B_MAGIC {
            return Err(TmError::InvalidFormat("invalid TM2B magic".into()));
        }
        if bytes[4] != TM2B_VERSION {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2B version: {}",
                bytes[4]
            )));
        }
        if bytes[5] != TM2B_CIPHER_AES_256_GCM {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2B cipher id: {}",
                bytes[5]
            )));
        }
        if bytes[6] != TM2B_BLOCK_SHIFT {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2B block shift: {}",
                bytes[6]
            )));
        }
        if bytes[7] != TM2B_FLAGS_RAW_FIXED_STRIDE {
            return Err(TmError::InvalidFormat(format!(
                "unsupported TM2B flags: {}",
                bytes[7]
            )));
        }

        let mut obj_id = [0u8; TM2B_OBJ_ID_SIZE];
        obj_id.copy_from_slice(&bytes[8..24]);
        let mut size_bytes = [0u8; 8];
        size_bytes.copy_from_slice(&bytes[24..32]);
        let plain_size = u64::from_le_bytes(size_bytes);

        Ok(Self { obj_id, plain_size })
    }

    /// Total number of encrypted blocks (`0` for empty objects).
    #[inline]
    pub const fn block_count(&self) -> u64 {
        tm2b_block_count(self.plain_size)
    }

    /// Total encrypted byte length (32-byte header + ciphertext blocks + 16-byte tags).
    #[inline]
    pub const fn cipher_size(&self) -> u64 {
        tm2b_cipher_size(self.plain_size)
    }

    /// Builds the 41-byte AAD binding block `block_index` to this header and final-block marker.
    #[inline]
    pub fn block_aad(&self, block_index: u64, is_final: bool) -> [u8; BLOCK_AAD_SIZE] {
        let mut aad = [0u8; BLOCK_AAD_SIZE];
        aad[0..TM2B_HEADER_SIZE].copy_from_slice(&self.encode());
        aad[TM2B_HEADER_SIZE..TM2B_HEADER_SIZE + 8].copy_from_slice(&block_index.to_le_bytes());
        aad[TM2B_HEADER_SIZE + 8] = u8::from(is_final);
        aad
    }

    /// Returns the deterministic 12-byte GCM nonce for `block_index`.
    #[inline]
    pub fn block_nonce(&self, block_index: u64) -> [u8; TM2B_NONCE_SIZE] {
        tm2b_block_nonce(&self.obj_id, block_index)
    }

    /// Returns the exact ciphertext byte size (including 16-byte GCM tag) for `block_index`.
    #[inline]
    pub const fn block_cipher_len(&self, block_index: u64) -> usize {
        let plain_len = tm2b_block_plain_len(self.plain_size, block_index);
        if plain_len == 0 {
            0
        } else {
            plain_len + TM2B_TAG_SIZE
        }
    }
}

/// Exact ciphertext byte span required to decrypt a plaintext range `[plain_off, plain_off + len)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CipherRange {
    pub first_block: u64,
    pub last_block: u64,
    pub cipher_start: u64,
    pub cipher_end: u64,
    pub first_block_skip: usize,
}

impl CipherRange {
    /// Byte length of the ciphertext span `[cipher_start, cipher_end)`.
    #[inline]
    pub const fn cipher_len(&self) -> u64 {
        self.cipher_end.saturating_sub(self.cipher_start)
    }
}

/// Returns the header byte range `(start, end)` within a blob starting at `blob_offset`.
#[inline]
pub fn header_byte_range(blob_offset: u64) -> Result<(u64, u64)> {
    let end = blob_offset
        .checked_add(TM2B_HEADER_SIZE as u64)
        .ok_or_else(|| TmError::InvalidInput("blob header offset overflow".into()))?;
    Ok((blob_offset, end))
}

/// Computes the exact ciphertext byte bounds for plaintext `[plain_off, plain_off + len)`.
///
/// Returns `Ok(None)` when `len == 0` and `plain_off <= plain_size`.
pub fn compute_cipher_range(
    blob_offset: u64,
    plain_size: u64,
    plain_off: u64,
    len: u64,
) -> Result<Option<CipherRange>> {
    let plain_end = plain_off
        .checked_add(len)
        .ok_or_else(|| TmError::InvalidInput("plaintext range overflow".into()))?;
    if plain_end > plain_size {
        return Err(TmError::InvalidInput(format!(
            "range [{plain_off}, {plain_end}) exceeds plain_size {plain_size}"
        )));
    }
    if len == 0 {
        return Ok(None);
    }

    let first_block = tm2b_block_index(plain_off);
    let last_block = tm2b_block_index(plain_end - 1);
    let first_block_plain_start = first_block
        .checked_mul(TM2B_BLOCK_SIZE as u64)
        .ok_or_else(|| TmError::InvalidInput("block offset overflow".into()))?;
    let first_block_skip = (plain_off - first_block_plain_start) as usize;

    let cipher_start = checked_block_cipher_offset(blob_offset, first_block)?;
    let last_block_start = checked_block_cipher_offset(blob_offset, last_block)?;
    let last_block_len = tm2b_block_plain_len(plain_size, last_block) as u64 + TM2B_TAG_SIZE as u64;
    let cipher_end = last_block_start
        .checked_add(last_block_len)
        .ok_or_else(|| TmError::InvalidInput("ciphertext end offset overflow".into()))?;

    Ok(Some(CipherRange {
        first_block,
        last_block,
        cipher_start,
        cipher_end,
        first_block_skip,
    }))
}

fn checked_block_cipher_offset(blob_offset: u64, block_index: u64) -> Result<u64> {
    let blocks_bytes = block_index
        .checked_mul(TM2B_BLOCK_CIPHER_STRIDE as u64)
        .ok_or_else(|| TmError::InvalidInput("block cipher offset overflow".into()))?;
    let rel = (TM2B_HEADER_SIZE as u64)
        .checked_add(blocks_bytes)
        .ok_or_else(|| TmError::InvalidInput("block cipher offset overflow".into()))?;
    blob_offset
        .checked_add(rel)
        .ok_or_else(|| TmError::InvalidInput("blob offset overflow".into()))
}

fn make_cipher(keys: &MasterKeys, obj_id: &[u8; TM2B_OBJ_ID_SIZE]) -> Aes256Gcm {
    let obj_key = keys.derive_object_key(obj_id);
    let aes_key: &Key<Aes256Gcm> = (&*obj_key).into();
    Aes256Gcm::new(aes_key)
}

fn encrypt_block_to_writer<W: Write>(
    cipher: &Aes256Gcm,
    header: &Tm2bHeader,
    block_index: u64,
    is_final: bool,
    buf: &mut [u8],
    writer: &mut W,
) -> Result<()> {
    let nonce_bytes = header.block_nonce(block_index);
    let nonce = Nonce::<U12>::from(nonce_bytes);
    let aad = header.block_aad(block_index, is_final);
    let tag = cipher
        .encrypt_inout_detached(&nonce, &aad, buf.into())
        .map_err(|_| TmError::Crypto("AES-256-GCM block encryption failed".into()))?;
    writer.write_all(buf)?;
    writer.write_all(tag.as_slice())?;
    Ok(())
}

/// Streaming `Write` adapter that emits a 32-byte `TM2B` header followed by fixed-stride 256 KiB blocks.
pub struct EncryptWriter<W: Write> {
    inner: Option<W>,
    cipher: Aes256Gcm,
    header: Tm2bHeader,
    block_count: u64,
    next_block: u64,
    bytes_written: u64,
    buf: Zeroizing<Vec<u8>>,
}

impl<W: Write> EncryptWriter<W> {
    /// Initializes an `EncryptWriter` and immediately writes the authenticated 32-byte header.
    pub fn new(
        mut writer: W,
        keys: &MasterKeys,
        obj_id: [u8; TM2B_OBJ_ID_SIZE],
        plain_size: u64,
    ) -> Result<Self> {
        let header = Tm2bHeader::new(obj_id, plain_size);
        writer.write_all(&header.encode())?;
        let cipher = make_cipher(keys, &obj_id);
        Ok(Self {
            inner: Some(writer),
            cipher,
            header,
            block_count: header.block_count(),
            next_block: 0,
            bytes_written: 0,
            buf: Zeroizing::new(Vec::with_capacity(TM2B_BLOCK_SIZE)),
        })
    }

    /// Returns the `TM2B` header being written.
    #[inline]
    pub const fn header(&self) -> &Tm2bHeader {
        &self.header
    }

    /// Total plaintext bytes accepted so far.
    #[inline]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Finalizes the stream, encrypting the trailing partial block (if any), and returns the writer.
    pub fn finish(mut self) -> Result<(W, Tm2bHeader)> {
        if self.bytes_written != self.header.plain_size {
            return Err(TmError::InvalidInput(format!(
                "TM2B length mismatch: declared {} bytes, wrote {} bytes",
                self.header.plain_size, self.bytes_written
            )));
        }
        let mut inner = self
            .inner
            .take()
            .ok_or_else(|| TmError::Internal("EncryptWriter already finished".into()))?;
        if !self.buf.is_empty() {
            let block_idx = self.next_block;
            let is_final = block_idx + 1 == self.block_count;
            encrypt_block_to_writer(
                &self.cipher,
                &self.header,
                block_idx,
                is_final,
                self.buf.as_mut_slice(),
                &mut inner,
            )?;
            self.buf.clear();
            self.next_block += 1;
        }
        inner.flush()?;
        Ok((inner, self.header))
    }

    fn flush_full_block(&mut self) -> Result<()> {
        debug_assert_eq!(self.buf.len(), TM2B_BLOCK_SIZE);
        let inner = self
            .inner
            .as_mut()
            .ok_or_else(|| TmError::Internal("EncryptWriter already finished".into()))?;
        let block_idx = self.next_block;
        let is_final = block_idx + 1 == self.block_count;
        encrypt_block_to_writer(
            &self.cipher,
            &self.header,
            block_idx,
            is_final,
            self.buf.as_mut_slice(),
            inner,
        )?;
        self.buf.clear();
        self.next_block += 1;
        Ok(())
    }
}

impl<W: Write> Write for EncryptWriter<W> {
    fn write(&mut self, mut data: &[u8]) -> std::io::Result<usize> {
        let total = data.len();
        let next_written = self
            .bytes_written
            .checked_add(total as u64)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "plaintext size overflow")
            })?;
        if next_written > self.header.plain_size {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "write exceeds declared TM2B plain_size",
            ));
        }

        while !data.is_empty() {
            let space = TM2B_BLOCK_SIZE - self.buf.len();
            let take = space.min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() == TM2B_BLOCK_SIZE {
                self.flush_full_block()
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
            }
        }
        self.bytes_written = next_written;
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if let Some(inner) = self.inner.as_mut() {
            inner.flush()
        } else {
            Ok(())
        }
    }
}

/// Streams exactly `plain_size` bytes from `reader`, encrypting them into `writer` as `TM2B` v2.
pub fn encrypt_stream<R: Read, W: Write>(
    keys: &MasterKeys,
    obj_id: [u8; TM2B_OBJ_ID_SIZE],
    plain_size: u64,
    reader: &mut R,
    writer: &mut W,
) -> Result<Tm2bHeader> {
    let mut enc = EncryptWriter::new(writer, keys, obj_id, plain_size)?;
    let mut buf = Zeroizing::new(vec![0u8; TM2B_BLOCK_SIZE]);
    let mut total = 0u64;
    loop {
        let n = reader.read(buf.as_mut_slice())?;
        if n == 0 {
            break;
        }
        total = total
            .checked_add(n as u64)
            .ok_or_else(|| TmError::InvalidInput("plaintext stream overflow".into()))?;
        if total > plain_size {
            return Err(TmError::InvalidInput(format!(
                "source stream exceeds declared plain_size {plain_size}"
            )));
        }
        enc.write_all(&buf[..n])?;
    }
    let (_, header) = enc.finish()?;
    Ok(header)
}

/// Encrypts an in-memory plaintext slice into a `TM2B` v2 byte vector.
pub fn encrypt_bytes(
    keys: &MasterKeys,
    obj_id: [u8; TM2B_OBJ_ID_SIZE],
    plain: &[u8],
) -> Result<Vec<u8>> {
    let cap = usize::try_from(tm2b_cipher_size(plain.len() as u64))
        .map_err(|_| TmError::InvalidInput("ciphertext size exceeds usize".into()))?;
    let mut out = Vec::with_capacity(cap);
    let mut enc = EncryptWriter::new(&mut out, keys, obj_id, plain.len() as u64)?;
    enc.write_all(plain)?;
    enc.finish()?;
    Ok(out)
}

fn decrypt_block_with_cipher(
    cipher: &Aes256Gcm,
    header: &Tm2bHeader,
    block_index: u64,
    cipher_block_with_tag: &[u8],
    out: &mut [u8],
) -> Result<()> {
    let block_count = header.block_count();
    if block_index >= block_count {
        return Err(TmError::InvalidFormat(format!(
            "block index {block_index} out of range (block_count = {block_count})"
        )));
    }
    let expected_plain = tm2b_block_plain_len(header.plain_size, block_index);
    let expected_cipher = expected_plain + TM2B_TAG_SIZE;
    if cipher_block_with_tag.len() != expected_cipher {
        return Err(TmError::InvalidFormat(format!(
            "block {block_index} length mismatch: expected {expected_cipher} bytes, got {}",
            cipher_block_with_tag.len()
        )));
    }
    if out.len() != expected_plain {
        return Err(TmError::Internal("output buffer length mismatch".into()));
    }

    let (ct, tag_slice) = cipher_block_with_tag.split_at(expected_plain);
    out.copy_from_slice(ct);
    let tag = Tag::try_from(tag_slice)
        .map_err(|_| TmError::InvalidFormat("invalid AES-GCM tag length".into()))?;
    let nonce = Nonce::<U12>::from(header.block_nonce(block_index));
    let is_final = block_index + 1 == block_count;
    let aad = header.block_aad(block_index, is_final);

    cipher
        .decrypt_inout_detached(&nonce, &aad, out.into(), &tag)
        .map_err(|_| TmError::Crypto(format!("authentication failed on TM2B block {block_index}")))
}

/// Decrypts a single `TM2B` block (ciphertext + trailing 16-byte GCM tag) and authenticates its AAD.
pub fn decrypt_block(
    keys: &MasterKeys,
    header: &Tm2bHeader,
    block_index: u64,
    cipher_block_with_tag: &[u8],
) -> Result<Vec<u8>> {
    let expected_plain = tm2b_block_plain_len(header.plain_size, block_index);
    let cipher = make_cipher(keys, &header.obj_id);
    let mut out = Zeroizing::new(vec![0u8; expected_plain]);
    decrypt_block_with_cipher(&cipher, header, block_index, cipher_block_with_tag, &mut out)?;
    Ok(std::mem::take(&mut *out))
}

/// Decrypts plaintext bytes `[plain_off, plain_off + len)` from the exact ciphertext slice described
/// by `cipher_range` (e.g. returned from a Telegram `upload.getFile` range fetch or pack read).
pub fn decrypt_range_from_cipher(
    keys: &MasterKeys,
    header: &Tm2bHeader,
    cipher_range: &CipherRange,
    cipher_bytes: &[u8],
    plain_off: u64,
    len: u64,
) -> Result<Vec<u8>> {
    let expected_len = usize::try_from(cipher_range.cipher_len())
        .map_err(|_| TmError::InvalidInput("cipher range exceeds usize".into()))?;
    if cipher_bytes.len() != expected_len {
        return Err(TmError::InvalidFormat(format!(
            "cipher range length mismatch: expected {expected_len} bytes, got {}",
            cipher_bytes.len()
        )));
    }
    let out_len = usize::try_from(len)
        .map_err(|_| TmError::InvalidInput("plaintext range length exceeds usize".into()))?;
    if len == 0 {
        return Ok(Vec::new());
    }
    // Sanity check range bounds against header.
    let recomputed = compute_cipher_range(0, header.plain_size, plain_off, len)?
        .ok_or_else(|| TmError::Internal("expected non-empty range".into()))?;
    if recomputed.first_block != cipher_range.first_block
        || recomputed.last_block != cipher_range.last_block
        || recomputed.first_block_skip != cipher_range.first_block_skip
        || recomputed.cipher_len() != cipher_range.cipher_len()
    {
        return Err(TmError::InvalidInput(
            "cipher_range does not match requested plaintext bounds".into(),
        ));
    }

    let cipher = make_cipher(keys, &header.obj_id);
    let mut result = Vec::with_capacity(out_len);
    let mut block_buf = Zeroizing::new(vec![0u8; TM2B_BLOCK_SIZE]);
    let mut cursor = 0usize;
    let mut remaining = out_len;

    for block_idx in cipher_range.first_block..=cipher_range.last_block {
        let plain_len = tm2b_block_plain_len(header.plain_size, block_idx);
        let c_len = plain_len + TM2B_TAG_SIZE;
        let slice = &cipher_bytes[cursor..cursor + c_len];
        cursor += c_len;

        let plain_slice = &mut block_buf[..plain_len];
        decrypt_block_with_cipher(&cipher, header, block_idx, slice, plain_slice)?;

        let start = if block_idx == cipher_range.first_block {
            cipher_range.first_block_skip
        } else {
            0
        };
        let take = (plain_len - start).min(remaining);
        result.extend_from_slice(&plain_slice[start..start + take]);
        remaining -= take;
    }

    Ok(result)
}

/// Performs an O(1) seek into `reader` at `blob_offset` and decrypts `[plain_off, plain_off + len)`.
pub fn decrypt_range<R: Read + Seek>(
    keys: &MasterKeys,
    reader: &mut R,
    blob_offset: u64,
    plain_off: u64,
    len: u64,
) -> Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(blob_offset))?;
    let mut hdr_buf = [0u8; TM2B_HEADER_SIZE];
    read_exact_or_format_err(reader, &mut hdr_buf, "TM2B header")?;
    let header = Tm2bHeader::decode(&hdr_buf)?;

    let Some(range) = compute_cipher_range(blob_offset, header.plain_size, plain_off, len)? else {
        return Ok(Vec::new());
    };
    let cipher_len = usize::try_from(range.cipher_len())
        .map_err(|_| TmError::InvalidInput("cipher range exceeds usize".into()))?;
    reader.seek(SeekFrom::Start(range.cipher_start))?;
    let mut cipher_bytes = vec![0u8; cipher_len];
    read_exact_or_format_err(reader, &mut cipher_bytes, "TM2B cipher range")?;

    decrypt_range_from_cipher(keys, &header, &range, &cipher_bytes, plain_off, len)
}

/// Streams a single `TM2B` v2 object from `reader` (stopping at `header.cipher_size()` bytes)
/// into `writer`, verifying every block's authentication tag.
pub fn decrypt_stream<R: Read, W: Write>(
    keys: &MasterKeys,
    reader: &mut R,
    writer: &mut W,
) -> Result<Tm2bHeader> {
    let mut hdr_buf = [0u8; TM2B_HEADER_SIZE];
    read_exact_or_format_err(reader, &mut hdr_buf, "TM2B header")?;
    let header = Tm2bHeader::decode(&hdr_buf)?;
    let block_count = header.block_count();
    if block_count == 0 {
        return Ok(header);
    }

    let cipher = make_cipher(keys, &header.obj_id);
    let mut in_buf = vec![0u8; TM2B_BLOCK_CIPHER_STRIDE];
    let mut out_buf = Zeroizing::new(vec![0u8; TM2B_BLOCK_SIZE]);

    for block_idx in 0..block_count {
        let plain_len = tm2b_block_plain_len(header.plain_size, block_idx);
        let c_len = plain_len + TM2B_TAG_SIZE;
        read_exact_or_format_err(reader, &mut in_buf[..c_len], "TM2B block")?;
        decrypt_block_with_cipher(
            &cipher,
            &header,
            block_idx,
            &in_buf[..c_len],
            &mut out_buf[..plain_len],
        )?;
        writer.write_all(&out_buf[..plain_len])?;
    }
    writer.flush()?;
    Ok(header)
}

/// Decrypts an entire in-memory `TM2B` v2 object, rejecting truncation and trailing bytes.
pub fn decrypt_bytes(keys: &MasterKeys, cipher_data: &[u8]) -> Result<Vec<u8>> {
    let header = Tm2bHeader::decode(cipher_data)?;
    let expected_size = usize::try_from(header.cipher_size())
        .map_err(|_| TmError::InvalidInput("TM2B size exceeds usize".into()))?;
    if cipher_data.len() != expected_size {
        return Err(TmError::InvalidFormat(format!(
            "TM2B length mismatch: expected {expected_size} bytes, got {}",
            cipher_data.len()
        )));
    }
    let out_cap = usize::try_from(header.plain_size)
        .map_err(|_| TmError::InvalidInput("plaintext size exceeds usize".into()))?;
    let mut out = Vec::with_capacity(out_cap);
    let mut cursor = std::io::Cursor::new(cipher_data);
    decrypt_stream(keys, &mut cursor, &mut out)?;
    Ok(out)
}

fn read_exact_or_format_err<R: Read>(reader: &mut R, buf: &mut [u8], label: &str) -> Result<()> {
    reader.read_exact(buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            TmError::InvalidFormat(format!("{label} truncated"))
        } else {
            TmError::Io(e)
        }
    })
}
