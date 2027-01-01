//! Zero-knowledge E2E cryptography layer for TeleMount v2.
//!
//! Provides:
//! - Argon2id (`m = 64 MiB, t = 3, p = 4`) [`MasterKeys`] derivation (`ZeroizeOnDrop`)
//! - BLAKE3 key hierarchy (`DataRootKey`, `MetaKey`, `DedupMacKey`, per-object `ObjKey`)
//! - Keyed BLAKE3 streaming/in-memory deduplication hashing
//! - `TM2B` v2 fixed-stride 256 KiB AES-256-GCM streaming encryption and O(1) range decryption
//! - `TM2M` authenticated Zstd + `MetaKey` AES-256-GCM envelopes for `.tm2db` snapshots and OpLogs
//! - Windows DPAPI (`CryptProtectData` / `CryptUnprotectData`, `CurrentUser`) secret wrapping

pub mod dpapi;
pub mod keys;
pub mod metadata;
pub mod tm2b;

pub use dpapi::{dpapi_protect, dpapi_unprotect};
pub use keys::{ContentHasher, MasterKeys, generate_obj_id, generate_passphrase, generate_salt};
pub use metadata::{
    MetadataHeader, MetadataKind, TM2M_COMPRESS_ZSTD, TM2M_HEADER_SIZE, TM2M_MAGIC,
    TM2M_MAX_RAW_LEN, open_metadata, open_metadata_with_passphrase, peek_metadata_salt,
    seal_metadata,
};
pub use tm2b::{
    CipherRange, EncryptWriter, Tm2bHeader, compute_cipher_range, decrypt_block, decrypt_bytes,
    decrypt_range, decrypt_range_from_cipher, decrypt_stream, encrypt_bytes, encrypt_stream,
    header_byte_range,
};
pub use tm_core::{Result, TmError};

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use tm_core::{
        TM2B_BLOCK_CIPHER_STRIDE, TM2B_BLOCK_SIZE, TM2B_HEADER_SIZE, TM2B_TAG_SIZE,
        tm2b_cipher_size,
    };

    use super::*;

    fn test_keys() -> MasterKeys {
        // Use deterministic direct master key for fast crypto framing unit tests.
        MasterKeys::from_master_key([0x5A; 32])
    }

    fn pattern_bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| ((i * 31 + 17) & 0xFF) as u8).collect()
    }

    #[test]
    fn argon2id_and_blake3_hierarchy_are_deterministic() {
        let salt = [0x11u8; 16];
        let other_salt = [0x22u8; 16];
        let k1 = MasterKeys::derive("correct horse battery staple", &salt).unwrap();
        let k2 = MasterKeys::derive("correct horse battery staple", &salt).unwrap();
        let k3 = MasterKeys::derive("correct horse battery staple", &other_salt).unwrap();
        let k4 = MasterKeys::derive("wrong passphrase", &salt).unwrap();

        assert_eq!(k1.master_key(), k2.master_key());
        assert_eq!(k1.data_root_key(), k2.data_root_key());
        assert_eq!(k1.meta_key(), k2.meta_key());
        assert_eq!(k1.dedup_mac_key(), k2.dedup_mac_key());
        assert_ne!(k1.master_key(), k3.master_key());
        assert_ne!(k1.master_key(), k4.master_key());

        // Sub-keys must be mutually domain-separated.
        assert_ne!(k1.data_root_key(), k1.meta_key());
        assert_ne!(k1.data_root_key(), k1.dedup_mac_key());
        assert_ne!(k1.meta_key(), k1.dedup_mac_key());

        // Debug representation must redact key material.
        let dbg = format!("{k1:?}");
        assert!(dbg.contains("[REDACTED]"));

        // Empty passphrase rejected.
        assert!(MasterKeys::derive("", &salt).is_err());
    }

    #[test]
    fn keyed_blake3_dedup_and_streaming_match() {
        let k1 = MasterKeys::from_master_key([0x01; 32]);
        let k2 = MasterKeys::from_master_key([0x02; 32]);
        let data = pattern_bytes(TM2B_BLOCK_SIZE + 12345);

        let h1 = k1.content_hash(&data);
        let h2 = k1.content_hash_reader(&mut Cursor::new(&data)).unwrap();
        assert_eq!(h1, h2);

        let mut hasher = k1.content_hasher();
        hasher.update(&data[..1000]);
        hasher.update(&data[1000..]);
        assert_eq!(h1, hasher.finalize());

        // Different vault keys must produce different dedup hashes (no cross-vault hash leak).
        assert_ne!(h1, k2.content_hash(&data));
    }

    #[test]
    fn passphrase_generator_is_random_and_well_formed() {
        let p1 = generate_passphrase().unwrap();
        let p2 = generate_passphrase().unwrap();
        assert_ne!(p1, p2);
        let groups: Vec<&str> = p1.split('-').collect();
        assert_eq!(groups.len(), 7);
        assert!(groups.iter().all(|g| g.len() == 4));
        assert!(
            p1.chars()
                .filter(|c| *c != '-')
                .all(|c| !matches!(c, '0' | '1' | 'I' | 'O'))
        );
    }

    #[test]
    fn tm2b_roundtrip_empty_tiny_exact_multi_non_aligned() {
        let keys = test_keys();
        let sizes = [
            0usize,
            1,
            17,
            TM2B_BLOCK_SIZE - 1,
            TM2B_BLOCK_SIZE,
            TM2B_BLOCK_SIZE + 1,
            TM2B_BLOCK_SIZE * 2,
            TM2B_BLOCK_SIZE * 3 + 777,
        ];

        for size in sizes {
            let plain = pattern_bytes(size);
            let obj_id = generate_obj_id().unwrap();

            let enc_vec = encrypt_bytes(&keys, obj_id, &plain).unwrap();
            assert_eq!(enc_vec.len() as u64, tm2b_cipher_size(size as u64));

            let mut streamed_enc = Vec::new();
            let hdr = encrypt_stream(
                &keys,
                obj_id,
                size as u64,
                &mut Cursor::new(&plain),
                &mut streamed_enc,
            )
            .unwrap();
            // Deterministic nonce + key => identical ciphertext.
            assert_eq!(enc_vec, streamed_enc);
            assert_eq!(hdr.plain_size, size as u64);

            let dec_vec = decrypt_bytes(&keys, &enc_vec).unwrap();
            assert_eq!(dec_vec, plain, "decrypt_bytes failed for size={size}");

            let mut dec_stream = Vec::new();
            let dec_hdr =
                decrypt_stream(&keys, &mut Cursor::new(&enc_vec), &mut dec_stream).unwrap();
            assert_eq!(dec_hdr, hdr);
            assert_eq!(dec_stream, plain, "decrypt_stream failed for size={size}");
        }
    }

    #[test]
    fn tm2b_random_access_range_seek_in_pack_offset() {
        let keys = test_keys();
        let plain = pattern_bytes(TM2B_BLOCK_SIZE * 4 + 9876);
        let obj_id = [0xAB; 16];
        let enc = encrypt_bytes(&keys, obj_id, &plain).unwrap();

        // Simulate an entry stored inside a pack blob at offset 4096.
        let blob_offset = 4096u64;
        let mut pack = vec![0xEEu8; blob_offset as usize];
        pack.extend_from_slice(&enc);
        pack.extend_from_slice(&[0xDD; 512]); // trailing sibling entry

        let mut cursor = Cursor::new(&pack);
        let header = Tm2bHeader::decode(&enc[..TM2B_HEADER_SIZE]).unwrap();

        let ranges = [
            (0usize, 0usize),
            (0, 1),
            (0, 100),
            (TM2B_BLOCK_SIZE - 50, 120), // crosses block 0->1
            (TM2B_BLOCK_SIZE, TM2B_BLOCK_SIZE), // exact block 1
            (TM2B_BLOCK_SIZE + 123, TM2B_BLOCK_SIZE * 2 + 456), // crosses 3 blocks
            (plain.len() - 10, 10), // tail
            (plain.len(), 0), // EOF zero-length
        ];

        for (off, len) in ranges {
            let got = decrypt_range(&keys, &mut cursor, blob_offset, off as u64, len as u64)
                .unwrap();
            assert_eq!(got, &plain[off..off + len], "range ({off}, {len}) mismatch");

            if len > 0 {
                let cr = compute_cipher_range(blob_offset, header.plain_size, off as u64, len as u64)
                    .unwrap()
                    .unwrap();
                let cslice = &pack[cr.cipher_start as usize..cr.cipher_end as usize];
                let got2 =
                    decrypt_range_from_cipher(&keys, &header, &cr, cslice, off as u64, len as u64)
                        .unwrap();
                assert_eq!(got2, &plain[off..off + len]);
            }
        }

        // Single-block decrypt check.
        let b2_start = TM2B_HEADER_SIZE + 2 * TM2B_BLOCK_CIPHER_STRIDE;
        let b2_end = b2_start + TM2B_BLOCK_SIZE + TM2B_TAG_SIZE;
        let b2 = decrypt_block(&keys, &header, 2, &enc[b2_start..b2_end]).unwrap();
        assert_eq!(b2, &plain[2 * TM2B_BLOCK_SIZE..3 * TM2B_BLOCK_SIZE]);

        // Out-of-bounds range must error.
        assert!(compute_cipher_range(blob_offset, header.plain_size, plain.len() as u64, 1).is_err());

        // decrypt_stream stops cleanly at object boundary inside pack.
        cursor.set_position(blob_offset);
        let mut out = Vec::new();
        decrypt_stream(&keys, &mut cursor, &mut out).unwrap();
        assert_eq!(out, plain);
        assert_eq!(cursor.position(), blob_offset + enc.len() as u64);
    }

    #[test]
    fn tm2b_rejects_tamper_truncation_swap_and_splice() {
        let keys = test_keys();
        let plain_a = pattern_bytes(TM2B_BLOCK_SIZE * 2 + 500);
        let plain_b = pattern_bytes(TM2B_BLOCK_SIZE * 2 + 500)
            .into_iter()
            .map(|b| b ^ 0xFF)
            .collect::<Vec<_>>();
        let enc_a = encrypt_bytes(&keys, [0x01; 16], &plain_a).unwrap();
        let enc_b = encrypt_bytes(&keys, [0x02; 16], &plain_b).unwrap();

        // Wrong key.
        let wrong = MasterKeys::from_master_key([0x99; 32]);
        assert!(decrypt_bytes(&wrong, &enc_a).is_err());

        // Header flip (plain_size).
        let mut bad_hdr = enc_a.clone();
        bad_hdr[24] ^= 1;
        assert!(decrypt_bytes(&keys, &bad_hdr).is_err());

        // Ciphertext bit flip.
        let mut bad_ct = enc_a.clone();
        bad_ct[TM2B_HEADER_SIZE + 10] ^= 0x80;
        assert!(decrypt_bytes(&keys, &bad_ct).is_err());

        // Tag bit flip.
        let mut bad_tag = enc_a.clone();
        let last = bad_tag.len() - 1;
        bad_tag[last] ^= 0x01;
        assert!(decrypt_bytes(&keys, &bad_tag).is_err());

        // Truncation (including exact block boundary truncation).
        assert!(decrypt_bytes(&keys, &enc_a[..TM2B_HEADER_SIZE + TM2B_BLOCK_CIPHER_STRIDE]).is_err());
        assert!(decrypt_bytes(&keys, &enc_a[..enc_a.len() - 1]).is_err());

        // Trailing garbage.
        let mut extra = enc_a.clone();
        extra.push(0);
        assert!(decrypt_bytes(&keys, &extra).is_err());

        // Block swap (block 0 <-> block 1).
        let mut swapped = enc_a.clone();
        let b0 = TM2B_HEADER_SIZE;
        let b1 = TM2B_HEADER_SIZE + TM2B_BLOCK_CIPHER_STRIDE;
        let b0_copy = swapped[b0..b0 + TM2B_BLOCK_CIPHER_STRIDE].to_vec();
        let b1_copy = swapped[b1..b1 + TM2B_BLOCK_CIPHER_STRIDE].to_vec();
        swapped[b0..b0 + TM2B_BLOCK_CIPHER_STRIDE].copy_from_slice(&b1_copy);
        swapped[b1..b1 + TM2B_BLOCK_CIPHER_STRIDE].copy_from_slice(&b0_copy);
        assert!(decrypt_bytes(&keys, &swapped).is_err());

        // Cross-file block splice (block 0 from B into A).
        let mut spliced = enc_a.clone();
        spliced[b0..b0 + TM2B_BLOCK_CIPHER_STRIDE]
            .copy_from_slice(&enc_b[b0..b0 + TM2B_BLOCK_CIPHER_STRIDE]);
        assert!(decrypt_bytes(&keys, &spliced).is_err());
    }

    #[test]
    fn tm2b_encrypt_writer_rejects_length_mismatch() {
        let keys = test_keys();
        let mut out = Vec::new();
        let mut enc = EncryptWriter::new(&mut out, &keys, [0x07; 16], 10).unwrap();
        std::io::Write::write_all(&mut enc, b"short").unwrap();
        assert!(enc.finish().is_err());

        let mut out2 = Vec::new();
        let mut enc2 = EncryptWriter::new(&mut out2, &keys, [0x07; 16], 5).unwrap();
        assert!(std::io::Write::write_all(&mut enc2, b"too long").is_err());
    }

    #[test]
    fn metadata_envelope_roundtrip_and_tamper_rejection() {
        let salt = [0x44u8; 16];
        let keys = MasterKeys::derive("vault-passphrase-123", &salt).unwrap();
        let payload = b"highly compressible metadata snapshot ".repeat(200);

        let sealed = seal_metadata(MetadataKind::Snapshot, &keys, &salt, &payload).unwrap();
        assert!(sealed.len() < payload.len()); // Zstd compression active
        assert_eq!(peek_metadata_salt(&sealed).unwrap(), salt);

        let (kind, out_salt, plain) =
            open_metadata(Some(MetadataKind::Snapshot), &keys, &sealed).unwrap();
        assert_eq!(kind, MetadataKind::Snapshot);
        assert_eq!(out_salt, salt);
        assert_eq!(plain, payload);

        // Wrong expected kind rejected.
        assert!(open_metadata(Some(MetadataKind::OpLog), &keys, &sealed).is_err());

        // Restore via passphrase alone.
        let (kind2, restored_keys, salt2, plain2) =
            open_metadata_with_passphrase(Some(MetadataKind::Snapshot), "vault-passphrase-123", &sealed)
                .unwrap();
        assert_eq!(kind2, MetadataKind::Snapshot);
        assert_eq!(salt2, salt);
        assert_eq!(restored_keys.master_key(), keys.master_key());
        assert_eq!(plain2, payload);

        // Wrong passphrase rejected.
        assert!(
            open_metadata_with_passphrase(Some(MetadataKind::Snapshot), "wrong", &sealed).is_err()
        );

        // Header tamper rejected (AAD covers header including salt & raw_len).
        let mut bad = sealed.clone();
        bad[8] ^= 1;
        assert!(open_metadata(Some(MetadataKind::Snapshot), &keys, &bad).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_dpapi_roundtrip_and_tamper_rejection() {
        let secret = b"master-key-bytes-0123456789abcdef";
        let sealed = dpapi_protect(secret).unwrap();
        assert_ne!(sealed.as_slice(), secret);

        let opened = dpapi_unprotect(&sealed).unwrap();
        assert_eq!(opened.as_slice(), secret);

        let empty_sealed = dpapi_protect(b"").unwrap();
        let empty_opened = dpapi_unprotect(&empty_sealed).unwrap();
        assert!(empty_opened.is_empty());

        let mut tampered = sealed.clone();
        let idx = tampered.len() / 2;
        tampered[idx] ^= 0xFF;
        assert!(dpapi_unprotect(&tampered).is_err());
        assert!(dpapi_unprotect(b"").is_err());
    }
}
