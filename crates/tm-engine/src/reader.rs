//! Random-access `TM2B` extent reader with bounded header cache and multi-account failover.

use std::collections::HashMap;
use std::fs::File;
use std::sync::{Arc, Mutex};

use tm_core::{
    Blob, NodeId, Result, TG_GET_FILE_CHUNK_SIZE, TM2B_HEADER_SIZE, TmError, VersionId,
};
use tm_crypto::{
    MasterKeys, Tm2bHeader, compute_cipher_range, decrypt_range, decrypt_range_from_cipher,
};
use tm_db::Database;
use tm_tg::{ChannelRef, DocLocator, TgPool};
use tracing::warn;

const MAX_CACHED_HEADERS: usize = 1024;

/// Reads plaintext byte ranges from cloud-backed versions (or local staged packs)
/// with O(1) `TM2B` range decryption and transparent Primary -> Backup mirror failover.
pub struct VaultReader {
    db: Arc<Database>,
    keys: Arc<MasterKeys>,
    tg_pool: Arc<TgPool>,
    header_cache: Mutex<HashMap<(tm_core::BlobId, u64), Tm2bHeader>>,
}

impl VaultReader {
    pub fn new(db: Arc<Database>, keys: Arc<MasterKeys>, tg_pool: Arc<TgPool>) -> Self {
        Self {
            db,
            keys,
            tg_pool,
            header_cache: Mutex::new(HashMap::new()),
        }
    }

    /// Reads `[offset, offset + len)` plaintext bytes from a file node's current version.
    pub async fn read_file_range(&self, node_id: NodeId, offset: u64, len: u64) -> Result<Vec<u8>> {
        let node = self
            .db
            .get_node(node_id)?
            .ok_or_else(|| TmError::NotFound(format!("node {node_id}")))?;
        if node.is_dir {
            return Err(TmError::InvalidInput(format!(
                "cannot read bytes from directory {node_id}"
            )));
        }
        let version_id = node
            .current_version_id
            .ok_or_else(|| TmError::NotFound(format!("node {node_id} has no committed version")))?;
        self.read_version_range(version_id, offset, len).await
    }

    /// Reads `[offset, offset + len)` plaintext bytes from a specific immutable `version_id`.
    pub async fn read_version_range(
        &self,
        version_id: VersionId,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        let version = self
            .db
            .get_version(version_id)?
            .ok_or_else(|| TmError::NotFound(format!("version {version_id}")))?;
        if len == 0 || offset >= version.plain_size {
            return Ok(Vec::new());
        }
        let actual_len = len.min(version.plain_size - offset);
        let target_end = offset.saturating_add(actual_len);
        let extents = self.db.get_version_extents(version_id)?;

        let mut out = Vec::with_capacity(actual_len as usize);
        let mut cursor = 0u64;

        for ext in extents {
            let ext_start = cursor;
            let ext_end = ext_start.saturating_add(ext.plain_len);
            cursor = ext_end;

            if ext_end <= offset {
                continue;
            }
            if ext_start >= target_end {
                break;
            }

            let read_start = offset.max(ext_start) - ext_start;
            let read_end = target_end.min(ext_end) - ext_start;
            let take = read_end - read_start;
            if take == 0 {
                continue;
            }

            let mut blob = self
                .db
                .get_blob(ext.blob_id)?
                .ok_or_else(|| TmError::NotFound(format!("blob {} missing", ext.blob_id)))?;

            if !blob.is_uploaded() {
                let mut fell_through_to_remote = false;
                if let Some(pending) = self.db.get_pending_pack(blob.blob_id)? {
                    let keys = Arc::clone(&self.keys);
                    let path = pending.local_path.clone();
                    let blob_offset = ext.blob_offset;
                    let local_res = tokio::task::spawn_blocking(move || -> std::result::Result<Vec<u8>, TmError> {
                        let mut file = File::open(&path)?;
                        decrypt_range(&keys, &mut file, blob_offset, read_start, take)
                    })
                    .await
                    .map_err(|e| TmError::Internal(format!("staged read task failed: {e}")))?;

                    match local_res {
                        Ok(chunk) => {
                            out.extend_from_slice(&chunk);
                            continue;
                        }
                        Err(TmError::Io(ref io_err)) if io_err.kind() == std::io::ErrorKind::NotFound => {
                            if let Some(refreshed) = self.db.get_blob(ext.blob_id)?
                                && (refreshed.is_uploaded()
                                    || !self.db.list_blob_replicas(blob.blob_id)?.is_empty())
                            {
                                blob = refreshed;
                                fell_through_to_remote = true;
                            } else {
                                return Err(TmError::Io(std::io::Error::new(
                                    io_err.kind(),
                                    format!("staged pack missing for blob {}: {io_err}", blob.blob_id),
                                )));
                            }
                        }
                        Err(err) => return Err(err),
                    }
                } else if let Some(refreshed) = self.db.get_blob(ext.blob_id)?
                    && (refreshed.is_uploaded()
                        || !self.db.list_blob_replicas(blob.blob_id)?.is_empty())
                {
                    blob = refreshed;
                    fell_through_to_remote = true;
                }
                if !fell_through_to_remote {
                    return Err(TmError::NotFound(format!(
                        "staged blob {} has no local pending pack",
                        blob.blob_id
                    )));
                }
            }

            let header = self.load_tm2b_header(&blob, ext.blob_offset).await?;
            let Some(cipher_range) =
                compute_cipher_range(ext.blob_offset, header.plain_size, read_start, take)?
            else {
                continue;
            };
            let cipher_len = cipher_range
                .cipher_end
                .saturating_sub(cipher_range.cipher_start);
            let cipher = self
                .read_blob_cipher_slice(&blob, cipher_range.cipher_start, cipher_len)
                .await?;
            let plain = decrypt_range_from_cipher(
                &self.keys,
                &header,
                &cipher_range,
                &cipher,
                read_start,
                take,
            )?;
            out.extend_from_slice(&plain);
        }

        if out.len() as u64 != actual_len {
            return Err(TmError::InvalidFormat(format!(
                "short version read for {version_id}: expected {actual_len} bytes, got {}",
                out.len()
            )));
        }

        Ok(out)
    }

    /// Reads raw ciphertext `[offset, offset + len)` from an uploaded blob with automatic
    /// Primary -> Backup mirror failover.
    pub async fn read_blob_cipher_slice(
        &self,
        blob: &Blob,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut last_err: Option<TmError> = None;

        // 1. Try Primary account first (only when this blob has primary coordinates).
        if blob.is_uploaded()
            && let Some((primary_id, primary_transport)) = self.tg_pool.primary()
            && let Some(primary_acc) = self.db.get_account(primary_id)?
            && primary_acc.enabled
        {
            let channel = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);
            let loc = DocLocator {
                msg_id: blob.tg_msg_id,
                file_id: blob.tg_file_id,
                access_hash: blob.tg_access_hash,
                file_ref: blob.tg_file_ref.clone(),
                dc_id: blob.tg_dc_id,
            };
            match self
                .download_range_from_transport(primary_transport.as_ref(), channel, &loc, offset, len)
                .await
            {
                Ok(bytes) => return Ok(bytes),
                Err(err) => {
                    warn!(blob_id = %blob.blob_id, error = %err, "primary read failed; attempting mirror failover");
                    last_err = Some(err);
                }
            }
        }

        // 2. Fail over to healthy Backup replicas.
        let replicas = self.db.list_blob_replicas(blob.blob_id)?;
        for rep in replicas {
            let Some(transport) = self.tg_pool.get(rep.account_id) else {
                continue;
            };
            let Some(acc) = self.db.get_account(rep.account_id)? else {
                continue;
            };
            if !acc.enabled {
                continue;
            }
            let channel = ChannelRef::new(acc.channel_id, acc.channel_access_hash);
            let loc = DocLocator {
                msg_id: rep.replica_msg_id,
                file_id: rep.tg_file_id,
                access_hash: rep.tg_access_hash,
                file_ref: rep.tg_file_ref.clone(),
                dc_id: rep.tg_dc_id,
            };
            match self
                .download_range_from_transport(transport.as_ref(), channel, &loc, offset, len)
                .await
            {
                Ok(bytes) => return Ok(bytes),
                Err(err) => {
                    warn!(
                        blob_id = %blob.blob_id,
                        account_id = %rep.account_id,
                        error = %err,
                        "mirror replica read failed"
                    );
                    last_err = Some(err);
                }
            }
        }

        Err(TmError::MirrorUnavailable(match last_err {
            Some(e) => format!("blob {}: {e}", blob.blob_id),
            None => format!("blob {}: no connected account has this blob", blob.blob_id),
        }))
    }

    async fn load_tm2b_header(&self, blob: &Blob, blob_offset: u64) -> Result<Tm2bHeader> {
        let key = (blob.blob_id, blob_offset);
        if let Ok(cache) = self.header_cache.lock()
            && let Some(hdr) = cache.get(&key)
        {
            return Ok(*hdr);
        }

        let raw = self
            .read_blob_cipher_slice(blob, blob_offset, TM2B_HEADER_SIZE as u64)
            .await?;
        let hdr = Tm2bHeader::decode(&raw)?;

        if let Ok(mut cache) = self.header_cache.lock() {
            if cache.len() >= MAX_CACHED_HEADERS {
                cache.clear();
            }
            cache.insert(key, hdr);
        }
        Ok(hdr)
    }

    async fn download_range_from_transport(
        &self,
        transport: &dyn tm_tg::TgTransport,
        channel: ChannelRef,
        loc: &DocLocator,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(len as usize);
        let mut cur = offset;
        let end = offset.saturating_add(len);
        while cur < end {
            let take = ((end - cur) as usize).min(TG_GET_FILE_CHUNK_SIZE);
            let chunk = transport.download_chunk(channel, loc, cur, take).await?;
            if chunk.is_empty() {
                break;
            }
            cur = cur.saturating_add(chunk.len() as u64);
            out.extend_from_slice(&chunk);
        }
        if out.len() as u64 != len {
            return Err(TmError::InvalidFormat(format!(
                "short Telegram range read: expected {len} bytes, got {}",
                out.len()
            )));
        }
        Ok(out)
    }
}
