//! Single Unified Upload Pipeline (`tm-engine`).
//!
//! - Computes keyed BLAKE3 `content_hash` -> 0-byte instant deduplication when live extents match.
//! - Small files (`< small_file_threshold_bytes`): encrypts `TM2B` directly from source file into
//!   the active pack under `<data_dir>/packs/` (single write, zero double queue).
//! - Large files (`>= small_file_threshold_bytes`): streams `large_part_size_bytes` (default 1 GiB)
//!   slices directly from NTFS through an in-memory `TM2B` async reader (~512 KiB RAM) into
//!   parallel MTProto workers with `upload_checkpoints` resume.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use tm_core::{
    ActivityKind, Blob, BlobId, BlobKind, Node, NodeId, NodeVersion, Result, SyncOp, SyncState,
    TM2B_BLOCK_SIZE, TmError, UploadCheckpoint, VersionExtent,
};
use tm_crypto::{EncryptWriter, MasterKeys, generate_obj_id};
use tm_db::Database;
use tm_tg::{ChannelRef, TgPool, UploadRequest};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::activity::ActivityLog;
use crate::packer::{InflightGuard, PackManager};
use crate::time_util::unix_now_ms;

/// Outcome returned by a single file upload.
#[derive(Debug, Clone)]
pub struct UploadOutcome {
    pub node: Node,
    pub version: NodeVersion,
    pub deduped: bool,
    pub staged_in_pack: bool,
    pub bytes_uploaded: u64,
}

/// Thread-safe shared queue writer backing `Tm2bSliceAsyncReader` producer task.
#[derive(Clone, Default)]
struct SharedQueueWriter {
    buf: Arc<Mutex<VecDeque<u8>>>,
}

impl SharedQueueWriter {
    fn drain_chunk(&self) -> Vec<u8> {
        let Ok(mut q) = self.buf.lock() else {
            return Vec::new();
        };
        let len = q.len();
        if len == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(len);
        let (a, b) = q.as_slices();
        out.extend_from_slice(a);
        out.extend_from_slice(b);
        q.clear();
        out
    }

    #[allow(dead_code)]
    fn pop_into(&self, dst: &mut ReadBuf<'_>) -> usize {
        let Ok(mut q) = self.buf.lock() else {
            return 0;
        };
        let to_copy = q.len().min(dst.remaining());
        if to_copy == 0 {
            return 0;
        }
        let (a, b) = q.as_slices();
        let take_a = a.len().min(to_copy);
        if take_a > 0 {
            dst.put_slice(&a[..take_a]);
        }
        let take_b = to_copy - take_a;
        if take_b > 0 {
            dst.put_slice(&b[..take_b]);
        }
        q.drain(..to_copy);
        to_copy
    }
}

impl Write for SharedQueueWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let mut q = self
            .buf
            .lock()
            .map_err(|_| io::Error::other("queue writer mutex poisoned"))?;
        q.extend(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Streaming `AsyncRead` encrypting a slice `[offset, offset + plain_len)` of a local file
/// inside `spawn_blocking`, feeding ciphertext over a bounded channel (~1 MiB RAM).
struct Tm2bSliceAsyncReader {
    rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    cur: Vec<u8>,
    pos: usize,
    done: bool,
}

impl Tm2bSliceAsyncReader {
    fn open(
        path: &Path,
        offset: u64,
        plain_len: u64,
        keys: &Arc<MasterKeys>,
        obj_id: [u8; 16],
    ) -> Result<Self> {
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        let keys_cloned = Arc::clone(keys);
        let (tx, rx) = mpsc::channel::<io::Result<Vec<u8>>>(4);

        tokio::task::spawn_blocking(move || {
            let out = SharedQueueWriter::default();
            let mut writer = match EncryptWriter::new(out.clone(), &keys_cloned, obj_id, plain_len) {
                Ok(w) => w,
                Err(err) => {
                    let _ = tx.blocking_send(Err(io::Error::other(err.to_string())));
                    return;
                }
            };
            let mut scratch = vec![0u8; TM2B_BLOCK_SIZE];
            let mut remaining = plain_len;
            while remaining > 0 {
                let want = (remaining as usize).min(scratch.len());
                let n = match file.read(&mut scratch[..want]) {
                    Ok(0) => {
                        let _ = tx.blocking_send(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "source file truncated during TM2B upload",
                        )));
                        return;
                    }
                    Ok(n) => n,
                    Err(err) => {
                        let _ = tx.blocking_send(Err(err));
                        return;
                    }
                };
                if let Err(err) = writer.write_all(&scratch[..n]) {
                    let _ = tx.blocking_send(Err(err));
                    return;
                }
                remaining -= n as u64;
                let chunk = out.drain_chunk();
                if !chunk.is_empty() && tx.blocking_send(Ok(chunk)).is_err() {
                    return;
                }
            }
            if let Err(err) = writer.finish() {
                let _ = tx.blocking_send(Err(io::Error::other(err.to_string())));
                return;
            }
            let tail = out.drain_chunk();
            if !tail.is_empty() {
                let _ = tx.blocking_send(Ok(tail));
            }
        });

        Ok(Self {
            rx,
            cur: Vec::new(),
            pos: 0,
            done: false,
        })
    }
}

impl AsyncRead for Tm2bSliceAsyncReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.pos < this.cur.len() {
                let avail = this.cur.len() - this.pos;
                let take = avail.min(buf.remaining());
                buf.put_slice(&this.cur[this.pos..this.pos + take]);
                this.pos += take;
                if this.pos >= this.cur.len() {
                    this.cur.clear();
                    this.pos = 0;
                }
                return Poll::Ready(Ok(()));
            }
            if this.done {
                return Poll::Ready(Ok(()));
            }
            match this.rx.poll_recv(cx) {
                Poll::Ready(Some(Ok(chunk))) => {
                    this.cur = chunk;
                    this.pos = 0;
                }
                Poll::Ready(Some(Err(err))) => {
                    this.done = true;
                    return Poll::Ready(Err(err));
                }
                Poll::Ready(None) => {
                    this.done = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Unified upload pipeline and pauseable scheduler sharing `PackManager` and `TgPool`.
pub struct UploadPipeline {
    db: Arc<Database>,
    keys: Arc<MasterKeys>,
    tg_pool: Arc<TgPool>,
    packer: Arc<PackManager>,
    activity: Arc<ActivityLog>,
    paused: Arc<AtomicBool>,
    inflight_uploads: Arc<AtomicUsize>,
}

impl UploadPipeline {
    pub fn new(
        db: Arc<Database>,
        keys: Arc<MasterKeys>,
        tg_pool: Arc<TgPool>,
        packer: Arc<PackManager>,
        activity: Arc<ActivityLog>,
        paused: Arc<AtomicBool>,
        inflight_uploads: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            db,
            keys,
            tg_pool,
            packer,
            activity,
            paused,
            inflight_uploads,
        }
    }

    /// Returns `true` when sync/uploads are currently paused.
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    /// Uploads (or deduplicates) a local file directly into `parent_id/name`.
    pub async fn upload_from_path(
        &self,
        parent_id: NodeId,
        name: &str,
        local_path: &Path,
        target_node_id: Option<NodeId>,
        mtime_override: Option<i64>,
    ) -> Result<UploadOutcome> {
        if self.is_paused() {
            return Err(TmError::Paused);
        }

        let _inflight = InflightGuard::acquire(&self.inflight_uploads);
        let mark_failed = |err: &TmError| {
            if let Some(nid) = target_node_id
                && self.db.get_node(nid).ok().flatten().is_some()
            {
                let (st, msg) = if matches!(err, TmError::Paused) {
                    (SyncState::Dirty, None)
                } else {
                    (SyncState::Error, Some(err.to_string()))
                };
                let _ = self.db.set_node_sync_state(nid, st, msg.as_deref());
            }
        };

        let meta_path = local_path.to_path_buf();
        let meta = tokio::task::spawn_blocking(move || std::fs::metadata(&meta_path))
            .await
            .map_err(|e| TmError::Internal(format!("metadata task failed: {e}")))??;
        if !meta.is_file() {
            return Err(TmError::InvalidInput(format!(
                "upload source is not a regular file: {}",
                local_path.display()
            )));
        }
        let plain_size = meta.len();
        let now_ms = unix_now_ms();
        let mtime = mtime_override.unwrap_or_else(|| {
            meta.modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or(now_ms)
        });

        if let Some(nid) = target_node_id
            && self.db.get_node(nid)?.is_some()
        {
            let _ = self.db.set_node_sync_state(nid, SyncState::Uploading, None);
        }

        // 1. Keyed BLAKE3 content hash offloaded to blocking pool.
        let hash_path = local_path.to_path_buf();
        let keys_hash = Arc::clone(&self.keys);
        let content_hash = match tokio::task::spawn_blocking(move || -> Result<[u8; 32]> {
            let mut hash_file = File::open(&hash_path)?;
            keys_hash.content_hash_reader(&mut hash_file)
        })
        .await
        {
            Ok(Ok(h)) => h,
            Ok(Err(err)) => {
                mark_failed(&err);
                return Err(err);
            }
            Err(join_err) => {
                let err = TmError::Internal(format!("content hash task failed: {join_err}"));
                mark_failed(&err);
                return Err(err);
            }
        };

        let inner_res = self
            .upload_hashed(
                parent_id,
                name,
                local_path,
                target_node_id,
                plain_size,
                mtime,
                now_ms,
                content_hash,
            )
            .await;
        if let Err(ref err) = inner_res {
            mark_failed(err);
        }
        inner_res
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_hashed(
        &self,
        parent_id: NodeId,
        name: &str,
        local_path: &Path,
        target_node_id: Option<NodeId>,
        plain_size: u64,
        mtime: i64,
        now_ms: i64,
        content_hash: [u8; 32],
    ) -> Result<UploadOutcome> {
        let local_cfg = self.db.load_local_config()?.unwrap_or_default();
        let vault_settings = self.db.load_vault_settings()?;
        let device_id = local_cfg.device_id;

        let resolved_target = match target_node_id {
            Some(nid) => Some(nid),
            None => self
                .db
                .list_children(parent_id)?
                .into_iter()
                .find(|c| !c.is_dir && c.name.to_lowercase() == name.to_lowercase())
                .map(|n| n.node_id),
        };
        let base_version_id = match resolved_target {
            Some(nid) => self.db.get_node(nid)?.and_then(|n| n.current_version_id),
            None => None,
        };

        // 2. Zero-byte instant dedup when live, non-pending-delete extents already exist.
        if let Some(dedup) = self.db.find_dedup_by_hash(&content_hash)? {
            let mut blobs = Vec::new();
            let mut extents = Vec::with_capacity(dedup.extents.len());
            let mut all_live = true;
            for ext in &dedup.extents {
                match self.db.get_blob(ext.blob_id)? {
                    Some(b) => {
                        if !blobs.iter().any(|existing: &Blob| existing.blob_id == b.blob_id) {
                            blobs.push(b);
                        }
                        extents.push(ext.clone());
                    }
                    None => {
                        all_live = false;
                        break;
                    }
                }
            }
            if all_live {
                let lamport = self.db.next_lamport_clock()?;
                match self.db.upsert_file_version(
                    target_node_id,
                    parent_id,
                    name,
                    content_hash,
                    plain_size,
                    mtime,
                    device_id,
                    now_ms,
                    lamport,
                    &blobs,
                    &extents,
                ) {
                    Ok((node, version)) => {
                        let sync_extents = self.db.get_version_extents(version.version_id)?;
                        self.db.enqueue_sync_op(
                            &SyncOp::UpsertFile {
                                node: node.clone(),
                                version: version.clone(),
                                extents: sync_extents,
                                blobs,
                                base_version_id,
                            },
                            now_ms,
                        )?;
                        self.db
                            .set_node_sync_state(node.node_id, SyncState::Synced, None)?;
                        self.activity.record(
                            ActivityKind::Upload,
                            format!("Deduplicated {name}"),
                            Some(format!("0 B uploaded ({plain_size} B logical)")),
                            Some(node.node_id),
                        );
                        return Ok(UploadOutcome {
                            node,
                            version,
                            deduped: true,
                            staged_in_pack: false,
                            bytes_uploaded: 0,
                        });
                    }
                    Err(TmError::Conflict(msg)) => {
                        warn!(name, error = %msg, "dedup candidate conflicted with pending delete; falling through to fresh upload");
                    }
                    Err(err) => return Err(err),
                }
            }
        }

        // 3. Empty file (0 bytes, zero extents).
        if plain_size == 0 {
            let lamport = self.db.next_lamport_clock()?;
            let (node, version) = self.db.upsert_file_version(
                target_node_id,
                parent_id,
                name,
                content_hash,
                0,
                mtime,
                device_id,
                now_ms,
                lamport,
                &[],
                &[],
            )?;
            self.db.enqueue_sync_op(
                &SyncOp::UpsertFile {
                    node: node.clone(),
                    version: version.clone(),
                    extents: Vec::new(),
                    blobs: Vec::new(),
                    base_version_id,
                },
                now_ms,
            )?;
            self.db
                .set_node_sync_state(node.node_id, SyncState::Synced, None)?;
            return Ok(UploadOutcome {
                node,
                version,
                deduped: false,
                staged_in_pack: false,
                bytes_uploaded: 0,
            });
        }

        // 4. Small file (< small_file_threshold_bytes): single write straight into active Pack.
        //    Hold `pin_guard` across `upsert_file_version` so concurrent flushes/seals/GC cannot
        //    upload or purge the pack before `version_extents` commits.
        if plain_size < vault_settings.small_file_threshold_bytes {
            let packer = Arc::clone(&self.packer);
            let src_path = local_path.to_path_buf();
            let target_bytes = vault_settings.pack_target_bytes;
            let (packed, pin_guard) = tokio::task::spawn_blocking(move || -> Result<_> {
                let mut src = File::open(&src_path)?;
                packer.append_object_deferred_pinned(plain_size, &mut src, target_bytes, now_ms)
            })
            .await
            .map_err(|e| TmError::Internal(format!("pack append task failed: {e}")))??;

            let extent = VersionExtent {
                version_id: tm_core::VersionId::nil(),
                seq: 0,
                blob_id: packed.blob.blob_id,
                blob_offset: packed.blob_offset,
                cipher_len: packed.cipher_len,
                plain_len: packed.plain_len,
            };
            let lamport = self.db.next_lamport_clock()?;
            let (node, version) = self.db.upsert_file_version(
                resolved_target,
                parent_id,
                name,
                content_hash,
                plain_size,
                mtime,
                device_id,
                now_ms,
                lamport,
                std::slice::from_ref(&packed.blob),
                std::slice::from_ref(&extent),
            )?;
            let sync_extents = self.db.get_version_extents(version.version_id)?;
            self.db.enqueue_sync_op(
                &SyncOp::UpsertFile {
                    node: node.clone(),
                    version: version.clone(),
                    extents: sync_extents,
                    blobs: vec![packed.blob],
                    base_version_id,
                },
                now_ms,
            )?;
            // Metadata is now committed; release pack pin before attempting size-threshold seal.
            drop(pin_guard);
            let _ = self.packer.maybe_seal_active(target_bytes);
            self.db
                .set_node_sync_state(node.node_id, SyncState::Synced, None)?;
            self.activity.record(
                ActivityKind::Upload,
                format!("Packed {name}"),
                Some(format!("{plain_size} B staged into pack")),
                Some(node.node_id),
            );
            return Ok(UploadOutcome {
                node,
                version,
                deduped: false,
                staged_in_pack: true,
                bytes_uploaded: packed.cipher_len,
            });
        }

        // 5. Large file (>= small_file_threshold_bytes): direct streaming parts with checkpoints.
        let Some((_, primary)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let primary_ch = self
            .db
            .get_primary_account()?
            .map(|a| ChannelRef::new(a.channel_id, a.channel_access_hash))
            .ok_or_else(|| TmError::Configuration("primary account channel not configured".into()))?;

        let part_size = vault_settings.large_part_size_bytes.max(1);
        let (checkpoint_node_id, ckpt_kv_key) = match resolved_target {
            Some(nid) => (nid, None),
            None => {
                let key_input = format!(
                    "{}|{}|{}|{part_size}",
                    parent_id.to_hyphenated(),
                    name.to_lowercase(),
                    hex_short(&content_hash)
                );
                let digest = self.keys.content_hash(key_input.as_bytes());
                let kv_key = format!("upload.ckpt.{}", hex_short(&digest));
                let nid = if let Some(saved) = self.db.get_local_kv(&kv_key)?
                    && let Ok(parsed) = saved.trim().parse::<NodeId>()
                {
                    parsed
                } else {
                    let fresh = NodeId::new();
                    self.db.set_local_kv(&kv_key, &fresh.to_hyphenated())?;
                    fresh
                };
                (nid, Some(kv_key))
            }
        };

        let existing_cps: std::collections::HashMap<u32, UploadCheckpoint> = self
            .db
            .list_upload_checkpoints(checkpoint_node_id, &content_hash)?
            .into_iter()
            .map(|cp| (cp.part_index, cp))
            .collect();

        let total_parts = plain_size.div_ceil(part_size) as u32;
        let mut blobs = Vec::with_capacity(total_parts as usize);
        let mut extents = Vec::with_capacity(total_parts as usize);
        let mut bytes_uploaded = 0u64;
        let mut checkpoints_invalidated = false;

        for part_idx in 0..total_parts {
            if self.is_paused() {
                return Err(TmError::Paused);
            }

            let part_offset = (part_idx as u64).saturating_mul(part_size);
            let part_plain_len = (plain_size - part_offset).min(part_size);
            let part_cipher_len = tm_core::tm2b_cipher_size(part_plain_len);

            if !checkpoints_invalidated
                && let Some(cp) = existing_cps.get(&part_idx)
                && let Some(existing_blob) = self.db.get_blob(cp.blob_id)?
                && existing_blob.is_uploaded()
            {
                if cp.plain_len == part_plain_len && existing_blob.cipher_size == part_cipher_len {
                    info!(node_id = %checkpoint_node_id, part_idx, msg_id = existing_blob.tg_msg_id, "resuming past checkpointed part");
                    blobs.push(existing_blob.clone());
                    extents.push(VersionExtent {
                        version_id: tm_core::VersionId::nil(),
                        seq: part_idx,
                        blob_id: existing_blob.blob_id,
                        blob_offset: 0,
                        cipher_len: existing_blob.cipher_size,
                        plain_len: part_plain_len,
                    });
                    continue;
                }
                warn!(
                    node_id = %checkpoint_node_id,
                    part_idx,
                    cp_plain = cp.plain_len,
                    expected_plain = part_plain_len,
                    cp_cipher = existing_blob.cipher_size,
                    expected_cipher = part_cipher_len,
                    "stale upload checkpoint mismatched part_size; clearing checkpoints"
                );
                let _ = self
                    .db
                    .clear_upload_checkpoints(checkpoint_node_id, &content_hash);
                checkpoints_invalidated = true;
            }

            let obj_id = generate_obj_id()?;
            let blob_id = BlobId::new();
            let reader = Tm2bSliceAsyncReader::open(
                local_path,
                part_offset,
                part_plain_len,
                &self.keys,
                obj_id,
            )?;

            let file_name = format!("part-{blob_id}.bin");
            let mut req = UploadRequest::new(file_name, format!("tm2-part:{part_idx}"), part_cipher_len);
            req.threads = local_cfg.upload_threads;
            req.node_id = Some(checkpoint_node_id);

            let doc = primary
                .upload_blob(primary_ch, req, Box::new(reader))
                .await
                .map_err(|err| {
                    warn!(node_id = %checkpoint_node_id, part_idx, error = %err, "large part upload failed");
                    err
                })?;

            let blob = Blob {
                blob_id,
                kind: BlobKind::Part,
                tg_msg_id: doc.msg_id,
                tg_file_id: doc.file_id,
                tg_access_hash: doc.access_hash,
                tg_dc_id: doc.dc_id,
                tg_file_ref: doc.file_ref,
                cipher_size: doc.size,
                created_at: unix_now_ms(),
            };
            let cp = UploadCheckpoint {
                node_id: checkpoint_node_id,
                content_hash,
                part_index: part_idx,
                blob_id,
                tg_msg_id: doc.msg_id,
                plain_len: part_plain_len,
                cipher_len: doc.size,
                updated_at: unix_now_ms(),
            };
            self.db.commit_part_and_checkpoint(&blob, &cp)?;

            bytes_uploaded = bytes_uploaded.saturating_add(doc.size);
            blobs.push(blob);
            extents.push(VersionExtent {
                version_id: tm_core::VersionId::nil(),
                seq: part_idx,
                blob_id,
                blob_offset: 0,
                cipher_len: doc.size,
                plain_len: part_plain_len,
            });
        }

        let lamport = self.db.next_lamport_clock()?;
        let (node, version) = self.db.upsert_file_version(
            resolved_target,
            parent_id,
            name,
            content_hash,
            plain_size,
            mtime,
            device_id,
            now_ms,
            lamport,
            &blobs,
            &extents,
        )?;
        self.db
            .clear_upload_checkpoints(checkpoint_node_id, &content_hash)?;
        if let Some(kv_key) = ckpt_kv_key {
            let _ = self.db.delete_local_kv(&kv_key);
        }

        let sync_extents = self.db.get_version_extents(version.version_id)?;
        self.db.enqueue_sync_op(
            &SyncOp::UpsertFile {
                node: node.clone(),
                version: version.clone(),
                extents: sync_extents,
                blobs,
                base_version_id,
            },
            now_ms,
        )?;
        self.db
            .set_node_sync_state(node.node_id, SyncState::Synced, None)?;
        self.activity.record(
            ActivityKind::Upload,
            format!("Uploaded {name}"),
            Some(format!("{plain_size} B ({total_parts} part(s))")),
            Some(node.node_id),
        );

        Ok(UploadOutcome {
            node,
            version,
            deduped: false,
            staged_in_pack: false,
            bytes_uploaded,
        })
    }
}

fn hex_short(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}
