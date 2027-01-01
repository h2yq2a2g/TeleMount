//! Disk-backed `TM2B` Pack staging manager and dead-ratio `PackCompactor`.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tm_core::{
    ActivityKind, Blob, BlobId, BlobKind, CompactReport, PACK_FILE_PREFIX, PACKS_DIR_NAME,
    PackRelocation, PendingPack, Result, SyncOp, TM2B_HEADER_SIZE, TmError, TransferDirection,
};
use tm_crypto::{MasterKeys, Tm2bHeader, encrypt_stream, generate_obj_id};
use tm_db::Database;
use tm_tg::{ChannelRef, TgPool, UploadRequest};
use tracing::{info, warn};

use crate::activity::ActivityLog;
use crate::mirror::MirrorWorker;
use crate::reader::VaultReader;
use crate::time_util::unix_now_ms;

/// Distinct non-`pack-` prefix for compaction temporary files so `clean_orphans` never deletes them.
pub const COMPACT_TEMP_PREFIX: &str = "compact-tmp-";

/// RAII counter tracking active uploads, pack flushes, and compactions.
pub struct InflightGuard<'a>(&'a AtomicUsize);

impl<'a> InflightGuard<'a> {
    pub fn acquire(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII guard pinning a staging pack `BlobId` in [`PackManager`] so `seal_*` and
/// `flush_sealed_packs` cannot seal or upload/delete the pack until referencing
/// `version_extents` rows are committed in SQLite.
#[derive(Debug)]
pub struct PackPinGuard {
    pins: Arc<Mutex<HashMap<BlobId, usize>>>,
    blob_id: BlobId,
}

impl PackPinGuard {
    /// Returns the pinned pack's `BlobId`.
    pub fn blob_id(&self) -> BlobId {
        self.blob_id
    }
}

impl Drop for PackPinGuard {
    fn drop(&mut self) {
        if let Ok(mut g) = self.pins.lock()
            && let Some(count) = g.get_mut(&self.blob_id)
        {
            if *count <= 1 {
                g.remove(&self.blob_id);
            } else {
                *count -= 1;
            }
        }
    }
}

/// Coordinates appending small `TM2B` objects to a single staging pack file under
/// `<data_dir>/packs/`, sealing on target-size or idle timeout, crash recovery, and uploading.
pub struct PackManager {
    db: Arc<Database>,
    keys: Arc<MasterKeys>,
    packs_dir: PathBuf,
    activity: Arc<ActivityLog>,
    active_lock: Mutex<Option<BlobId>>,
    pinned_packs: Arc<Mutex<HashMap<BlobId, usize>>>,
    flush_lock: tokio::sync::Mutex<()>,
    inflight_uploads: Arc<AtomicUsize>,
}

/// Coordinates returned after appending one encrypted object into a staging pack.
#[derive(Debug, Clone)]
pub struct PackedEntry {
    pub blob: Blob,
    pub blob_offset: u64,
    pub cipher_len: u64,
    pub plain_len: u64,
}

impl PackManager {
    /// Creates a `PackManager` rooted at `<data_dir>/packs/`.
    pub fn new(
        db: Arc<Database>,
        keys: Arc<MasterKeys>,
        data_dir: impl AsRef<Path>,
        activity: Arc<ActivityLog>,
        inflight_uploads: Arc<AtomicUsize>,
    ) -> Result<Self> {
        let packs_dir = data_dir.as_ref().join(PACKS_DIR_NAME);
        fs::create_dir_all(&packs_dir)?;
        Ok(Self {
            db,
            keys,
            packs_dir,
            activity,
            active_lock: Mutex::new(None),
            pinned_packs: Arc::new(Mutex::new(HashMap::new())),
            flush_lock: tokio::sync::Mutex::new(()),
            inflight_uploads,
        })
    }

    /// Returns `true` if `blob_id` currently has an active [`PackPinGuard`] awaiting metadata commit.
    pub fn is_pack_pinned(&self, blob_id: BlobId) -> bool {
        self.pinned_packs
            .lock()
            .map(|g| g.get(&blob_id).copied().unwrap_or(0) > 0)
            .unwrap_or(false)
    }

    fn pin_pack(&self, blob_id: BlobId) -> PackPinGuard {
        if let Ok(mut g) = self.pinned_packs.lock() {
            *g.entry(blob_id).or_insert(0) += 1;
        }
        PackPinGuard {
            pins: Arc::clone(&self.pinned_packs),
            blob_id,
        }
    }

    /// Returns the `<data_dir>/packs` directory path.
    pub fn packs_dir(&self) -> &Path {
        &self.packs_dir
    }

    /// Encrypts `plain_size` bytes from `reader` as a `TM2B` object and appends it straight into
    /// the active pack file (single disk write, never double-staged), sealing automatically if full.
    pub fn append_object<R: Read>(
        &self,
        plain_size: u64,
        reader: &mut R,
        pack_target_bytes: u64,
        now_ms: i64,
    ) -> Result<PackedEntry> {
        let entry = self.append_object_deferred(plain_size, reader, pack_target_bytes, now_ms)?;
        let _ = self.maybe_seal_active(pack_target_bytes);
        Ok(entry)
    }

    /// Same as `append_object`, but defers sealing the active pack until the caller commits
    /// referencing `version_extents` rows. Prefer [`append_object_deferred_pinned`] to also pin
    /// the pack against concurrent flushes/rotations until commit finishes.
    pub fn append_object_deferred<R: Read>(
        &self,
        plain_size: u64,
        reader: &mut R,
        pack_target_bytes: u64,
        now_ms: i64,
    ) -> Result<PackedEntry> {
        let (entry, _guard) =
            self.append_object_deferred_pinned(plain_size, reader, pack_target_bytes, now_ms)?;
        Ok(entry)
    }

    /// Appends one `TM2B` object into the active pack and returns a [`PackPinGuard`] acquired
    /// before releasing `active_lock`. Holding the guard prevents `seal_*` and `flush_sealed_packs`
    /// from sealing or uploading the pack until the caller commits `version_extents` in SQLite.
    pub fn append_object_deferred_pinned<R: Read>(
        &self,
        plain_size: u64,
        reader: &mut R,
        pack_target_bytes: u64,
        now_ms: i64,
    ) -> Result<(PackedEntry, PackPinGuard)> {
        let cipher_len = tm_core::tm2b_cipher_size(plain_size);
        let obj_id = generate_obj_id()?;

        let mut active_guard = self
            .active_lock
            .lock()
            .map_err(|_| TmError::Internal("pack manager mutex poisoned".into()))?;

        // Rotate active pack if adding this object would exceed `pack_target_bytes`.
        let mut pack = match *active_guard {
            Some(bid) => match self.db.get_pending_pack(bid)? {
                Some(p) if !p.sealed && p.local_path.exists() => Some(p),
                _ => None,
            },
            None => None,
        };

        if let Some(ref current) = pack
            && current.entry_count > 0
            && pack_target_bytes > 0
            && current.bytes_written.saturating_add(cipher_len) > pack_target_bytes
        {
            self.db.seal_pending_pack(current.blob_id)?;
            *active_guard = None;
            pack = None;
        }

        let (mut pending, mut blob) = match pack {
            Some(p) => {
                let b = self
                    .db
                    .get_blob(p.blob_id)?
                    .ok_or_else(|| TmError::Database(format!("missing blob row for pending pack {}", p.blob_id)))?;
                (p, b)
            }
            None => {
                let blob_id = BlobId::new();
                let local_path = self.packs_dir.join(format!("{PACK_FILE_PREFIX}{blob_id}.bin"));
                let p = PendingPack {
                    blob_id,
                    local_path,
                    bytes_written: 0,
                    entry_count: 0,
                    sealed: false,
                    created_at: now_ms,
                    last_append_at: now_ms,
                };
                let b = Blob {
                    blob_id,
                    kind: BlobKind::Pack,
                    tg_msg_id: 0,
                    tg_file_id: 0,
                    tg_access_hash: 0,
                    tg_dc_id: 0,
                    tg_file_ref: Vec::new(),
                    cipher_size: 0,
                    created_at: now_ms,
                };
                self.db.upsert_blob(&b)?;
                self.db.upsert_pending_pack(&p)?;
                *active_guard = Some(blob_id);
                (p, b)
            }
        };

        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&pending.local_path)?;
        let blob_offset = file.seek(SeekFrom::End(0))?;

        let write_res: Result<u64> = (|| {
            encrypt_stream(&self.keys, obj_id, plain_size, reader, &mut file)?;
            file.flush()?;
            let new_size = file.seek(SeekFrom::End(0))?;
            let actual_cipher_len = new_size.saturating_sub(blob_offset);
            if actual_cipher_len != cipher_len {
                return Err(TmError::InvalidFormat(format!(
                    "pack append size mismatch: expected {cipher_len}, wrote {actual_cipher_len}"
                )));
            }
            Ok(new_size)
        })();

        let new_size = match write_res {
            Ok(sz) => sz,
            Err(err) => {
                let _ = file.set_len(blob_offset);
                let _ = file.sync_all();
                if pending.entry_count == 0 && blob_offset == 0 {
                    drop(file);
                    let _ = fs::remove_file(&pending.local_path);
                    let _ = self.db.delete_pending_pack(pending.blob_id);
                    *active_guard = None;
                }
                return Err(err);
            }
        };
        let actual_cipher_len = new_size.saturating_sub(blob_offset);

        pending.bytes_written = new_size;
        pending.entry_count = pending.entry_count.saturating_add(1);
        pending.last_append_at = now_ms;
        blob.cipher_size = new_size;

        self.db.upsert_blob(&blob)?;
        self.db.upsert_pending_pack(&pending)?;

        // Acquire the pin BEFORE dropping `active_guard` so no concurrent `seal_*` or
        // `flush_sealed_packs` can slip into the window between append and `upsert_file_version`.
        let pin = self.pin_pack(blob.blob_id);

        Ok((
            PackedEntry {
                blob,
                blob_offset,
                cipher_len: actual_cipher_len,
                plain_len: plain_size,
            },
            pin,
        ))
    }

    /// Seals the currently active pack if it has reached `pack_target_bytes` (skipped if pinned).
    pub fn maybe_seal_active(&self, pack_target_bytes: u64) -> Result<bool> {
        if pack_target_bytes == 0 {
            return Ok(false);
        }
        let mut active_guard = self
            .active_lock
            .lock()
            .map_err(|_| TmError::Internal("pack manager mutex poisoned".into()))?;
        let Some(bid) = *active_guard else {
            return Ok(false);
        };
        if self.is_pack_pinned(bid) {
            return Ok(false);
        }
        let Some(pack) = self.db.get_pending_pack(bid)? else {
            *active_guard = None;
            return Ok(false);
        };
        if pack.entry_count > 0 && pack.bytes_written >= pack_target_bytes {
            self.db.seal_pending_pack(bid)?;
            *active_guard = None;
            return Ok(true);
        }
        Ok(false)
    }

    /// Seals the currently active pack if it has been idle for at least `idle_secs` (skipped if pinned).
    pub fn seal_if_idle(&self, idle_secs: u64, now_ms: i64) -> Result<Option<PendingPack>> {
        let mut active_guard = self
            .active_lock
            .lock()
            .map_err(|_| TmError::Internal("pack manager mutex poisoned".into()))?;
        let Some(bid) = *active_guard else {
            return Ok(None);
        };
        if self.is_pack_pinned(bid) {
            return Ok(None);
        }
        let Some(mut pack) = self.db.get_pending_pack(bid)? else {
            *active_guard = None;
            return Ok(None);
        };
        if pack.entry_count == 0 {
            return Ok(None);
        }
        let idle_ms = (idle_secs as i64).saturating_mul(1_000);
        if now_ms.saturating_sub(pack.last_append_at) >= idle_ms {
            self.db.seal_pending_pack(bid)?;
            pack.sealed = true;
            *active_guard = None;
            return Ok(Some(pack));
        }
        Ok(None)
    }

    /// Forces sealing of the active pack (used on shutdown or explicit flush; skipped if pinned).
    pub fn seal_active(&self) -> Result<Option<PendingPack>> {
        let mut active_guard = self
            .active_lock
            .lock()
            .map_err(|_| TmError::Internal("pack manager mutex poisoned".into()))?;
        let Some(bid) = *active_guard else {
            return Ok(None);
        };
        if self.is_pack_pinned(bid) {
            return Ok(None);
        }
        active_guard.take();
        let Some(mut pack) = self.db.get_pending_pack(bid)? else {
            return Ok(None);
        };
        if !pack.sealed {
            self.db.seal_pending_pack(bid)?;
            pack.sealed = true;
        }
        Ok(Some(pack))
    }

    /// Recovers leftover staging packs after a crash/restart or `data_dir` relocation by rewriting
    /// `local_path` into `self.packs_dir/<filename>`, sealing non-empty local packs so the uploader
    /// flushes them promptly, and discarding empty/missing packs.
    pub fn recover_pending_packs(&self, now_ms: i64) -> Result<usize> {
        let pending = self.db.list_pending_packs()?;
        let mut recovered = 0usize;
        for mut pack in pending {
            let file_name = pack
                .local_path
                .file_name()
                .map(|n| n.to_os_string())
                .unwrap_or_else(|| {
                    std::ffi::OsString::from(format!("{PACK_FILE_PREFIX}{}.bin", pack.blob_id))
                });
            let expected_path = self.packs_dir.join(file_name);
            let mut path_rewritten = false;
            if pack.local_path != expected_path && expected_path.exists() {
                pack.local_path = expected_path;
                path_rewritten = true;
            }

            if pack.local_path.exists() {
                let len = fs::metadata(&pack.local_path)?.len();
                if len == 0 || pack.entry_count == 0 {
                    let _ = fs::remove_file(&pack.local_path);
                    self.db.delete_pending_pack(pack.blob_id)?;
                    continue;
                }
                if path_rewritten || !pack.sealed || pack.bytes_written != len {
                    pack.bytes_written = len;
                    pack.sealed = true;
                    pack.last_append_at = now_ms;
                    self.db.upsert_pending_pack(&pack)?;
                    if let Some(mut blob) = self.db.get_blob(pack.blob_id)? {
                        blob.cipher_size = len;
                        self.db.upsert_blob(&blob)?;
                    }
                    recovered += 1;
                }
            } else {
                warn!(blob_id = %pack.blob_id, path = %pack.local_path.display(), "quarantining missing pending pack row");
                let _ = self.db.delete_pending_pack(pack.blob_id);
            }
        }
        Ok(recovered)
    }

    /// Uploads every sealed, unpinned pending pack to the Primary Telegram channel, atomically commits
    /// its coordinates & removes the `pending_packs` row, and deletes the local `.bin` file.
    pub async fn flush_sealed_packs(
        &self,
        tg_pool: &TgPool,
        primary_channel: ChannelRef,
        threads: u32,
    ) -> Result<Vec<Blob>> {
        let _flush_guard = self.flush_lock.lock().await;
        let _inflight = InflightGuard::acquire(&self.inflight_uploads);
        let Some((_, transport)) = tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };

        let pending = self.db.list_pending_packs()?;
        let mut uploaded = Vec::new();

        for mut pack in pending {
            if !pack.sealed || self.is_pack_pinned(pack.blob_id) {
                continue;
            }
            if !pack.local_path.exists() {
                let fallback_name = pack
                    .local_path
                    .file_name()
                    .map(|n| n.to_os_string())
                    .unwrap_or_else(|| {
                        std::ffi::OsString::from(format!("{PACK_FILE_PREFIX}{}.bin", pack.blob_id))
                    });
                let fallback_path = self.packs_dir.join(fallback_name);
                if fallback_path.exists() {
                    pack.local_path = fallback_path;
                    let _ = self.db.upsert_pending_pack(&pack);
                } else {
                    warn!(blob_id = %pack.blob_id, path = %pack.local_path.display(), "quarantining missing sealed pack file");
                    let _ = self.db.delete_pending_pack(pack.blob_id);
                    continue;
                }
            }
            let meta_path = pack.local_path.clone();
            let total_size = tokio::task::spawn_blocking(move || fs::metadata(&meta_path).map(|m| m.len()))
                .await
                .map_err(|e| TmError::Internal(format!("pack stat task failed: {e}")))??;
            if total_size == 0 || pack.entry_count == 0 {
                let _ = tokio::fs::remove_file(&pack.local_path).await;
                self.db.delete_pending_pack(pack.blob_id)?;
                continue;
            }

            let file_name = format!("{PACK_FILE_PREFIX}{}.bin", pack.blob_id);
            let mut req = UploadRequest::new(file_name.clone(), "tm2-pack", total_size);
            req.threads = threads;

            let file = tokio::fs::File::open(&pack.local_path).await?;
            let doc = transport
                .upload_blob(primary_channel, req, Box::new(file))
                .await?;

            let committed = self.db.commit_uploaded_pack(
                pack.blob_id,
                doc.msg_id,
                doc.file_id,
                doc.access_hash,
                doc.dc_id,
                &doc.file_ref,
                doc.size,
            )?;
            let remove_path = pack.local_path.clone();
            if let Err(err) = tokio::task::spawn_blocking(move || fs::remove_file(&remove_path))
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))
                .and_then(|r| r)
            {
                warn!(path = %pack.local_path.display(), error = %err, "failed to remove uploaded pack file; stale GC will retry");
            }

            info!(blob_id = %pack.blob_id, msg_id = doc.msg_id, bytes = doc.size, "uploaded pack blob");
            self.activity.record(
                ActivityKind::Upload,
                format!("Uploaded pack {file_name}"),
                Some(format!("{} bytes ({} entries)", doc.size, pack.entry_count)),
                None,
            );
            uploaded.push(committed);
        }

        Ok(uploaded)
    }

    /// Finds `pack-*` files under `<data_dir>/packs/` not tracked by `pending_packs`,
    /// comparing strictly by lowercased filename inside `self.packs_dir`.
    pub fn find_stale_pack_files(&self) -> Result<Vec<(PathBuf, u64)>> {
        let tracked: std::collections::HashSet<String> = self
            .db
            .list_pending_packs()?
            .into_iter()
            .filter_map(|p| {
                p.local_path
                    .file_name()
                    .map(|n| n.to_string_lossy().to_lowercase())
            })
            .collect();
        let mut stale = Vec::new();
        if !self.packs_dir.exists() {
            return Ok(stale);
        }
        for entry in fs::read_dir(&self.packs_dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let lower = name.to_lowercase();
            if name.starts_with(PACK_FILE_PREFIX)
                && !name.starts_with(COMPACT_TEMP_PREFIX)
                && !tracked.contains(&lower)
            {
                let len = entry.metadata()?.len();
                stale.push((path, len));
            }
        }
        Ok(stale)
    }
}

/// Compacts uploaded pack blobs whose dead ratio meets or exceeds `dead_ratio_threshold`.
pub struct PackCompactor {
    db: Arc<Database>,
    tg_pool: Arc<TgPool>,
    reader: Arc<VaultReader>,
    mirror: Arc<MirrorWorker>,
    packs_dir: PathBuf,
    activity: Arc<ActivityLog>,
    inflight_uploads: Arc<AtomicUsize>,
}

impl PackCompactor {
    pub fn new(
        db: Arc<Database>,
        tg_pool: Arc<TgPool>,
        reader: Arc<VaultReader>,
        mirror: Arc<MirrorWorker>,
        packs_dir: PathBuf,
        activity: Arc<ActivityLog>,
        inflight_uploads: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            db,
            tg_pool,
            reader,
            mirror,
            packs_dir,
            activity,
            inflight_uploads,
        }
    }

    /// Compacts all uploaded packs with `dead_ratio >= threshold` (or `vault_settings.compact_dead_ratio`),
    /// mirrors new packs before queueing old deletes, emits `SyncOp::RelocatePackExtents`, and
    /// queues dead packs for deletion once mirrors hold the replacement pack.
    pub async fn compact(&self, threshold_override: Option<f64>, threads: u32) -> Result<CompactReport> {
        let _inflight = InflightGuard::acquire(&self.inflight_uploads);
        let started = Instant::now();
        let settings = self.db.load_vault_settings()?;
        let threshold = threshold_override.unwrap_or(settings.compact_dead_ratio);
        let Some((_, primary)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let primary_ch = self
            .db
            .get_primary_account()?
            .map(|a| tm_tg::ChannelRef::new(a.channel_id, a.channel_access_hash))
            .ok_or_else(|| TmError::Configuration("primary account channel not configured".into()))?;

        let all_packs = self.db.list_pack_accounting(0.0)?;
        let packs_scanned = all_packs.len() as u64;
        let mut packs_compacted = 0u64;
        let mut dead_bytes_reclaimed = 0u64;
        let mut new_packs_created = 0u64;
        let mut all_mirrored_ok = true;

        for acc in all_packs {
            if acc.dead_ratio < threshold || acc.dead_bytes == 0 {
                continue;
            }
            let old_blob = acc.blob;
            let extents = self.db.list_extents_for_blob(old_blob.blob_id)?;
            if extents.is_empty() {
                dead_bytes_reclaimed = dead_bytes_reclaimed.saturating_add(old_blob.cipher_size);
                packs_compacted += 1;
                continue;
            }

            // Deduplicate by (old_blob_offset, cipher_len) so deduped extents share one copy.
            let mut unique: BTreeMap<u64, u64> = BTreeMap::new();
            for ext in extents {
                unique.entry(ext.blob_offset).or_insert(ext.cipher_len);
            }

            let new_blob_id = BlobId::new();
            let tmp_path = self.packs_dir.join(format!("{COMPACT_TEMP_PREFIX}{new_blob_id}.bin"));
            let mut moves = Vec::with_capacity(unique.len());
            let mut relocations = Vec::with_capacity(unique.len());
            let mut new_offset = 0u64;

            let tmp_create = tmp_path.clone();
            let mut out = tokio::task::spawn_blocking(move || File::create(&tmp_create))
                .await
                .map_err(|e| TmError::Internal(format!("compact file create failed: {e}")))??;

            let write_res: Result<File> = async {
                for (old_offset, cipher_len) in &unique {
                    let cipher = self
                        .reader
                        .read_blob_cipher_slice(&old_blob, *old_offset, *cipher_len)
                        .await?;
                    if cipher.len() >= TM2B_HEADER_SIZE {
                        let _ = Tm2bHeader::decode(&cipher[..TM2B_HEADER_SIZE])?;
                    }
                    let actual_len = cipher.len() as u64;
                    out = tokio::task::spawn_blocking(move || -> std::result::Result<File, TmError> {
                        out.write_all(&cipher)?;
                        Ok(out)
                    })
                    .await
                    .map_err(|e| TmError::Internal(format!("compact write failed: {e}")))??;
                    moves.push(tm_db::PackCompactionMove {
                        old_blob_offset: *old_offset,
                        new_blob_offset: new_offset,
                        new_cipher_len: actual_len,
                    });
                    relocations.push(PackRelocation {
                        old_blob_offset: *old_offset,
                        new_blob_offset: new_offset,
                        new_cipher_len: actual_len,
                    });
                    new_offset = new_offset.saturating_add(actual_len);
                }
                out = tokio::task::spawn_blocking(move || -> std::result::Result<File, TmError> {
                    out.flush()?;
                    Ok(out)
                })
                .await
                .map_err(|e| TmError::Internal(format!("compact flush failed: {e}")))??;
                Ok(out)
            }
            .await;

            match write_res {
                Ok(f) => drop(f),
                Err(err) => {
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return Err(err);
                }
            }

            let file_name = format!("{PACK_FILE_PREFIX}{new_blob_id}.bin");
            let mut req = UploadRequest::new(file_name.clone(), "tm2-pack-compact", new_offset);
            req.threads = threads;
            req.transfer_id = Some(format!("compact-{new_blob_id}"));
            let _ = TransferDirection::Compact;

            let file = tokio::fs::File::open(&tmp_path).await?;
            let upload_res = primary.upload_blob(primary_ch, req, Box::new(file)).await;
            let _ = tokio::fs::remove_file(&tmp_path).await;
            let doc = upload_res?;

            let now_ms = unix_now_ms();
            let new_blob = Blob {
                blob_id: new_blob_id,
                kind: BlobKind::Pack,
                tg_msg_id: doc.msg_id,
                tg_file_id: doc.file_id,
                tg_access_hash: doc.access_hash,
                tg_dc_id: doc.dc_id,
                tg_file_ref: doc.file_ref,
                cipher_size: doc.size,
                created_at: now_ms,
            };

            let reloc_op = SyncOp::RelocatePackExtents {
                old_blob_id: old_blob.blob_id,
                new_blob: new_blob.clone(),
                relocations,
            };
            self.db.relocate_pack_extents_with_op(
                old_blob.blob_id,
                &new_blob,
                &moves,
                Some((&reloc_op, now_ms)),
            )?;

            // Mirror `new_blob` to enabled Backup channels before queueing `old_blob` deletes.
            let mirrored = self.mirror.mirror_single_blob(&new_blob).await.unwrap_or(false);
            if !mirrored {
                all_mirrored_ok = false;
                warn!(
                    old_blob_id = %old_blob.blob_id,
                    new_blob_id = %new_blob.blob_id,
                    "deferring old pack deletion until replacement pack finishes mirroring"
                );
            }

            packs_compacted += 1;
            new_packs_created += 1;
            dead_bytes_reclaimed = dead_bytes_reclaimed.saturating_add(acc.dead_bytes);
        }

        if packs_compacted > 0 && all_mirrored_ok {
            let _ = self.db.purge_orphan_blobs_and_enqueue_deletes(unix_now_ms())?;
            self.activity.record(
                ActivityKind::Maintenance,
                format!("Compacted {packs_compacted} pack(s)"),
                Some(format!("Reclaimed {dead_bytes_reclaimed} dead bytes")),
                None,
            );
        }

        Ok(CompactReport {
            packs_scanned,
            packs_compacted,
            dead_bytes_reclaimed,
            new_packs_created,
            duration_ms: started.elapsed().as_millis() as u64,
            completed_at: unix_now_ms(),
        })
    }
}
