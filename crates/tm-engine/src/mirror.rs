//! Multi-Account Backup Mirroring worker (cross-account safe server-side forward + ciphertext relay + Promote).

use std::collections::HashMap;
use std::io::{self, Cursor};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tm_core::{
    AccountId, AccountMirrorEntry, AccountRecord, AccountRole, ActivityKind, Blob, BlobKind,
    BlobReplica, DEFAULT_MIRROR_BATCH_SIZE, MirrorStatus, PACK_FILE_PREFIX, Result,
    TG_GET_FILE_CHUNK_SIZE, TmError,
};
use tm_db::{Database, PromotionReport};
use tm_tg::{ChannelRef, DocLocator, TgPool, TgTransport, UploadRequest, UploadedDoc};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::activity::ActivityLog;
use crate::time_util::unix_now_ms;

const FORWARD_CHANNEL_CACHE_TTL: Duration = Duration::from_secs(60);
const INLINE_RELAY_MAX_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Default)]
struct MirrorFailureState {
    failed_blobs: u64,
    last_error: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct CachedForwardChannel {
    channel: Option<ChannelRef>,
    resolved_at: Instant,
}

/// Bounded streaming `AsyncRead` relaying ciphertext chunks from Primary to Backup
/// without buffering multi-hundred-MiB blobs in RAM.
struct TgDownloadAsyncReader {
    rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    cur: Vec<u8>,
    pos: usize,
    done: bool,
}

impl TgDownloadAsyncReader {
    fn spawn(
        transport: Arc<dyn TgTransport>,
        channel: ChannelRef,
        loc: DocLocator,
        total_size: u64,
    ) -> Self {
        let (tx, rx) = mpsc::channel::<io::Result<Vec<u8>>>(4);
        tokio::spawn(async move {
            let mut offset = 0u64;
            while offset < total_size {
                let take = ((total_size - offset) as usize).min(TG_GET_FILE_CHUNK_SIZE);
                match transport.download_chunk(channel, &loc, offset, take).await {
                    Ok(chunk) if chunk.is_empty() => {
                        let _ = tx
                            .send(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                format!(
                                    "short mirror download: expected {total_size} bytes, got {offset}"
                                ),
                            )))
                            .await;
                        return;
                    }
                    Ok(chunk) => {
                        offset = offset.saturating_add(chunk.len() as u64);
                        if tx.send(Ok(chunk)).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(io::Error::other(err.to_string()))).await;
                        return;
                    }
                }
            }
        });
        Self {
            rx,
            cur: Vec::new(),
            pos: 0,
            done: false,
        }
    }
}

impl AsyncRead for TgDownloadAsyncReader {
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

/// Summary of promoting a backup account to primary (surfacing any unmirrored blob count).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromoteOutcome {
    pub report: PromotionReport,
    pub pending_blobs_before_promote: u64,
}

/// Replicates uploaded blobs and `.tm2db` snapshots from the Primary channel to every enabled
/// Backup account's private channel:
/// 1. Resolves Primary's own `access_hash` for `backup.channel_id` via `primary_transport.list_channels()`;
///    if Primary is a member with `can_post`, uses server-side `forwardMessages(drop_author = true)`
///    AND refreshes destination coordinates via `backup_transport.refresh_doc_meta(...)`.
/// 2. Otherwise (isolated private channels), seamlessly relays ciphertext from Primary (or local
///    staged pack) directly into `backup_transport.upload_blob(...)`.
pub struct MirrorWorker {
    db: Arc<Database>,
    tg_pool: Arc<TgPool>,
    activity: Arc<ActivityLog>,
    failures: Mutex<HashMap<AccountId, MirrorFailureState>>,
    forward_channel_cache: Mutex<HashMap<(AccountId, i64), CachedForwardChannel>>,
}

impl MirrorWorker {
    pub fn new(db: Arc<Database>, tg_pool: Arc<TgPool>, activity: Arc<ActivityLog>) -> Self {
        Self {
            db,
            tg_pool,
            activity,
            failures: Mutex::new(HashMap::new()),
            forward_channel_cache: Mutex::new(HashMap::new()),
        }
    }

    fn set_failure(&self, account_id: AccountId, failed_blobs: u64, last_error: Option<String>) {
        if let Ok(mut g) = self.failures.lock() {
            if failed_blobs == 0 && last_error.is_none() {
                g.remove(&account_id);
            } else {
                g.insert(
                    account_id,
                    MirrorFailureState {
                        failed_blobs,
                        last_error,
                    },
                );
            }
        }
    }

    /// Resolves Primary's own `ChannelRef` for `backup_channel_id` via `primary_transport.list_channels()`.
    /// NEVER uses `backup.channel_access_hash` on `primary_transport` (which always fails with
    /// `CHANNEL_INVALID` across distinct Telegram accounts).
    async fn resolve_primary_forward_channel(
        &self,
        primary_id: AccountId,
        primary_transport: &Arc<dyn TgTransport>,
        backup_channel_id: i64,
    ) -> Option<ChannelRef> {
        let cache_key = (primary_id, backup_channel_id);
        if let Ok(g) = self.forward_channel_cache.lock()
            && let Some(entry) = g.get(&cache_key)
            && entry.resolved_at.elapsed() < FORWARD_CHANNEL_CACHE_TTL
        {
            return entry.channel;
        }

        match primary_transport.list_channels().await {
            Ok(channels) => {
                let found = channels
                    .into_iter()
                    .find(|c| c.channel_id == backup_channel_id && c.can_post)
                    .map(|c| c.as_ref());
                if let Ok(mut g) = self.forward_channel_cache.lock() {
                    g.insert(
                        cache_key,
                        CachedForwardChannel {
                            channel: found,
                            resolved_at: Instant::now(),
                        },
                    );
                }
                found
            }
            Err(err) => {
                warn!(
                    primary_id = %primary_id,
                    backup_channel_id,
                    error = %err,
                    "failed to list primary channels for mirror forwarding; falling back to relay"
                );
                None
            }
        }
    }

    fn invalidate_forward_channel_cache(&self, primary_id: AccountId, backup_channel_id: i64) {
        if let Ok(mut g) = self.forward_channel_cache.lock() {
            g.remove(&(primary_id, backup_channel_id));
        }
    }

    fn upload_threads(&self) -> u32 {
        self.db
            .load_local_config()
            .ok()
            .flatten()
            .map(|c| c.upload_threads)
            .unwrap_or(tm_core::DEFAULT_UPLOAD_THREADS)
    }

    fn save_replica_doc(
        &self,
        backup: &AccountRecord,
        blob: &Blob,
        doc: &UploadedDoc,
    ) -> Result<()> {
        let replica = BlobReplica {
            account_id: backup.account_id,
            blob_id: blob.blob_id,
            replica_msg_id: doc.msg_id,
            tg_file_id: doc.file_id,
            tg_access_hash: doc.access_hash,
            tg_dc_id: doc.dc_id,
            tg_file_ref: doc.file_ref.clone(),
        };
        self.db
            .upsert_blob_replica_with_channel(&replica, backup.channel_id)
    }

    /// Relays ciphertext from local pending pack (if still present) or Primary Telegram channel
    /// directly into `backup_transport.upload_blob(backup_ch, ...)`, producing Backup-scoped coordinates.
    #[allow(clippy::too_many_arguments)]
    async fn relay_blob_to_backup(
        &self,
        primary_ch: ChannelRef,
        primary_transport: &Arc<dyn TgTransport>,
        backup_ch: ChannelRef,
        backup_transport: &Arc<dyn TgTransport>,
        blob: &Blob,
        threads: u32,
    ) -> Result<UploadedDoc> {
        let (file_name, caption) = match blob.kind {
            BlobKind::Pack => (format!("{PACK_FILE_PREFIX}{}.bin", blob.blob_id), "tm2-pack"),
            BlobKind::Part => (format!("part-{}.bin", blob.blob_id), "tm2-part"),
        };

        // Prefer local pending pack on disk if it somehow still exists.
        if let Some(pending) = self.db.get_pending_pack(blob.blob_id)?
            && pending.local_path.exists()
        {
            let path = pending.local_path.clone();
            let size = tokio::task::spawn_blocking(move || std::fs::metadata(&path).map(|m| m.len()))
                .await
                .map_err(|e| TmError::Internal(format!("mirror stat task failed: {e}")))??;
            let file = tokio::fs::File::open(&pending.local_path).await?;
            let mut req = UploadRequest::new(file_name, caption, size);
            req.threads = threads;
            return backup_transport
                .upload_blob(backup_ch, req, Box::new(file))
                .await;
        }

        let loc = DocLocator {
            msg_id: blob.tg_msg_id,
            file_id: blob.tg_file_id,
            access_hash: blob.tg_access_hash,
            file_ref: blob.tg_file_ref.clone(),
            dc_id: blob.tg_dc_id,
        };

        if blob.cipher_size <= INLINE_RELAY_MAX_BYTES {
            let bytes = primary_transport.download_full(primary_ch, &loc).await?;
            let mut req = UploadRequest::new(file_name, caption, bytes.len() as u64);
            req.threads = threads;
            backup_transport
                .upload_blob(backup_ch, req, Box::new(Cursor::new(bytes)))
                .await
        } else {
            let reader = TgDownloadAsyncReader::spawn(
                Arc::clone(primary_transport),
                primary_ch,
                loc,
                blob.cipher_size,
            );
            let mut req = UploadRequest::new(file_name, caption, blob.cipher_size);
            req.threads = threads;
            backup_transport
                .upload_blob(backup_ch, req, Box::new(reader))
                .await
        }
    }

    /// Mirrors a chunk of blobs to a single backup account, using server-side forward + Backup
    /// `refresh_doc_meta` when Primary can post to `backup.channel_id`, and seamlessly falling
    /// back to download-from-Primary + `backup_transport.upload_blob` for isolated private channels.
    #[allow(clippy::too_many_arguments)]
    async fn mirror_chunk_to_backup(
        &self,
        primary_id: AccountId,
        primary_ch: ChannelRef,
        primary_transport: &Arc<dyn TgTransport>,
        backup: &AccountRecord,
        backup_transport: &Arc<dyn TgTransport>,
        chunk: &[Blob],
        threads: u32,
    ) -> Result<(u64, u64, Option<String>)> {
        let backup_ch = ChannelRef::new(backup.channel_id, backup.channel_access_hash);
        let mut replicated = 0u64;
        let mut failed = 0u64;
        let mut last_err: Option<String> = None;

        let mut remaining_for_relay: Vec<&Blob> = Vec::new();

        if let Some(primary_dst_ch) = self
            .resolve_primary_forward_channel(primary_id, primary_transport, backup.channel_id)
            .await
        {
            let msg_ids: Vec<i64> = chunk.iter().map(|b| b.tg_msg_id).collect();
            match primary_transport
                .forward_copy_batch(primary_ch, primary_dst_ch, &msg_ids)
                .await
            {
                Ok(forwarded) => {
                    for blob in chunk {
                        if let Some(fwd_doc) = forwarded.get(&blob.tg_msg_id) {
                            // Refresh destination metadata via Backup transport so `file_id`,
                            // `access_hash`, `dc_id`, and `file_ref` are bound to Backup's session.
                            match backup_transport
                                .refresh_doc_meta(backup_ch, fwd_doc.msg_id)
                                .await
                            {
                                Ok(refreshed) => {
                                    self.save_replica_doc(backup, blob, &refreshed)?;
                                    replicated += 1;
                                }
                                Err(err) => {
                                    warn!(
                                        backup_id = %backup.account_id,
                                        blob_id = %blob.blob_id,
                                        replica_msg_id = fwd_doc.msg_id,
                                        error = %err,
                                        "backup refresh_doc_meta after forward failed; falling back to direct upload"
                                    );
                                    remaining_for_relay.push(blob);
                                }
                            }
                        } else {
                            remaining_for_relay.push(blob);
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        backup_id = %backup.account_id,
                        error = %err,
                        "server-side mirror forward failed; evicting channel cache and falling back to ciphertext relay"
                    );
                    self.invalidate_forward_channel_cache(primary_id, backup.channel_id);
                    remaining_for_relay.extend(chunk.iter());
                }
            }
        } else {
            remaining_for_relay.extend(chunk.iter());
        }

        for blob in remaining_for_relay {
            match self
                .relay_blob_to_backup(
                    primary_ch,
                    primary_transport,
                    backup_ch,
                    backup_transport,
                    blob,
                    threads,
                )
                .await
            {
                Ok(doc) => {
                    self.save_replica_doc(backup, blob, &doc)?;
                    replicated += 1;
                }
                Err(err) => {
                    failed += 1;
                    last_err = Some(err.to_string());
                    warn!(
                        backup_id = %backup.account_id,
                        blob_id = %blob.blob_id,
                        error = %err,
                        "cross-account ciphertext relay failed"
                    );
                }
            }
        }

        Ok((replicated, failed, last_err))
    }

    /// Mirrors a single newly uploaded blob (e.g. a compacted pack) to all enabled Backup channels.
    /// Returns `true` only if every enabled Backup account now holds a verified replica.
    pub async fn mirror_single_blob(&self, blob: &Blob) -> Result<bool> {
        let backups: Vec<_> = self
            .db
            .list_accounts()?
            .into_iter()
            .filter(|a| a.role == AccountRole::Backup && a.enabled)
            .collect();
        if backups.is_empty() {
            return Ok(true);
        }
        let Some((primary_id, primary_transport)) = self.tg_pool.primary() else {
            return Ok(false);
        };
        let Some(primary_acc) = self.db.get_account(primary_id)? else {
            return Ok(false);
        };
        let primary_ch = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);
        let threads = self.upload_threads();

        let mut all_ok = true;
        for backup in backups {
            if backup.channel_id == 0 {
                all_ok = false;
                self.set_failure(
                    backup.account_id,
                    1,
                    Some("backup channel is not configured".to_string()),
                );
                continue;
            }
            let Some(backup_transport) = self.tg_pool.get(backup.account_id) else {
                all_ok = false;
                self.set_failure(
                    backup.account_id,
                    1,
                    Some(format!("backup account '{}' is not connected", backup.label)),
                );
                continue;
            };

            let (replicated, failed, last_err) = self
                .mirror_chunk_to_backup(
                    primary_id,
                    primary_ch,
                    &primary_transport,
                    &backup,
                    &backup_transport,
                    std::slice::from_ref(blob),
                    threads,
                )
                .await?;
            if failed > 0 || replicated == 0 {
                all_ok = false;
                self.set_failure(
                    backup.account_id,
                    failed.max(1),
                    last_err.or_else(|| Some(format!("failed to mirror blob {}", blob.blob_id))),
                );
            } else {
                self.set_failure(backup.account_id, 0, None);
            }
        }
        Ok(all_ok)
    }

    /// Replicates all missing live blobs to every enabled Backup account in batches of 50.
    /// Returns the total number of new `blob_replicas` committed.
    pub async fn sync_all_mirrors(&self) -> Result<u64> {
        let Some((primary_id, primary_transport)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let primary_acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        let primary_ch = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);
        let threads = self.upload_threads();

        let accounts = self.db.list_accounts()?;
        let mut total_replicated = 0u64;

        for backup in accounts {
            if backup.role != AccountRole::Backup || !backup.enabled {
                continue;
            }
            if backup.channel_id == 0 {
                continue;
            }
            let missing = self.db.find_missing_replicas(backup.account_id, 500)?;
            if missing.is_empty() {
                continue;
            }
            let Some(backup_transport) = self.tg_pool.get(backup.account_id) else {
                let err_msg = format!("backup account '{}' is not connected", backup.label);
                self.set_failure(backup.account_id, missing.len() as u64, Some(err_msg));
                continue;
            };

            let mut replicated_for_acc = 0u64;
            let mut failed_for_acc = 0u64;
            let mut last_err_for_acc: Option<String> = None;
            for chunk in missing.chunks(DEFAULT_MIRROR_BATCH_SIZE) {
                let (rep, fail, err) = self
                    .mirror_chunk_to_backup(
                        primary_id,
                        primary_ch,
                        &primary_transport,
                        &backup,
                        &backup_transport,
                        chunk,
                        threads,
                    )
                    .await?;
                replicated_for_acc += rep;
                failed_for_acc += fail;
                if let Some(e) = err {
                    last_err_for_acc = Some(e);
                    if rep == 0 {
                        self.activity.record(
                            ActivityKind::Error,
                            format!("Mirror failed for {}", backup.label),
                            last_err_for_acc.clone(),
                            None,
                        );
                        break;
                    }
                }
            }
            self.set_failure(backup.account_id, failed_for_acc, last_err_for_acc);

            if replicated_for_acc > 0 {
                let _ = self.db.set_local_kv(
                    &format!("mirror.last_at.{}", backup.account_id),
                    &unix_now_ms().to_string(),
                );
                total_replicated += replicated_for_acc;
                info!(backup_id = %backup.account_id, count = replicated_for_acc, "mirrored blobs to backup");
                self.activity.record(
                    ActivityKind::Mirror,
                    format!("Mirrored {replicated_for_acc} blob(s) to {}", backup.label),
                    None,
                    None,
                );
            }
        }

        Ok(total_replicated)
    }

    /// Mirrors a `.tm2db` snapshot message ID to all enabled Backup channels, using server-side
    /// forward when Primary can post to the Backup channel and seamlessly falling back to
    /// downloading from Primary + uploading via Backup transport for isolated private channels.
    pub async fn mirror_snapshot_msg(&self, snapshot_msg_id: i64) -> Result<u64> {
        let Some((primary_id, primary_transport)) = self.tg_pool.primary() else {
            return Err(TmError::AuthRequired("no primary Telegram account connected".into()));
        };
        let primary_acc = self
            .db
            .get_account(primary_id)?
            .ok_or_else(|| TmError::Configuration("primary account record missing".into()))?;
        let primary_ch = ChannelRef::new(primary_acc.channel_id, primary_acc.channel_access_hash);
        let threads = self.upload_threads().min(2);

        let mut cached_snapshot: Option<(UploadedDoc, Vec<u8>)> = None;
        let mut forwarded_count = 0u64;

        for backup in self.db.list_accounts()? {
            if backup.role != AccountRole::Backup || !backup.enabled || backup.channel_id == 0 {
                continue;
            }
            let backup_ch = ChannelRef::new(backup.channel_id, backup.channel_access_hash);

            let mut mirrored = false;
            if let Some(primary_dst_ch) = self
                .resolve_primary_forward_channel(primary_id, &primary_transport, backup.channel_id)
                .await
            {
                match primary_transport
                    .forward_copy_batch(primary_ch, primary_dst_ch, &[snapshot_msg_id])
                    .await
                {
                    Ok(forwarded) if forwarded.contains_key(&snapshot_msg_id) => {
                        forwarded_count += 1;
                        mirrored = true;
                    }
                    Ok(_) => {
                        warn!(
                            backup_id = %backup.account_id,
                            msg_id = snapshot_msg_id,
                            "snapshot forward omitted msg_id; falling back to direct upload"
                        );
                    }
                    Err(err) => {
                        warn!(
                            backup_id = %backup.account_id,
                            msg_id = snapshot_msg_id,
                            error = %err,
                            "snapshot forward failed; falling back to direct upload"
                        );
                        self.invalidate_forward_channel_cache(primary_id, backup.channel_id);
                    }
                }
            }
            if mirrored {
                continue;
            }

            let Some(backup_transport) = self.tg_pool.get(backup.account_id) else {
                self.set_failure(
                    backup.account_id,
                    1,
                    Some(format!("backup account '{}' is not connected", backup.label)),
                );
                continue;
            };

            if cached_snapshot.is_none() {
                match primary_transport
                    .refresh_doc_meta(primary_ch, snapshot_msg_id)
                    .await
                {
                    Ok(meta) => match primary_transport
                        .download_full(primary_ch, &meta.locator())
                        .await
                    {
                        Ok(bytes) => {
                            cached_snapshot = Some((meta, bytes));
                        }
                        Err(err) => {
                            warn!(
                                backup_id = %backup.account_id,
                                msg_id = snapshot_msg_id,
                                error = %err,
                                "failed to download snapshot from primary for backup relay"
                            );
                            self.set_failure(backup.account_id, 1, Some(err.to_string()));
                            continue;
                        }
                    },
                    Err(err) => {
                        warn!(
                            backup_id = %backup.account_id,
                            msg_id = snapshot_msg_id,
                            error = %err,
                            "failed to fetch snapshot metadata from primary for backup relay"
                        );
                        self.set_failure(backup.account_id, 1, Some(err.to_string()));
                        continue;
                    }
                }
            }

            if let Some((meta, bytes)) = cached_snapshot.as_ref() {
                let mut req = UploadRequest::new(
                    meta.file_name.clone(),
                    meta.caption.clone(),
                    bytes.len() as u64,
                );
                req.threads = threads;
                match backup_transport
                    .upload_blob(backup_ch, req, Box::new(Cursor::new(bytes.clone())))
                    .await
                {
                    Ok(_) => {
                        forwarded_count += 1;
                    }
                    Err(err) => {
                        warn!(
                            backup_id = %backup.account_id,
                            msg_id = snapshot_msg_id,
                            error = %err,
                            "failed to upload mirrored snapshot to backup channel"
                        );
                        self.set_failure(backup.account_id, 1, Some(err.to_string()));
                    }
                }
            }
        }
        Ok(forwarded_count)
    }

    /// Returns live mirroring progress and replica coverage for all configured accounts.
    pub fn mirror_status(&self) -> Result<MirrorStatus> {
        let accounts = self.db.list_accounts()?;
        let primary_account_id = accounts
            .iter()
            .find(|a| a.role == AccountRole::Primary)
            .map(|a| a.account_id);
        let total_live_blobs = self.db.list_uploaded_blobs()?.len() as u64;
        let unlocated_blobs = self.db.count_unlocated_blobs()?;
        let failure_map = self
            .failures
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();

        let mut entries = Vec::with_capacity(accounts.len());
        for acc in accounts {
            let (replicated_blobs, pending_blobs) = if acc.role == AccountRole::Primary {
                (total_live_blobs, unlocated_blobs)
            } else {
                let c = self.db.count_account_replicas(acc.account_id)?;
                (c.replicated_blobs, c.pending_blobs)
            };
            let fail = failure_map.get(&acc.account_id);
            let last_mirrored_at = self
                .db
                .get_local_kv(&format!("mirror.last_at.{}", acc.account_id))?
                .and_then(|s| s.parse::<i64>().ok());
            entries.push(AccountMirrorEntry {
                account_id: acc.account_id,
                label: acc.label,
                role: acc.role,
                channel_title: acc.channel_title,
                enabled: acc.enabled,
                replicated_blobs,
                pending_blobs,
                failed_blobs: fail.map(|f| f.failed_blobs).unwrap_or(0),
                last_mirrored_at,
                last_error: fail.and_then(|f| f.last_error.clone()).or_else(|| {
                    if acc.role == AccountRole::Primary && unlocated_blobs > 0 {
                        Some(format!(
                            "{unlocated_blobs} blob(s) lack coordinates on current primary"
                        ))
                    } else {
                        None
                    }
                }),
            });
        }

        Ok(MirrorStatus {
            primary_account_id,
            total_live_blobs,
            accounts: entries,
        })
    }

    /// Atomically promotes a Backup account to Primary in both SQLite (`blobs` <-> `blob_replicas`)
    /// and `TgPool`, requiring a live connected transport for `account_id` before mutating DB.
    pub fn promote_backup_to_primary(&self, account_id: AccountId) -> Result<PromoteOutcome> {
        self.promote_backup_to_primary_checked(account_id, false)
    }

    /// Promotes a Backup account to Primary, optionally permitting partial replica coverage.
    pub fn promote_backup_to_primary_checked(
        &self,
        account_id: AccountId,
        allow_partial: bool,
    ) -> Result<PromoteOutcome> {
        if self.tg_pool.get(account_id).is_none() {
            return Err(TmError::AuthRequired(format!(
                "backup account {account_id} must be connected before promoting to Primary"
            )));
        }
        let counts = self.db.count_account_replicas(account_id)?;
        let report = self
            .db
            .promote_backup_to_primary_checked(account_id, allow_partial)?;
        self.tg_pool.promote_to_primary(account_id)?;
        self.set_failure(account_id, 0, None);
        let detail = if report.unmirrored_blobs > 0 || counts.pending_blobs > 0 {
            format!(
                "Swapped {} blob(s); warning: {} blob(s) had no replica on promoted account",
                report.swapped_blobs,
                report.unmirrored_blobs.max(counts.pending_blobs)
            )
        } else {
            format!("Swapped {} blob(s) with 100% replica coverage", report.swapped_blobs)
        };
        self.activity.record(
            ActivityKind::Mirror,
            format!("Promoted account {account_id} to Primary"),
            Some(detail),
            None,
        );
        Ok(PromoteOutcome {
            report,
            pending_blobs_before_promote: counts.pending_blobs,
        })
    }
}
