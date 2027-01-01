//! Deterministic in-memory [`MockTransport`] and shared [`MockHub`] for testing `tm-tg` and `tm-engine`
//! without live Telegram credentials.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use tm_core::{Result, TmError, TransferDirection};
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::ratelimit::RateLimiter;
use crate::tracker::{TransferTracker, unix_now_ms};
use crate::transport::{BoxFuture, TgTransport};
use crate::types::{
    ChannelInfo, ChannelRef, ConnectionState, DocLocator, ListDocsFilter, MAX_DELETE_BATCH_SIZE,
    MAX_FORWARD_BATCH_SIZE, MAX_UPLOAD_PART_SIZE, UploadRequest, UploadedDoc,
};

#[derive(Debug, Clone)]
struct StoredMessage {
    doc: UploadedDoc,
    data: Vec<u8>,
}

#[derive(Debug, Clone)]
struct StoredChannel {
    info: ChannelInfo,
    next_msg_id: i64,
    messages: HashMap<i64, StoredMessage>,
}

#[derive(Debug, Default)]
struct HubInner {
    next_channel_id: i64,
    next_file_id: i64,
    next_file_ref_seq: u64,
    channels: HashMap<i64, StoredChannel>,
    forward_calls: usize,
    deleted_ids: Vec<(i64, i64)>,
    uploaded_parts_by_file: HashMap<String, Vec<i32>>,
    skipped_parts_by_file: HashMap<String, Vec<i32>>,
    fail_upload_after_parts: Option<usize>,
    ref_refresh_count: usize,
}

/// Shared virtual Telegram cloud backend so multiple [`MockTransport`] instances
/// (e.g. Primary + Backup accounts) can mirror messages across channels.
#[derive(Clone, Debug, Default)]
pub struct MockHub {
    inner: Arc<Mutex<HubInner>>,
}

impl MockHub {
    pub fn new() -> Self {
        let inner = HubInner {
            next_channel_id: 1_000,
            next_file_id: 50_000,
            next_file_ref_seq: 1,
            ..HubInner::default()
        };
        Self {
            inner: Arc::new(Mutex::new(inner)),
        }
    }

    /// Forces the next `upload_blob` call to fail after uploading `n` parts (for resume testing).
    pub fn set_fail_upload_after_parts(&self, n: Option<usize>) {
        if let Ok(mut g) = self.inner.lock() {
            g.fail_upload_after_parts = n;
        }
    }

    /// Rotates a message's `file_ref` server-side so any older `DocLocator` triggers
    /// `FILE_REFERENCE_EXPIRED` auto-refresh on download.
    pub fn rotate_file_ref(&self, channel_id: i64, msg_id: i64) -> Option<Vec<u8>> {
        let mut g = self.inner.lock().ok()?;
        let seq = g.next_file_ref_seq;
        g.next_file_ref_seq += 1;
        let ch = g.channels.get_mut(&channel_id)?;
        let msg = ch.messages.get_mut(&msg_id)?;
        let fresh = format!("ref-{seq}").into_bytes();
        msg.doc.file_ref = fresh.clone();
        Some(fresh)
    }

    /// Returns the number of `channels.forwardMessages` RPC batches issued (chunked at 50 IDs).
    pub fn forward_call_count(&self) -> usize {
        self.inner.lock().map(|g| g.forward_calls).unwrap_or(0)
    }

    /// Returns how many times `download_chunk` auto-refreshed a stale `file_ref`.
    pub fn ref_refresh_count(&self) -> usize {
        self.inner.lock().map(|g| g.ref_refresh_count).unwrap_or(0)
    }

    /// Returns part indices actually uploaded (not skipped) for `file_name` across calls.
    pub fn uploaded_parts_for(&self, file_name: &str) -> Vec<i32> {
        self.inner
            .lock()
            .ok()
            .and_then(|g| g.uploaded_parts_by_file.get(file_name).cloned())
            .unwrap_or_default()
    }

    /// Returns part indices skipped due to `skip_parts` resume checkpoints for `file_name`.
    pub fn skipped_parts_for(&self, file_name: &str) -> Vec<i32> {
        self.inner
            .lock()
            .ok()
            .and_then(|g| g.skipped_parts_by_file.get(file_name).cloned())
            .unwrap_or_default()
    }

    /// Returns `(channel_id, msg_id)` pairs deleted via `delete_messages`.
    pub fn deleted_messages(&self) -> Vec<(i64, i64)> {
        self.inner
            .lock()
            .map(|g| g.deleted_ids.clone())
            .unwrap_or_default()
    }
}

/// Full in-memory implementation of [`TgTransport`] backed by a [`MockHub`].
#[derive(Clone, Debug)]
pub struct MockTransport {
    hub: MockHub,
    authorized: Arc<Mutex<bool>>,
    state: Arc<Mutex<ConnectionState>>,
    up_limiter: RateLimiter,
    down_limiter: RateLimiter,
    tracker: TransferTracker,
}

impl Default for MockTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl MockTransport {
    pub fn new() -> Self {
        Self::with_hub(MockHub::new())
    }

    pub fn with_hub(hub: MockHub) -> Self {
        Self {
            hub,
            authorized: Arc::new(Mutex::new(true)),
            state: Arc::new(Mutex::new(ConnectionState::Connected)),
            up_limiter: RateLimiter::unlimited(),
            down_limiter: RateLimiter::unlimited(),
            tracker: TransferTracker::new(),
        }
    }

    pub fn hub(&self) -> &MockHub {
        &self.hub
    }

    pub fn set_authorized(&self, authorized: bool) {
        if let Ok(mut g) = self.authorized.lock() {
            *g = authorized;
        }
        if let Ok(mut s) = self.state.lock() {
            *s = if authorized {
                ConnectionState::Connected
            } else {
                ConnectionState::Unauthorized
            };
        }
    }

    fn ensure_authorized(&self) -> Result<()> {
        let ok = self.authorized.lock().map(|g| *g).unwrap_or(false);
        if ok {
            Ok(())
        } else {
            Err(TmError::AuthRequired("mock transport unauthorized".into()))
        }
    }
}

impl TgTransport for MockTransport {
    fn is_authorized(&self) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            Ok(self.authorized.lock().map(|g| *g).unwrap_or(false))
        })
    }

    fn connection_state(&self) -> ConnectionState {
        self.state
            .lock()
            .map(|g| g.clone())
            .unwrap_or(ConnectionState::Disconnected)
    }

    fn list_channels(&self) -> BoxFuture<'_, Result<Vec<ChannelInfo>>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let mut list: Vec<ChannelInfo> = g.channels.values().map(|c| c.info.clone()).collect();
            list.sort_by_key(|c| c.channel_id);
            Ok(list)
        })
    }

    fn create_private_channel<'a>(
        &'a self,
        title: &'a str,
        _about: &'a str,
    ) -> BoxFuture<'a, Result<ChannelInfo>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let mut g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let id = g.next_channel_id;
            g.next_channel_id += 1;
            let info = ChannelInfo {
                channel_id: id,
                access_hash: id.wrapping_mul(31) + 7,
                title: title.to_string(),
                username: None,
                is_broadcast: true,
                is_megagroup: false,
                is_creator: true,
                can_post: true,
            };
            g.channels.insert(
                id,
                StoredChannel {
                    info: info.clone(),
                    next_msg_id: 1,
                    messages: HashMap::new(),
                },
            );
            Ok(info)
        })
    }

    fn resolve_channel(
        &self,
        channel_id: i64,
        access_hash: i64,
    ) -> BoxFuture<'_, Result<ChannelInfo>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let ch = g
                .channels
                .get(&channel_id)
                .ok_or_else(|| TmError::NotFound(format!("channel {channel_id}")))?;
            if ch.info.access_hash != access_hash {
                return Err(TmError::PermissionDenied(format!(
                    "channel {channel_id} access_hash mismatch"
                )));
            }
            Ok(ch.info.clone())
        })
    }

    fn upload_blob<'a>(
        &'a self,
        channel: ChannelRef,
        req: UploadRequest,
        mut reader: Box<dyn AsyncRead + Unpin + Send + 'a>,
    ) -> BoxFuture<'a, Result<UploadedDoc>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let transfer_id = req
                .transfer_id
                .clone()
                .unwrap_or_else(|| format!("mock-up-{}", req.file_name));
            self.tracker.start_transfer(
                transfer_id.clone(),
                req.node_id,
                req.file_name.clone(),
                TransferDirection::Upload,
                req.total_size,
            );

            let mut full_bytes = Vec::with_capacity(req.total_size as usize);
            let mut buf = vec![0u8; MAX_UPLOAD_PART_SIZE];
            let mut part_idx: i32 = 0;
            let mut uploaded_this_call = 0usize;
            let mut bytes_done = 0u64;

            loop {
                let mut read = 0usize;
                while read < MAX_UPLOAD_PART_SIZE {
                    let n = reader.read(&mut buf[read..]).await?;
                    if n == 0 {
                        break;
                    }
                    read += n;
                }
                if read == 0 {
                    break;
                }

                let chunk = &buf[..read];
                full_bytes.extend_from_slice(chunk);

                if req.skip_parts.contains(&part_idx) {
                    if let Ok(mut g) = self.hub.inner.lock() {
                        g.skipped_parts_by_file
                            .entry(req.file_name.clone())
                            .or_default()
                            .push(part_idx);
                    }
                } else {
                    let triggered_fault = if let Ok(mut g) = self.hub.inner.lock() {
                        if matches!(g.fail_upload_after_parts, Some(limit) if uploaded_this_call >= limit)
                        {
                            // Consume one-shot fault injection so the resumed call succeeds.
                            g.fail_upload_after_parts = None;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if triggered_fault {
                        self.tracker
                            .fail_transfer(&transfer_id, "injected mock upload failure");
                        return Err(TmError::Telegram("injected mock upload failure".into()));
                    }

                    self.up_limiter.acquire(read as u64).await;
                    uploaded_this_call += 1;

                    if let Ok(mut g) = self.hub.inner.lock() {
                        g.uploaded_parts_by_file
                            .entry(req.file_name.clone())
                            .or_default()
                            .push(part_idx);
                    }
                    if let Some(cb) = &req.on_part_uploaded {
                        cb(part_idx);
                    }
                }

                bytes_done = bytes_done.saturating_add(read as u64);
                self.tracker.update_progress(&transfer_id, bytes_done);
                if let Some(cb) = &req.on_progress {
                    cb(bytes_done, req.total_size);
                }

                part_idx += 1;
            }

            let mut g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let file_id = g.next_file_id;
            g.next_file_id += 1;
            let ref_seq = g.next_file_ref_seq;
            g.next_file_ref_seq += 1;
            // Clear one-shot fault injection after a successful completion.
            g.fail_upload_after_parts = None;

            let ch = g
                .channels
                .get_mut(&channel.channel_id)
                .ok_or_else(|| TmError::NotFound(format!("channel {}", channel.channel_id)))?;
            if ch.info.access_hash != channel.access_hash {
                self.tracker.fail_transfer(&transfer_id, "access hash mismatch");
                return Err(TmError::PermissionDenied("channel access_hash mismatch".into()));
            }
            let msg_id = ch.next_msg_id;
            ch.next_msg_id += 1;

            let doc = UploadedDoc {
                msg_id,
                file_id,
                access_hash: file_id.wrapping_mul(17) + 3,
                dc_id: 5,
                file_ref: format!("ref-{ref_seq}").into_bytes(),
                size: full_bytes.len() as u64,
                file_name: req.file_name,
                caption: req.caption,
                mime_type: req.mime_type,
                date: unix_now_ms() / 1000,
            };
            ch.messages.insert(
                msg_id,
                StoredMessage {
                    doc: doc.clone(),
                    data: full_bytes,
                },
            );

            self.tracker.complete_transfer(&transfer_id);
            Ok(doc)
        })
    }

    fn download_chunk<'a>(
        &'a self,
        channel: ChannelRef,
        loc: &'a DocLocator,
        offset: u64,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            if limit == 0 {
                return Ok(Vec::new());
            }

            let slice = {
                let mut g = self
                    .hub
                    .inner
                    .lock()
                    .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
                let (data_slice, stale) = {
                    let ch = g
                        .channels
                        .get(&channel.channel_id)
                        .ok_or_else(|| TmError::NotFound(format!("channel {}", channel.channel_id)))?;
                    let msg = ch.messages.get(&loc.msg_id).ok_or_else(|| {
                        TmError::NotFound(format!(
                            "message {} in channel {}",
                            loc.msg_id, channel.channel_id
                        ))
                    })?;
                    let is_stale = msg.doc.file_ref != loc.file_ref;
                    let start = (offset as usize).min(msg.data.len());
                    let end = start.saturating_add(limit).min(msg.data.len());
                    (msg.data[start..end].to_vec(), is_stale)
                };
                if stale {
                    // Simulate automatic FILE_REFERENCE_EXPIRED refresh via channels.getMessages.
                    g.ref_refresh_count += 1;
                }
                data_slice
            };

            self.down_limiter.acquire(slice.len() as u64).await;
            Ok(slice)
        })
    }

    fn download_full<'a>(
        &'a self,
        channel: ChannelRef,
        loc: &'a DocLocator,
    ) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let size = {
                let g = self
                    .hub
                    .inner
                    .lock()
                    .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
                let ch = g
                    .channels
                    .get(&channel.channel_id)
                    .ok_or_else(|| TmError::NotFound(format!("channel {}", channel.channel_id)))?;
                let msg = ch.messages.get(&loc.msg_id).ok_or_else(|| {
                    TmError::NotFound(format!(
                        "message {} in channel {}",
                        loc.msg_id, channel.channel_id
                    ))
                })?;
                msg.data.len()
            };
            self.download_chunk(channel, loc, 0, size).await
        })
    }

    fn refresh_doc_meta(
        &self,
        channel: ChannelRef,
        msg_id: i64,
    ) -> BoxFuture<'_, Result<UploadedDoc>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let ch = g
                .channels
                .get(&channel.channel_id)
                .ok_or_else(|| TmError::NotFound(format!("channel {}", channel.channel_id)))?;
            let msg = ch
                .messages
                .get(&msg_id)
                .ok_or_else(|| TmError::NotFound(format!("message {msg_id}")))?;
            Ok(msg.doc.clone())
        })
    }

    fn forward_copy_batch<'a>(
        &'a self,
        from_channel: ChannelRef,
        to_channel: ChannelRef,
        msg_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<HashMap<i64, UploadedDoc>>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let mut result = HashMap::new();
            if msg_ids.is_empty() {
                return Ok(result);
            }

            let mut g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;

            if !g.channels.contains_key(&from_channel.channel_id) {
                return Err(TmError::NotFound(format!(
                    "source channel {}",
                    from_channel.channel_id
                )));
            }
            if !g.channels.contains_key(&to_channel.channel_id) {
                return Err(TmError::NotFound(format!(
                    "destination channel {}",
                    to_channel.channel_id
                )));
            }

            for chunk in msg_ids.chunks(MAX_FORWARD_BATCH_SIZE) {
                g.forward_calls += 1;
                let mut copies = Vec::with_capacity(chunk.len());
                {
                    let src = &g.channels[&from_channel.channel_id];
                    for &src_id in chunk {
                        if let Some(msg) = src.messages.get(&src_id) {
                            copies.push((src_id, msg.clone()));
                        }
                    }
                }
                for (src_id, mut copied) in copies {
                    let ref_seq = g.next_file_ref_seq;
                    g.next_file_ref_seq += 1;
                    let dst = g.channels.get_mut(&to_channel.channel_id).unwrap();
                    let new_msg_id = dst.next_msg_id;
                    dst.next_msg_id += 1;
                    copied.doc.msg_id = new_msg_id;
                    copied.doc.file_ref = format!("ref-{ref_seq}").into_bytes();
                    copied.doc.date = unix_now_ms() / 1000;
                    result.insert(src_id, copied.doc.clone());
                    dst.messages.insert(new_msg_id, copied);
                }
            }

            Ok(result)
        })
    }

    fn probe_channel_has_snapshot<'a>(
        &'a self,
        channel: ChannelRef,
        prefix: &'a str,
        suffix: &'a str,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let ch = g
                .channels
                .get(&channel.channel_id)
                .ok_or_else(|| TmError::NotFound(format!("channel {}", channel.channel_id)))?;
            if ch.info.access_hash != channel.access_hash {
                return Err(TmError::PermissionDenied("channel access_hash mismatch".into()));
            }
            let found = ch.messages.values().any(|m| {
                let d = &m.doc;
                (d.file_name.starts_with(prefix) || d.caption.starts_with(prefix))
                    && d.file_name.ends_with(suffix)
            });
            Ok(found)
        })
    }

    fn list_channel_docs<'a>(
        &'a self,
        channel: ChannelRef,
        filter: &'a ListDocsFilter,
    ) -> BoxFuture<'a, Result<Vec<UploadedDoc>>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            let ch = g
                .channels
                .get(&channel.channel_id)
                .ok_or_else(|| TmError::NotFound(format!("channel {}", channel.channel_id)))?;

            let mut docs: Vec<UploadedDoc> = ch
                .messages
                .values()
                .map(|m| &m.doc)
                .filter(|d| d.msg_id > filter.min_msg_id)
                .filter(|d| filter.max_msg_id == 0 || d.msg_id <= filter.max_msg_id)
                .filter(|d| match &filter.prefix {
                    Some(p) => d.file_name.starts_with(p) || d.caption.starts_with(p),
                    None => true,
                })
                .cloned()
                .collect();
            docs.sort_by_key(|a| std::cmp::Reverse(a.msg_id));
            if filter.limit > 0 {
                docs.truncate(filter.limit);
            }
            Ok(docs)
        })
    }

    fn delete_messages<'a>(
        &'a self,
        channel: ChannelRef,
        msg_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            self.ensure_authorized()?;
            let mut g = self
                .hub
                .inner
                .lock()
                .map_err(|_| TmError::Internal("mock hub poisoned".into()))?;
            if !g.channels.contains_key(&channel.channel_id) {
                return Err(TmError::NotFound(format!("channel {}", channel.channel_id)));
            }

            let mut deleted = 0usize;
            let mut seen = HashSet::new();
            for chunk in msg_ids.chunks(MAX_DELETE_BATCH_SIZE) {
                for &id in chunk {
                    if !seen.insert(id) {
                        continue;
                    }
                    let removed = g
                        .channels
                        .get_mut(&channel.channel_id)
                        .and_then(|ch| ch.messages.remove(&id))
                        .is_some();
                    if removed {
                        deleted += 1;
                        g.deleted_ids.push((channel.channel_id, id));
                    }
                }
            }
            Ok(deleted)
        })
    }

    fn tracker(&self) -> &TransferTracker {
        &self.tracker
    }

    fn set_rate_limits(&self, up_kbps: u64, down_kbps: u64) {
        self.up_limiter.set_limit_kbps(up_kbps);
        self.down_limiter.set_limit_kbps(down_kbps);
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Ok(mut s) = self.state.lock() {
                *s = ConnectionState::Disconnected;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn upload_resume_and_range_download_with_ref_refresh() {
        let mock = MockTransport::new();
        let ch = mock
            .create_private_channel("Vault Primary", "test")
            .await
            .unwrap();
        assert_eq!(mock.list_channels().await.unwrap().len(), 1);
        assert!(
            mock.resolve_channel(ch.channel_id, ch.access_hash)
                .await
                .is_ok()
        );

        // 2.2 MiB payload -> 5 parts of 512 KiB.
        let payload: Vec<u8> = (0..(2 * 1024 * 1024 + 200_000))
            .map(|i| (i % 251) as u8)
            .collect();

        // Fail after 2 uploaded parts.
        mock.hub().set_fail_upload_after_parts(Some(2));
        let uploaded_parts = Arc::new(Mutex::new(HashSet::new()));
        let cb_parts = Arc::clone(&uploaded_parts);
        let mut req1 = UploadRequest::new("pack-1.bin", "tm2-pack", payload.len() as u64);
        req1.on_part_uploaded = Some(Arc::new(move |idx| {
            cb_parts.lock().unwrap().insert(idx);
        }));
        assert!(
            mock.upload_blob(ch.as_ref(), req1, Box::new(Cursor::new(payload.clone())))
                .await
                .is_err()
        );
        assert_eq!(*uploaded_parts.lock().unwrap(), HashSet::from([0, 1]));

        // Resume skipping parts 0 and 1.
        let mut req2 = UploadRequest::new("pack-1.bin", "tm2-pack", payload.len() as u64);
        req2.skip_parts = uploaded_parts.lock().unwrap().clone();
        let doc = mock
            .upload_blob(ch.as_ref(), req2, Box::new(Cursor::new(payload.clone())))
            .await
            .unwrap();
        assert_eq!(doc.size, payload.len() as u64);
        assert_eq!(mock.hub().skipped_parts_for("pack-1.bin"), vec![0, 1]);
        assert_eq!(
            mock.hub().uploaded_parts_for("pack-1.bin"),
            vec![0, 1, 2, 3, 4]
        );

        // Rotate file_ref server-side, then verify download_chunk auto-refreshes & matches slice.
        let stale_loc = doc.locator();
        let fresh_ref = mock.hub().rotate_file_ref(ch.channel_id, doc.msg_id).unwrap();
        assert_ne!(fresh_ref, stale_loc.file_ref);

        let chunk = mock
            .download_chunk(ch.as_ref(), &stale_loc, 600_000, 123_456)
            .await
            .unwrap();
        assert_eq!(chunk, payload[600_000..723_456]);
        assert_eq!(mock.hub().ref_refresh_count(), 1);

        let full = mock.download_full(ch.as_ref(), &stale_loc).await.unwrap();
        assert_eq!(full, payload);
    }

    #[tokio::test]
    async fn forward_copy_batch_chunks_at_50_and_delete_works() {
        let hub = MockHub::new();
        let primary = MockTransport::with_hub(hub.clone());
        let backup = MockTransport::with_hub(hub.clone());

        let src = primary.create_private_channel("Primary", "").await.unwrap();
        let dst = backup.create_private_channel("Backup", "").await.unwrap();

        let mut msg_ids = Vec::new();
        for i in 0..120 {
            let name = format!("tm2-op-{i:04}.bin");
            let data = format!("payload-{i}").into_bytes();
            let doc = primary
                .upload_blob(
                    src.as_ref(),
                    UploadRequest::new(&name, &name, data.len() as u64),
                    Box::new(Cursor::new(data)),
                )
                .await
                .unwrap();
            msg_ids.push(doc.msg_id);
        }

        // 120 IDs -> 3 batches (50 + 50 + 20).
        let forwarded = primary
            .forward_copy_batch(src.as_ref(), dst.as_ref(), &msg_ids)
            .await
            .unwrap();
        assert_eq!(forwarded.len(), 120);
        assert_eq!(hub.forward_call_count(), 3);

        let docs = backup
            .list_channel_docs(
                dst.as_ref(),
                &ListDocsFilter {
                    prefix: Some("tm2-op-001".into()),
                    min_msg_id: 0,
                    max_msg_id: 0,
                    limit: 5,
                },
            )
            .await
            .unwrap();
        assert_eq!(docs.len(), 5);

        let deleted = backup
            .delete_messages(dst.as_ref(), &[docs[0].msg_id, docs[1].msg_id])
            .await
            .unwrap();
        assert_eq!(deleted, 2);
        assert_eq!(hub.deleted_messages().len(), 2);
    }
}
