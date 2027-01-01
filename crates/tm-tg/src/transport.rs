//! Object-safe async Telegram transport trait shared by `GrammersTransport` and `MockTransport`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

use tm_core::Result;
use tokio::io::AsyncRead;

use crate::tracker::TransferTracker;
use crate::types::{
    ChannelInfo, ChannelRef, ConnectionState, DocLocator, ListDocsFilter, UploadRequest,
    UploadedDoc,
};

/// Boxed `Send` future alias keeping [`TgTransport`] object-safe (`dyn TgTransport`).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Alias matching design discussions referring to per-account transport handles.
pub use TgTransport as AccountTransport;

/// Async Telegram operations consumed by `tm-engine` (upload scheduler, packer,
/// random-offset reader, multi-account mirror, multi-device OpLog/snapshot sync, and GC).
pub trait TgTransport: Send + Sync {
    /// Returns `true` if this account holds an authorized Telegram session.
    fn is_authorized(&self) -> BoxFuture<'_, Result<bool>>;

    /// Returns the current connection lifecycle state.
    fn connection_state(&self) -> ConnectionState;

    /// Records a connection or probe failure without overwriting `Disconnected` or `Unauthorized`.
    fn mark_connection_error(&self, _message: String) {}

    /// Lists channels accessible to this account (broadcast channels and megagroups).
    fn list_channels(&self) -> BoxFuture<'_, Result<Vec<ChannelInfo>>>;

    /// Creates a new private broadcast channel for TeleMount vault storage.
    fn create_private_channel<'a>(
        &'a self,
        title: &'a str,
        about: &'a str,
    ) -> BoxFuture<'a, Result<ChannelInfo>>;

    /// Resolves and verifies access to an existing channel by ID and `access_hash`.
    fn resolve_channel(&self, channel_id: i64, access_hash: i64) -> BoxFuture<'_, Result<ChannelInfo>>;

    /// Streams an encrypted blob to `channel` using parallel 512 KiB MTProto parts,
    /// skipping parts listed in `req.skip_parts` for resumable checkpoints.
    fn upload_blob<'a>(
        &'a self,
        channel: ChannelRef,
        req: UploadRequest,
        reader: Box<dyn AsyncRead + Unpin + Send + 'a>,
    ) -> BoxFuture<'a, Result<UploadedDoc>>;

    /// Downloads `[offset, offset + limit)` bytes from a Telegram document, automatically
    /// refreshing `file_reference` via `channels.getMessages` on `FILE_REFERENCE_EXPIRED`.
    fn download_chunk<'a>(
        &'a self,
        channel: ChannelRef,
        loc: &'a DocLocator,
        offset: u64,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<u8>>>;

    /// Downloads an entire document (used for `.tm2db` snapshots and `tm2-op-*` OpLogs).
    fn download_full<'a>(
        &'a self,
        channel: ChannelRef,
        loc: &'a DocLocator,
    ) -> BoxFuture<'a, Result<Vec<u8>>>;

    /// Refetches fresh document metadata (`file_reference`, `dc_id`, `size`) via `channels.getMessages`.
    fn refresh_doc_meta(&self, channel: ChannelRef, msg_id: i64) -> BoxFuture<'_, Result<UploadedDoc>>;

    /// Server-side forwards messages with `drop_author = true` in batches of up to 50 IDs,
    /// returning a map from `src_msg_id` to the newly created destination `UploadedDoc`.
    fn forward_copy_batch<'a>(
        &'a self,
        from_channel: ChannelRef,
        to_channel: ChannelRef,
        msg_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<HashMap<i64, UploadedDoc>>>;

    /// Fast single-RPC check for whether `channel` contains a document matching `prefix` and `suffix`.
    fn probe_channel_has_snapshot<'a>(
        &'a self,
        channel: ChannelRef,
        prefix: &'a str,
        suffix: &'a str,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Scans channel documents matching `filter` (`prefix`, `min_msg_id`, `max_msg_id`, `limit`).
    fn list_channel_docs<'a>(
        &'a self,
        channel: ChannelRef,
        filter: &'a ListDocsFilter,
    ) -> BoxFuture<'a, Result<Vec<UploadedDoc>>>;

    /// Deletes messages from `channel` in batches of up to 100 IDs, returning how many were deleted.
    fn delete_messages<'a>(
        &'a self,
        channel: ChannelRef,
        msg_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<usize>>;

    /// Returns the shared `TransferTracker` exposing active transfers and `FloodWait` history.
    fn tracker(&self) -> &TransferTracker;

    /// Updates upload and download rate limits live (`0` KB/s = unlimited).
    fn set_rate_limits(&self, up_kbps: u64, down_kbps: u64);

    /// Gracefully shuts down network connections and background tasks for this transport.
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}
