//! Bounded 32 MiB 256 KiB-block read-ahead ring cache with singleflight dedup and async prefetch.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tm_core::{DEFAULT_RAM_READ_BUFFER_BYTES, NodeId, Result, TM2B_BLOCK_SIZE, TmError};
use tokio::sync::{Notify, Semaphore};
use tokio::task::AbortHandle;

use crate::port::CfBackendPort;

/// Crypto-aligned block size used by `TM2B` and `ReadAheadCache` (256 KiB).
pub const BLOCK_SIZE: u64 = TM2B_BLOCK_SIZE as u64;
/// Default bounded RAM cache capacity (32 MiB).
pub const DEFAULT_MAX_CACHE_BYTES: usize = DEFAULT_RAM_READ_BUFFER_BYTES;
/// Default asynchronous sequential prefetch window after each miss/read (2 MiB).
pub const DEFAULT_PREFETCH_BYTES: u64 = 2 * 1024 * 1024;
/// Maximum number of concurrent background prefetch tasks.
const MAX_CONCURRENT_PREFETCHES: usize = 2;

/// Aligns `[offset, offset + len)` outward to 256 KiB block boundaries, clamped to `file_size`.
///
/// Returns `(0, 0)` when `len == 0` or `offset >= file_size`.
#[inline]
pub fn align_range_to_blocks(offset: u64, len: u64, file_size: u64) -> (u64, u64) {
    if len == 0 || file_size == 0 || offset >= file_size {
        return (0, 0);
    }
    let req_end = offset.saturating_add(len).min(file_size);
    let aligned_start = offset & !(BLOCK_SIZE - 1);
    let aligned_end = req_end.div_ceil(BLOCK_SIZE).saturating_mul(BLOCK_SIZE).min(file_size);
    (aligned_start, aligned_end.saturating_sub(aligned_start))
}

/// Returns the 256 KiB block index containing `offset`.
#[inline]
pub const fn block_index_for_offset(offset: u64) -> u64 {
    offset / BLOCK_SIZE
}

/// Splits an aligned byte range into `(block_offset, block_len)` tuples of at most `BLOCK_SIZE`.
pub fn split_block_ranges(aligned_offset: u64, aligned_len: u64) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let mut pos = aligned_offset;
    let end = aligned_offset.saturating_add(aligned_len);
    while pos < end {
        let len = (end - pos).min(BLOCK_SIZE);
        out.push((pos, len));
        pos += len;
    }
    out
}

/// Cooperative cancellation token used by `CANCEL_FETCH_DATA`.
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    inner: Arc<CancelInner>,
}

#[derive(Debug, Default)]
struct CancelInner {
    cancelled: AtomicBool,
    notify: Notify,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::Release);
        self.inner.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    pub async fn cancelled(&self) {
        loop {
            let notified = self.inner.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// Telemetry snapshot for [`ReadAheadCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAheadStats {
    pub used_bytes: usize,
    pub max_bytes: usize,
    pub cached_blocks: usize,
    pub hits: u64,
    pub misses: u64,
    pub coalesced_waits: u64,
    pub evictions: u64,
    pub prefetch_requests: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct CacheKey {
    node_id: NodeId,
    block_idx: u64,
}

struct CacheEntry {
    data: Arc<[u8]>,
    last_access: u64,
}

struct CacheState {
    entries: HashMap<CacheKey, CacheEntry>,
    node_generations: HashMap<NodeId, u64>,
    used_bytes: usize,
    max_bytes: usize,
    access_seq: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl CacheState {
    fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            node_generations: HashMap::new(),
            used_bytes: 0,
            max_bytes,
            access_seq: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    fn node_generation(&self, node_id: NodeId) -> u64 {
        self.node_generations.get(&node_id).copied().unwrap_or(0)
    }

    fn next_seq(&mut self) -> u64 {
        self.access_seq = self.access_seq.wrapping_add(1);
        self.access_seq
    }

    fn get(&mut self, key: &CacheKey) -> Option<Arc<[u8]>> {
        let seq = self.next_seq();
        if let Some(entry) = self.entries.get_mut(key) {
            entry.last_access = seq;
            self.hits = self.hits.saturating_add(1);
            Some(Arc::clone(&entry.data))
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    fn peek(&self, key: &CacheKey) -> bool {
        self.entries.contains_key(key)
    }

    fn insert(&mut self, key: CacheKey, data: Arc<[u8]>) {
        if self.max_bytes == 0 || data.len() > self.max_bytes {
            return;
        }
        if let Some(prev) = self.entries.remove(&key) {
            self.used_bytes = self.used_bytes.saturating_sub(prev.data.len());
        }
        // 32 MiB / 256 KiB <= 128 blocks; scanning for minimum access_seq is exact and tiny.
        while self.used_bytes.saturating_add(data.len()) > self.max_bytes {
            let Some(victim_key) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_access)
                .map(|(k, _)| *k)
            else {
                break;
            };
            if let Some(victim) = self.entries.remove(&victim_key) {
                self.used_bytes = self.used_bytes.saturating_sub(victim.data.len());
                self.evictions = self.evictions.saturating_add(1);
            }
        }
        let seq = self.next_seq();
        self.used_bytes = self.used_bytes.saturating_add(data.len());
        self.entries.insert(
            key,
            CacheEntry {
                data,
                last_access: seq,
            },
        );
    }

    fn invalidate_node(&mut self, node_id: NodeId) -> u64 {
        let next_gen = self
            .node_generations
            .entry(node_id)
            .and_modify(|g| *g = g.wrapping_add(1))
            .or_insert(1);
        let new_gen = *next_gen;
        let mut removed_bytes = 0usize;
        self.entries.retain(|k, v| {
            if k.node_id == node_id {
                removed_bytes = removed_bytes.saturating_add(v.data.len());
                false
            } else {
                true
            }
        });
        self.used_bytes = self.used_bytes.saturating_sub(removed_bytes);
        new_gen
    }
}

struct RunControl {
    generation: u64,
    active_waiters: AtomicUsize,
    completed: AtomicBool,
    cancel: CancelToken,
    abort: Mutex<Option<AbortHandle>>,
    keys: Mutex<Vec<(CacheKey, Arc<InFlightSlot>)>>,
}

impl RunControl {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            active_waiters: AtomicUsize::new(0),
            completed: AtomicBool::new(false),
            cancel: CancelToken::new(),
            abort: Mutex::new(None),
            keys: Mutex::new(Vec::new()),
        }
    }

    fn set_abort(&self, handle: AbortHandle) {
        let mut guard = self.abort.lock().expect("abort handle lock poisoned");
        if self.cancel.is_cancelled() && !self.completed.load(Ordering::Acquire) {
            handle.abort();
        } else {
            *guard = Some(handle);
        }
    }

    fn cancel_and_abort(&self) {
        self.cancel.cancel();
        if let Some(handle) = self.abort.lock().expect("abort handle lock poisoned").take() {
            handle.abort();
        }
    }
}

struct InFlightSlot {
    run: Arc<RunControl>,
    result: Mutex<Option<std::result::Result<Arc<[u8]>, String>>>,
    notify: Notify,
}

impl InFlightSlot {
    fn new(run: Arc<RunControl>) -> Self {
        Self {
            run,
            result: Mutex::new(None),
            notify: Notify::new(),
        }
    }

    fn resolve(&self, val: std::result::Result<Arc<[u8]>, String>) {
        let mut guard = self.result.lock().expect("inflight lock poisoned");
        if guard.is_none() {
            *guard = Some(val);
            drop(guard);
            self.notify.notify_waiters();
        }
    }

    async fn wait(&self, cancel: Option<&CancelToken>) -> Result<Arc<[u8]>> {
        loop {
            let notified = self.notify.notified();
            if let Some(res) = self.result.lock().expect("inflight lock poisoned").clone() {
                return res.map_err(TmError::Telegram);
            }
            match cancel {
                Some(tok) => {
                    if tok.is_cancelled() {
                        return Err(TmError::Cancelled);
                    }
                    tokio::select! {
                        () = notified => {}
                        () = tok.cancelled() => return Err(TmError::Cancelled),
                    }
                }
                None => notified.await,
            }
        }
    }
}

/// Decrements `active_waiters` on a `RunControl` when a caller finishes or cancels, aborting the
/// detached `owned_run` task once zero waiters remain.
struct WaiterGuard {
    in_flight: Arc<Mutex<HashMap<CacheKey, Arc<InFlightSlot>>>>,
    run: Arc<RunControl>,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let mut should_abort = false;
        {
            let mut map = self.in_flight.lock().expect("inflight map poisoned");
            let prev = self.run.active_waiters.fetch_sub(1, Ordering::AcqRel);
            if prev == 1 && !self.run.completed.load(Ordering::Acquire) {
                let keys = self.run.keys.lock().expect("run keys lock poisoned");
                for (k, slot) in keys.iter() {
                    if map.get(k).is_some_and(|cur| Arc::ptr_eq(cur, slot)) {
                        map.remove(k);
                    }
                }
                should_abort = true;
            }
        }
        if should_abort {
            self.run.cancel_and_abort();
        }
    }
}

/// Ensures every claimed in-flight slot is resolved and removed even on panic, cancellation, or abort.
struct InFlightRunGuard {
    in_flight: Arc<Mutex<HashMap<CacheKey, Arc<InFlightSlot>>>>,
    run: Arc<RunControl>,
    slots: Vec<(CacheKey, Arc<InFlightSlot>)>,
    finished: bool,
}

impl InFlightRunGuard {
    fn remove_owned_keys(&self) {
        let mut map = self.in_flight.lock().expect("inflight map poisoned");
        for (key, slot) in &self.slots {
            if map.get(key).is_some_and(|cur| Arc::ptr_eq(cur, slot)) {
                map.remove(key);
            }
        }
    }

    fn finish_error(mut self, err_msg: String) {
        self.finished = true;
        self.run.completed.store(true, Ordering::Release);
        self.remove_owned_keys();
        for (_, slot) in self.slots.drain(..) {
            slot.resolve(Err(err_msg.clone()));
        }
    }

    fn finish_blocks(mut self, blocks: Vec<(CacheKey, Arc<InFlightSlot>, Arc<[u8]>)>) {
        self.finished = true;
        self.run.completed.store(true, Ordering::Release);
        self.remove_owned_keys();
        for (_, slot, data) in blocks {
            slot.resolve(Ok(data));
        }
        // Any remaining unclaimed slots (e.g. short non-EOF read) fail cleanly.
        for (_, slot) in self.slots.drain(..) {
            slot.resolve(Err("backend returned fewer bytes than requested".into()));
        }
    }
}

impl Drop for InFlightRunGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.run.completed.store(true, Ordering::Release);
        self.remove_owned_keys();
        for (_, slot) in self.slots.drain(..) {
            slot.resolve(Err("in-flight read cancelled or terminated unexpectedly".into()));
        }
    }
}

type PrefetchCancelMap = Arc<Mutex<HashMap<NodeId, Vec<(u64, CancelToken)>>>>;

struct PrefetchGuard {
    cancels: PrefetchCancelMap,
    node_id: NodeId,
    id: u64,
}

impl Drop for PrefetchGuard {
    fn drop(&mut self) {
        let mut guard = self.cancels.lock().expect("prefetch cancels lock poisoned");
        if let Some(list) = guard.get_mut(&self.node_id) {
            list.retain(|(i, _)| *i != self.id);
            if list.is_empty() {
                guard.remove(&self.node_id);
            }
        }
    }
}

type RunItem = (usize, u64, CacheKey, Arc<InFlightSlot>);
type OwnedRun = (u64, u64, Arc<RunControl>, Vec<RunItem>);

/// Bounded LRU block cache with singleflight deduplication and async sequential prefetch.
#[derive(Clone)]
pub struct ReadAheadCache {
    backend: Arc<dyn CfBackendPort>,
    cache: Arc<Mutex<CacheState>>,
    in_flight: Arc<Mutex<HashMap<CacheKey, Arc<InFlightSlot>>>>,
    prefetch_cancels: PrefetchCancelMap,
    next_prefetch_id: Arc<AtomicU64>,
    coalesced_waits: Arc<AtomicU64>,
    prefetch_requests: Arc<AtomicU64>,
    prefetch_bytes: Arc<AtomicU64>,
    prefetch_sem: Arc<Semaphore>,
}

impl ReadAheadCache {
    /// Creates a cache with default 32 MiB capacity and 2 MiB async prefetch.
    pub fn new(backend: Arc<dyn CfBackendPort>) -> Self {
        Self::with_limits(backend, DEFAULT_MAX_CACHE_BYTES, DEFAULT_PREFETCH_BYTES)
    }

    /// Creates a cache with explicit byte limits.
    pub fn with_limits(
        backend: Arc<dyn CfBackendPort>,
        max_bytes: usize,
        prefetch_bytes: u64,
    ) -> Self {
        Self {
            backend,
            cache: Arc::new(Mutex::new(CacheState::new(max_bytes))),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            prefetch_cancels: Arc::new(Mutex::new(HashMap::new())),
            next_prefetch_id: Arc::new(AtomicU64::new(1)),
            coalesced_waits: Arc::new(AtomicU64::new(0)),
            prefetch_requests: Arc::new(AtomicU64::new(0)),
            prefetch_bytes: Arc::new(AtomicU64::new(prefetch_bytes)),
            prefetch_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_PREFETCHES)),
        }
    }

    /// Returns the currently configured asynchronous read-ahead prefetch window in bytes.
    pub fn prefetch_bytes(&self) -> u64 {
        self.prefetch_bytes.load(Ordering::Relaxed)
    }

    /// Updates the asynchronous read-ahead prefetch window dynamically without restarting.
    pub fn set_prefetch_bytes(&self, bytes: u64) {
        self.prefetch_bytes.store(bytes, Ordering::Relaxed);
    }

    /// Updates the read-ahead window (and grows RAM cache capacity if needed so the full window fits).
    pub fn set_read_ahead_bytes(&self, bytes: usize) {
        self.prefetch_bytes.store(bytes as u64, Ordering::Relaxed);
        let mut cache = self.cache.lock().expect("cache lock poisoned");
        if bytes > cache.max_bytes {
            cache.max_bytes = bytes;
        }
    }

    /// Reads exact `[offset, offset + len)` (clamped to `file_size`) through the 256 KiB-aligned cache,
    /// triggering background prefetch of the next `prefetch_bytes` (default 2 MiB).
    pub async fn read_range(
        &self,
        node_id: NodeId,
        offset: u64,
        len: u64,
        file_size: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<u8>> {
        let (aligned_start, aligned_len) = align_range_to_blocks(offset, len, file_size);
        if aligned_len == 0 {
            return Ok(Vec::new());
        }
        let aligned = self
            .fetch_aligned_internal(node_id, aligned_start, aligned_len, cancel, true, file_size)
            .await?;

        let rel_start = (offset.saturating_sub(aligned_start)) as usize;
        let clamped_len = len.min(file_size.saturating_sub(offset)) as usize;
        let rel_end = rel_start.saturating_add(clamped_len).min(aligned.len());
        Ok(aligned[rel_start..rel_end].to_vec())
    }

    /// Reads a 256 KiB-aligned byte range directly (ideal for `CF_OPERATION_TYPE_TRANSFER_DATA`).
    pub async fn read_aligned_range(
        &self,
        node_id: NodeId,
        offset: u64,
        len: u64,
        file_size: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<(u64, Vec<u8>)> {
        let (aligned_start, aligned_len) = align_range_to_blocks(offset, len, file_size);
        if aligned_len == 0 {
            return Ok((0, Vec::new()));
        }
        let data = self
            .fetch_aligned_internal(node_id, aligned_start, aligned_len, cancel, true, file_size)
            .await?;
        Ok((aligned_start, data))
    }

    /// Removes all cached blocks belonging to `node_id`, bumps its generation so in-flight
    /// pre-invalidation fetches cannot resurrect stale blocks, and cancels active fetches/prefetches.
    pub fn invalidate_node(&self, node_id: NodeId) {
        let mut runs_to_cancel: Vec<Arc<RunControl>> = Vec::new();
        {
            let mut cache = self.cache.lock().expect("cache lock poisoned");
            let new_gen = cache.invalidate_node(node_id);
            let mut inflight = self.in_flight.lock().expect("inflight lock poisoned");
            inflight.retain(|k, slot| {
                if k.node_id == node_id && slot.run.generation < new_gen {
                    runs_to_cancel.push(Arc::clone(&slot.run));
                    false
                } else {
                    true
                }
            });
        }
        let pf_tokens: Vec<CancelToken> = self
            .prefetch_cancels
            .lock()
            .expect("prefetch cancels lock poisoned")
            .remove(&node_id)
            .unwrap_or_default()
            .into_iter()
            .map(|(_, tok)| tok)
            .collect();
        for tok in pf_tokens {
            tok.cancel();
        }
        for run in runs_to_cancel {
            run.cancel_and_abort();
        }
    }

    /// Returns a snapshot of cache occupancy and hit/miss/eviction counters.
    pub fn stats(&self) -> ReadAheadStats {
        let guard = self.cache.lock().expect("cache lock poisoned");
        ReadAheadStats {
            used_bytes: guard.used_bytes,
            max_bytes: guard.max_bytes,
            cached_blocks: guard.entries.len(),
            hits: guard.hits,
            misses: guard.misses,
            coalesced_waits: self.coalesced_waits.load(Ordering::Relaxed),
            evictions: guard.evictions,
            prefetch_requests: self.prefetch_requests.load(Ordering::Relaxed),
        }
    }

    async fn fetch_aligned_internal(
        &self,
        node_id: NodeId,
        aligned_start: u64,
        aligned_len: u64,
        cancel: Option<&CancelToken>,
        allow_prefetch: bool,
        file_size: u64,
    ) -> Result<Vec<u8>> {
        if let Some(tok) = cancel
            && tok.is_cancelled()
        {
            return Err(TmError::Cancelled);
        }

        let block_specs = split_block_ranges(aligned_start, aligned_len);
        let mut results: Vec<Option<Arc<[u8]>>> = vec![None; block_specs.len()];
        let mut wait_slots: Vec<(usize, Arc<InFlightSlot>)> = Vec::new();
        let mut wait_guards: Vec<WaiterGuard> = Vec::new();
        let mut owned_runs: Vec<OwnedRun> = Vec::new();

        // Phase 1: classify each block as cache hit, existing in-flight waiter, or newly owned run.
        // Lock ordering invariant: always acquire `cache` before `in_flight`.
        {
            let mut cache = self.cache.lock().expect("cache lock poisoned");
            let node_gen = cache.node_generation(node_id);
            let mut inflight = self.in_flight.lock().expect("inflight lock poisoned");
            let mut cur_run: Option<OwnedRun> = None;

            for (idx, &(blk_off, blk_len)) in block_specs.iter().enumerate() {
                let key = CacheKey {
                    node_id,
                    block_idx: block_index_for_offset(blk_off),
                };
                if let Some(hit) = cache.get(&key) {
                    if let Some(run) = cur_run.take() {
                        owned_runs.push(run);
                    }
                    results[idx] = Some(hit);
                    continue;
                }
                if let Some(existing) = inflight.get(&key) {
                    if let Some(run) = cur_run.take() {
                        owned_runs.push(run);
                    }
                    existing.run.active_waiters.fetch_add(1, Ordering::AcqRel);
                    wait_guards.push(WaiterGuard {
                        in_flight: Arc::clone(&self.in_flight),
                        run: Arc::clone(&existing.run),
                    });
                    self.coalesced_waits.fetch_add(1, Ordering::Relaxed);
                    wait_slots.push((idx, Arc::clone(existing)));
                    continue;
                }
                let run_ctrl = match &cur_run {
                    Some((_, _, ctrl, _)) => Arc::clone(ctrl),
                    None => Arc::new(RunControl::new(node_gen)),
                };
                let slot = Arc::new(InFlightSlot::new(Arc::clone(&run_ctrl)));
                inflight.insert(key, Arc::clone(&slot));
                run_ctrl.keys.lock().expect("run keys lock poisoned").push((key, Arc::clone(&slot)));
                run_ctrl.active_waiters.fetch_add(1, Ordering::AcqRel);
                wait_guards.push(WaiterGuard {
                    in_flight: Arc::clone(&self.in_flight),
                    run: Arc::clone(&run_ctrl),
                });
                wait_slots.push((idx, Arc::clone(&slot)));
                match &mut cur_run {
                    Some((_, run_len, _, items)) => {
                        *run_len = run_len.saturating_add(blk_len);
                        items.push((idx, blk_len, key, slot));
                    }
                    None => {
                        cur_run = Some((blk_off, blk_len, run_ctrl, vec![(idx, blk_len, key, slot)]));
                    }
                }
            }
            if let Some(run) = cur_run.take() {
                owned_runs.push(run);
            }
        }

        // Phase 2: launch each owned contiguous run on a cancellable task. If every waiter drops
        // or `invalidate_node` runs, the task is cancelled/aborted immediately and stale bytes are
        // never inserted into the cache.
        for (run_start, run_len, run_ctrl, items) in owned_runs {
            let backend = Arc::clone(&self.backend);
            let cache = Arc::clone(&self.cache);
            let in_flight = Arc::clone(&self.in_flight);
            let guard_slots = items
                .iter()
                .map(|(_, _, k, s)| (*k, Arc::clone(s)))
                .collect::<Vec<_>>();
            let run_guard = InFlightRunGuard {
                in_flight,
                run: Arc::clone(&run_ctrl),
                slots: guard_slots,
                finished: false,
            };
            let run_cancel = run_ctrl.cancel.clone();
            let expected_gen = run_ctrl.generation;
            let ctrl_for_abort = Arc::clone(&run_ctrl);

            let join = tokio::spawn(async move {
                let fetch_res = tokio::select! {
                    biased;
                    () = run_cancel.cancelled() => {
                        run_guard.finish_error("cancelled".into());
                        return;
                    }
                    res = backend.fetch_range(node_id, run_start, run_len) => res,
                };
                match fetch_res {
                    Ok(bytes) => {
                        let mut resolved = Vec::with_capacity(items.len());
                        let mut cursor = 0usize;
                        let mut cache_guard = cache.lock().expect("cache lock poisoned");
                        if cache_guard.node_generation(node_id) != expected_gen
                            || run_cancel.is_cancelled()
                        {
                            drop(cache_guard);
                            run_guard.finish_error("invalidated while fetching".into());
                            return;
                        }
                        for (_, blk_len, key, slot) in items {
                            let need = blk_len as usize;
                            if bytes.len().saturating_sub(cursor) < need {
                                break;
                            }
                            let end = cursor + need;
                            let chunk: Arc<[u8]> = Arc::from(&bytes[cursor..end]);
                            cache_guard.insert(key, Arc::clone(&chunk));
                            resolved.push((key, slot, chunk));
                            cursor = end;
                        }
                        drop(cache_guard);
                        run_guard.finish_blocks(resolved);
                    }
                    Err(err) => {
                        run_guard.finish_error(err.to_string());
                    }
                }
            });
            ctrl_for_abort.set_abort(join.abort_handle());
        }

        // Phase 3: await all needed in-flight blocks (respecting cancellation).
        for (idx, slot) in wait_slots {
            let data = slot.wait(cancel).await?;
            results[idx] = Some(data);
        }
        drop(wait_guards);

        // Assemble contiguous output buffer.
        let mut out = Vec::with_capacity(aligned_len as usize);
        for maybe_chunk in results {
            let chunk = maybe_chunk.ok_or_else(|| TmError::Internal("missing cache block".into()))?;
            out.extend_from_slice(&chunk);
        }

        // Phase 4: trigger bounded async prefetch of the next `prefetch_bytes`.
        let aligned_end = aligned_start.saturating_add(aligned_len);
        if allow_prefetch && self.prefetch_bytes() > 0 && aligned_end < file_size {
            self.spawn_prefetch(node_id, aligned_end, file_size);
        }

        Ok(out)
    }

    fn spawn_prefetch(&self, node_id: NodeId, start: u64, file_size: u64) {
        let pf_window = self.prefetch_bytes();
        if pf_window == 0 {
            return;
        }
        let len = pf_window.min(file_size.saturating_sub(start));
        let (pf_start, pf_len) = align_range_to_blocks(start, len, file_size);
        if pf_len == 0 {
            return;
        }
        // Skip spawning if every block in the prefetch window is already cached or in flight.
        let needs_fetch = {
            let cache = self.cache.lock().expect("cache lock poisoned");
            let inflight = self.in_flight.lock().expect("inflight lock poisoned");
            split_block_ranges(pf_start, pf_len).into_iter().any(|(off, _)| {
                let key = CacheKey {
                    node_id,
                    block_idx: block_index_for_offset(off),
                };
                !cache.peek(&key) && !inflight.contains_key(&key)
            })
        };
        if !needs_fetch {
            return;
        }
        let Ok(permit) = Arc::clone(&self.prefetch_sem).try_acquire_owned() else {
            return;
        };
        self.prefetch_requests.fetch_add(1, Ordering::Relaxed);
        let pf_id = self.next_prefetch_id.fetch_add(1, Ordering::Relaxed);
        let pf_cancel = CancelToken::new();
        {
            let mut guard = self
                .prefetch_cancels
                .lock()
                .expect("prefetch cancels lock poisoned");
            guard
                .entry(node_id)
                .or_default()
                .push((pf_id, pf_cancel.clone()));
        }
        let cache = self.clone();
        let pf_guard = PrefetchGuard {
            cancels: Arc::clone(&self.prefetch_cancels),
            node_id,
            id: pf_id,
        };
        tokio::spawn(async move {
            let _permit = permit;
            let _pf_guard = pf_guard;
            if let Err(err) = cache
                .fetch_aligned_internal(node_id, pf_start, pf_len, Some(&pf_cancel), false, file_size)
                .await
            {
                tracing::debug!(%node_id, pf_start, pf_len, error = %err, "read-ahead prefetch failed");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::port::{BoxFuture, DehydrationCandidate, RemoteNodeEntry};
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    struct CountingBackend {
        data: Vec<u8>,
        calls: AtomicUsize,
        delay: Duration,
    }

    impl CfBackendPort for CountingBackend {
        fn fetch_range(&self, _node_id: NodeId, offset: u64, len: u64) -> BoxFuture<Result<Vec<u8>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let delay = self.delay;
            let start = (offset as usize).min(self.data.len());
            let end = start.saturating_add(len as usize).min(self.data.len());
            let slice = self.data[start..end].to_vec();
            Box::pin(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                Ok(slice)
            })
        }
        fn list_children(&self, _p: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn stat_by_path(&self, _r: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
            Box::pin(async { Ok(None) })
        }
        fn on_local_dirty(&self, _r: &str, _s: u64, _m: i64) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_local_mkdir(&self, _r: &str) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_local_rename(&self, _o: &str, _n: &str) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_local_delete(&self, _r: &str, _d: bool) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_pin_state_changed(&self, _id: NodeId, _p: bool) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_access(&self, _id: NodeId, _b: u64) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn lru_dehydration_candidates(&self) -> BoxFuture<Result<Vec<DehydrationCandidate>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    fn make_pattern_bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn align_range_matches_256kib_blocks() {
        let size = 3 * BLOCK_SIZE + 500;
        assert_eq!(align_range_to_blocks(0, 0, size), (0, 0));
        assert_eq!(align_range_to_blocks(size, 10, size), (0, 0));
        assert_eq!(align_range_to_blocks(10, 20, size), (0, BLOCK_SIZE));
        assert_eq!(
            align_range_to_blocks(BLOCK_SIZE - 5, 10, size),
            (0, 2 * BLOCK_SIZE)
        );
        assert_eq!(
            align_range_to_blocks(3 * BLOCK_SIZE + 100, 10_000, size),
            (3 * BLOCK_SIZE, 500)
        );
    }

    #[tokio::test]
    async fn singleflight_coalesces_concurrent_misses() {
        let data = make_pattern_bytes(BLOCK_SIZE as usize * 2);
        let file_size = data.len() as u64;
        let backend = Arc::new(CountingBackend {
            data: data.clone(),
            calls: AtomicUsize::new(0),
            delay: Duration::from_millis(40),
        });
        let cache = ReadAheadCache::with_limits(backend.clone(), DEFAULT_MAX_CACHE_BYTES, 0);
        let node_id = NodeId::new();

        let (r1, r2, r3) = tokio::join!(
            cache.read_range(node_id, 100, 500, file_size, None),
            cache.read_range(node_id, 0, 1024, file_size, None),
            cache.read_range(node_id, 50_000, 100, file_size, None),
        );
        assert_eq!(r1.unwrap(), data[100..600]);
        assert_eq!(r2.unwrap(), data[0..1024]);
        assert_eq!(r3.unwrap(), data[50_000..50_100]);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
        assert!(cache.stats().coalesced_waits >= 2);
    }

    #[tokio::test]
    async fn lru_eviction_and_prefetch_behave_accurately() {
        let data = make_pattern_bytes(BLOCK_SIZE as usize * 5);
        let file_size = data.len() as u64;
        let backend = Arc::new(CountingBackend {
            data: data.clone(),
            calls: AtomicUsize::new(0),
            delay: Duration::ZERO,
        });
        // Hold at most 2 blocks (512 KiB); prefetch 2 blocks (512 KiB).
        let cache = ReadAheadCache::with_limits(
            backend.clone(),
            BLOCK_SIZE as usize * 2,
            BLOCK_SIZE * 2,
        );
        let node_id = NodeId::new();

        let out = cache.read_range(node_id, 0, 1024, file_size, None).await.unwrap();
        assert_eq!(out, data[..1024]);

        // Allow async prefetch to populate blocks 1 and 2, evicting block 0.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stats = cache.stats();
        assert!(stats.used_bytes <= BLOCK_SIZE as usize * 2);
        assert!(stats.prefetch_requests >= 1);
        assert!(stats.evictions >= 1);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancel_token_aborts_waiter_cleanly() {
        let data = make_pattern_bytes(BLOCK_SIZE as usize);
        let file_size = data.len() as u64;
        let backend = Arc::new(CountingBackend {
            data,
            calls: AtomicUsize::new(0),
            delay: Duration::from_millis(200),
        });
        let cache = ReadAheadCache::with_limits(backend, DEFAULT_MAX_CACHE_BYTES, 0);
        let tok = CancelToken::new();
        let tok_clone = tok.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tok_clone.cancel();
        });
        let err = cache
            .read_range(NodeId::new(), 0, 1024, file_size, Some(&tok))
            .await
            .unwrap_err();
        assert_eq!(err.error_code(), "cancelled");
    }

    #[tokio::test]
    async fn invalidate_node_prevents_stale_inflight_insert_and_cancels_prefetch() {
        let data = make_pattern_bytes(BLOCK_SIZE as usize * 3);
        let file_size = data.len() as u64;
        let backend = Arc::new(CountingBackend {
            data: data.clone(),
            calls: AtomicUsize::new(0),
            delay: Duration::from_millis(80),
        });
        let cache = ReadAheadCache::with_limits(backend, DEFAULT_MAX_CACHE_BYTES, BLOCK_SIZE * 2);
        let node_id = NodeId::new();
        let cache_inv = cache.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cache_inv.invalidate_node(node_id);
        });
        let err = cache
            .read_range(node_id, 0, 1024, file_size, None)
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());
        // Wait past the backend delay to verify stale block was never inserted.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(cache.stats().cached_blocks, 0);
    }

    struct ShortBackend;
    impl CfBackendPort for ShortBackend {
        fn fetch_range(&self, _id: NodeId, _o: u64, _l: u64) -> BoxFuture<Result<Vec<u8>>> {
            Box::pin(async { Ok(vec![1u8; 100]) }) // shorter than BLOCK_SIZE
        }
        fn list_children(&self, _p: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn stat_by_path(&self, _r: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
            Box::pin(async { Ok(None) })
        }
        fn on_local_dirty(&self, _r: &str, _s: u64, _m: i64) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_local_mkdir(&self, _r: &str) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_local_rename(&self, _o: &str, _n: &str) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_local_delete(&self, _r: &str, _d: bool) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn on_pin_state_changed(&self, _id: NodeId, _p: bool) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn record_access(&self, _id: NodeId, _b: u64) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn lru_dehydration_candidates(&self) -> BoxFuture<Result<Vec<DehydrationCandidate>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    #[tokio::test]
    async fn short_backend_read_errors_and_is_not_cached() {
        let cache = ReadAheadCache::with_limits(Arc::new(ShortBackend), DEFAULT_MAX_CACHE_BYTES, 0);
        let err = cache
            .read_range(NodeId::new(), 0, 1024, BLOCK_SIZE * 2, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("fewer bytes"));
        assert_eq!(cache.stats().cached_blocks, 0);
    }

    #[tokio::test]
    async fn cancelling_last_waiter_aborts_owned_run() {
        struct DropTrackBackend {
            started: Arc<tokio::sync::Notify>,
            dropped: Arc<AtomicBool>,
        }
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        impl CfBackendPort for DropTrackBackend {
            fn fetch_range(&self, _id: NodeId, _o: u64, _l: u64) -> BoxFuture<Result<Vec<u8>>> {
                let started = Arc::clone(&self.started);
                let flag = DropFlag(Arc::clone(&self.dropped));
                Box::pin(async move {
                    let _keep = flag;
                    started.notify_one();
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    Ok(vec![0u8; BLOCK_SIZE as usize])
                })
            }
            fn list_children(&self, _p: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn stat_by_path(&self, _r: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
                Box::pin(async { Ok(None) })
            }
            fn on_local_dirty(&self, _r: &str, _s: u64, _m: i64) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_local_mkdir(&self, _r: &str) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_local_rename(&self, _o: &str, _n: &str) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_local_delete(&self, _r: &str, _d: bool) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn on_pin_state_changed(&self, _id: NodeId, _p: bool) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn record_access(&self, _id: NodeId, _b: u64) -> BoxFuture<Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn lru_dehydration_candidates(&self) -> BoxFuture<Result<Vec<DehydrationCandidate>>> {
                Box::pin(async { Ok(Vec::new()) })
            }
        }

        let started = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let backend = Arc::new(DropTrackBackend {
            started: Arc::clone(&started),
            dropped: Arc::clone(&dropped),
        });
        let cache = ReadAheadCache::with_limits(backend, DEFAULT_MAX_CACHE_BYTES, 0);
        let tok = CancelToken::new();
        let tok2 = tok.clone();
        let c2 = cache.clone();
        let task = tokio::spawn(async move {
            c2.read_range(NodeId::new(), 0, 512, BLOCK_SIZE, Some(&tok2))
                .await
        });
        started.notified().await;
        tok.cancel();
        let err = task.await.unwrap().unwrap_err();
        assert_eq!(err.error_code(), "cancelled");
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn dynamic_set_read_ahead_bytes_updates_prefetch_window_immediately() {
        let data: Vec<u8> = (0..(BLOCK_SIZE * 6) as usize).map(|i| (i % 251) as u8).collect();
        let backend = Arc::new(CountingBackend {
            data,
            calls: AtomicUsize::new(0),
            delay: Duration::ZERO,
        });
        let cache = ReadAheadCache::with_limits(backend.clone(), (BLOCK_SIZE * 2) as usize, 0);
        assert_eq!(cache.prefetch_bytes(), 0);
        let id = NodeId::new();
        let _ = cache
            .read_range(id, 0, BLOCK_SIZE, BLOCK_SIZE * 6, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(cache.stats().prefetch_requests, 0);

        // Increase read-ahead dynamically beyond initial max_bytes -> grows capacity and prefetches.
        cache.set_read_ahead_bytes((BLOCK_SIZE * 4) as usize);
        assert_eq!(cache.prefetch_bytes(), BLOCK_SIZE * 4);
        assert!(cache.stats().max_bytes >= (BLOCK_SIZE * 4) as usize);

        let _ = cache
            .read_range(id, BLOCK_SIZE, BLOCK_SIZE, BLOCK_SIZE * 6, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(cache.stats().prefetch_requests >= 1);
    }
}
