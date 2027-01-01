//! In-memory transfer tracker with smoothed speed estimation and bounded `FloodWait` ring buffer.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use tm_core::{AccountId, NodeId, TransferDirection, TransferItem, TransferStatus};

/// Default maximum number of recent `FloodWaitEvent` entries kept in memory.
pub const DEFAULT_FLOOD_WAIT_CAPACITY: usize = 64;
/// Default maximum number of completed/failed transfers retained in memory.
pub const DEFAULT_TRANSFER_HISTORY_CAPACITY: usize = 256;
/// Exponential moving average smoothing factor for bytes/sec speed.
const SPEED_EMA_ALPHA: f64 = 0.35;

/// Recorded Telegram `FLOOD_WAIT` event stored in a bounded ring buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FloodWaitEvent {
    pub account_id: Option<AccountId>,
    pub operation: String,
    pub seconds: u64,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone)]
struct TrackedTransfer {
    item: TransferItem,
    last_sample_at: Instant,
    last_sample_bytes: u64,
    smoothed_bps: f64,
    terminal_seq: Option<u64>,
}

#[derive(Debug)]
struct TrackerInner {
    transfers: HashMap<String, TrackedTransfer>,
    transfer_history_cap: usize,
    next_terminal_seq: u64,
    flood_waits: VecDeque<FloodWaitEvent>,
    flood_wait_cap: usize,
}

/// Thread-safe tracker exposing active `TransferItem` rows and recent `FloodWait` events.
#[derive(Clone, Debug)]
pub struct TransferTracker {
    inner: Arc<Mutex<TrackerInner>>,
}

impl Default for TransferTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl TransferTracker {
    pub fn new() -> Self {
        Self::with_flood_wait_capacity(DEFAULT_FLOOD_WAIT_CAPACITY)
    }

    pub fn with_flood_wait_capacity(capacity: usize) -> Self {
        Self::with_capacities(DEFAULT_TRANSFER_HISTORY_CAPACITY, capacity)
    }

    pub fn with_capacities(transfer_history_cap: usize, flood_wait_cap: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(TrackerInner {
                transfers: HashMap::new(),
                transfer_history_cap: transfer_history_cap.max(1),
                next_terminal_seq: 1,
                flood_waits: VecDeque::with_capacity(flood_wait_cap.max(1)),
                flood_wait_cap: flood_wait_cap.max(1),
            })),
        }
    }

    /// Registers a new active transfer job.
    pub fn start_transfer(
        &self,
        id: impl Into<String>,
        node_id: Option<NodeId>,
        name: impl Into<String>,
        direction: TransferDirection,
        bytes_total: u64,
    ) {
        let id = id.into();
        let now_ms = unix_now_ms();
        let entry = TrackedTransfer {
            item: TransferItem {
                id: id.clone(),
                node_id,
                name: name.into(),
                direction,
                status: TransferStatus::Active,
                bytes_done: 0,
                bytes_total,
                speed_bps: 0,
                eta_secs: None,
                error: None,
                updated_at: now_ms,
            },
            last_sample_at: Instant::now(),
            last_sample_bytes: 0,
            smoothed_bps: 0.0,
            terminal_seq: None,
        };
        if let Ok(mut guard) = self.inner.lock() {
            guard.transfers.insert(id, entry);
        }
    }

    /// Updates transferred byte progress and recomputes smoothed bytes/sec and ETA.
    pub fn update_progress(&self, id: &str, bytes_done: u64) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let Some(entry) = guard.transfers.get_mut(id) else {
            return;
        };

        let now = Instant::now();
        let dt = now.saturating_duration_since(entry.last_sample_at).as_secs_f64();
        let clamped_done = bytes_done.min(entry.item.bytes_total.max(bytes_done));
        let delta = clamped_done.saturating_sub(entry.last_sample_bytes);

        if dt >= 0.05 && delta > 0 {
            let instant_bps = (delta as f64) / dt;
            if entry.smoothed_bps <= 0.0 {
                entry.smoothed_bps = instant_bps;
            } else {
                entry.smoothed_bps =
                    SPEED_EMA_ALPHA * instant_bps + (1.0 - SPEED_EMA_ALPHA) * entry.smoothed_bps;
            }
            entry.last_sample_at = now;
            entry.last_sample_bytes = clamped_done;
        }

        entry.item.bytes_done = clamped_done;
        entry.item.speed_bps = entry.smoothed_bps.round() as u64;
        entry.item.eta_secs = if entry.item.speed_bps > 0 && entry.item.bytes_total > clamped_done {
            Some((entry.item.bytes_total - clamped_done).div_ceil(entry.item.speed_bps))
        } else {
            None
        };
        entry.item.updated_at = unix_now_ms();
    }

    /// Marks an active transfer as completed and zeroes its instantaneous speed.
    pub fn complete_transfer(&self, id: &str) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let seq = guard.next_terminal_seq;
        let mut updated = false;
        if let Some(entry) = guard.transfers.get_mut(id) {
            entry.item.status = TransferStatus::Completed;
            entry.item.bytes_done = entry.item.bytes_total.max(entry.item.bytes_done);
            entry.item.speed_bps = 0;
            entry.item.eta_secs = Some(0);
            entry.item.error = None;
            entry.item.updated_at = unix_now_ms();
            entry.smoothed_bps = 0.0;
            entry.terminal_seq = Some(seq);
            updated = true;
        }
        if updated {
            guard.next_terminal_seq = seq.saturating_add(1);
            evict_terminal_transfers(&mut guard);
        }
    }

    /// Marks a transfer as failed with a human-readable error message.
    pub fn fail_transfer(&self, id: &str, error: impl Into<String>) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let seq = guard.next_terminal_seq;
        let mut updated = false;
        if let Some(entry) = guard.transfers.get_mut(id) {
            entry.item.status = TransferStatus::Failed;
            entry.item.speed_bps = 0;
            entry.item.eta_secs = None;
            entry.item.error = Some(error.into());
            entry.item.updated_at = unix_now_ms();
            entry.smoothed_bps = 0.0;
            entry.terminal_seq = Some(seq);
            updated = true;
        }
        if updated {
            guard.next_terminal_seq = seq.saturating_add(1);
            evict_terminal_transfers(&mut guard);
        }
    }

    /// Removes a transfer row completely (e.g. after UI dismiss or retention sweep).
    pub fn remove_transfer(&self, id: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.transfers.remove(id);
        }
    }

    /// Returns currently active/queued/paused transfers sorted by most recently updated first.
    pub fn active_transfers(&self) -> Vec<TransferItem> {
        let Ok(guard) = self.inner.lock() else {
            return Vec::new();
        };
        let mut items: Vec<TransferItem> = guard
            .transfers
            .values()
            .filter(|t| {
                matches!(
                    t.item.status,
                    TransferStatus::Queued | TransferStatus::Active | TransferStatus::Paused
                )
            })
            .map(|t| t.item.clone())
            .collect();
        items.sort_by(|a, b| b.updated_at.cmp(&a.updated_at).then_with(|| a.id.cmp(&b.id)));
        items
    }

    /// Returns all tracked transfers including recently completed and failed rows.
    pub fn all_transfers(&self) -> Vec<TransferItem> {
        let Ok(guard) = self.inner.lock() else {
            return Vec::new();
        };
        let mut items: Vec<TransferItem> = guard
            .transfers
            .values()
            .map(|t| t.item.clone())
            .collect();
        items.sort_by(|a, b| b.updated_at.cmp(&a.updated_at).then_with(|| a.id.cmp(&b.id)));
        items
    }

    /// Returns `(upload_speed_bps, download_speed_bps)` aggregated across active transfers.
    pub fn aggregate_speeds(&self) -> (u64, u64) {
        let Ok(guard) = self.inner.lock() else {
            return (0, 0);
        };
        let mut up = 0u64;
        let mut down = 0u64;
        for entry in guard.transfers.values() {
            if entry.item.status != TransferStatus::Active {
                continue;
            }
            match entry.item.direction {
                TransferDirection::Upload | TransferDirection::Compact => {
                    up = up.saturating_add(entry.item.speed_bps);
                }
                TransferDirection::Download => {
                    down = down.saturating_add(entry.item.speed_bps);
                }
                TransferDirection::Mirror => {}
            }
        }
        (up, down)
    }

    /// Appends a `FloodWait` event to the bounded ring buffer, evicting the oldest if full.
    pub fn record_flood_wait(
        &self,
        account_id: Option<AccountId>,
        operation: impl Into<String>,
        seconds: u64,
    ) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        if guard.flood_waits.len() >= guard.flood_wait_cap {
            guard.flood_waits.pop_front();
        }
        guard.flood_waits.push_back(FloodWaitEvent {
            account_id,
            operation: operation.into(),
            seconds,
            timestamp_ms: unix_now_ms(),
        });
    }

    /// Returns recorded `FloodWait` events oldest-to-newest.
    pub fn recent_flood_waits(&self) -> Vec<FloodWaitEvent> {
        let Ok(guard) = self.inner.lock() else {
            return Vec::new();
        };
        guard.flood_waits.iter().cloned().collect()
    }

    /// Clears the `FloodWait` ring buffer.
    pub fn clear_flood_waits(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.flood_waits.clear();
        }
    }
}

fn evict_terminal_transfers(inner: &mut TrackerInner) {
    let mut terminal: Vec<(u64, String)> = inner
        .transfers
        .iter()
        .filter(|(_, t)| {
            matches!(
                t.item.status,
                TransferStatus::Completed | TransferStatus::Failed
            )
        })
        .map(|(id, t)| (t.terminal_seq.unwrap_or(0), id.clone()))
        .collect();
    if terminal.len() <= inner.transfer_history_cap {
        return;
    }
    let to_remove = terminal.len() - inner.transfer_history_cap;
    terminal.sort_by_key(|(seq, _)| *seq);
    for (_, id) in terminal.into_iter().take(to_remove) {
        inner.transfers.remove(&id);
    }
}

#[inline]
pub(crate) fn unix_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn tracks_active_transfers_and_smoothed_speeds() {
        let tracker = TransferTracker::new();
        tracker.start_transfer("u1", None, "video.mp4", TransferDirection::Upload, 1_000_000);
        tracker.start_transfer("d1", None, "doc.pdf", TransferDirection::Download, 500_000);
        assert_eq!(tracker.active_transfers().len(), 2);

        std::thread::sleep(Duration::from_millis(65));
        tracker.update_progress("u1", 200_000);
        tracker.update_progress("d1", 100_000);

        let (up, down) = tracker.aggregate_speeds();
        assert!(up > 0);
        assert!(down > 0);

        let active = tracker.active_transfers();
        let u1 = active.iter().find(|t| t.id == "u1").unwrap();
        assert_eq!(u1.bytes_done, 200_000);
        assert!(u1.eta_secs.is_some());

        tracker.complete_transfer("u1");
        assert_eq!(tracker.active_transfers().len(), 1);
        assert_eq!(tracker.all_transfers().len(), 2);
        let (up2, _) = tracker.aggregate_speeds();
        assert_eq!(up2, 0);

        tracker.fail_transfer("d1", "network dropped");
        assert!(tracker.active_transfers().is_empty());
        let d1 = tracker
            .all_transfers()
            .into_iter()
            .find(|t| t.id == "d1")
            .unwrap();
        assert_eq!(d1.status, TransferStatus::Failed);
        assert_eq!(d1.error.as_deref(), Some("network dropped"));
    }

    #[test]
    fn flood_wait_ring_buffer_is_bounded() {
        let tracker = TransferTracker::with_flood_wait_capacity(3);
        let acc = AccountId::new();
        for i in 1..=5 {
            tracker.record_flood_wait(Some(acc), format!("op-{i}"), i);
        }
        let events = tracker.recent_flood_waits();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].operation, "op-3");
        assert_eq!(events[1].operation, "op-4");
        assert_eq!(events[2].operation, "op-5");

        tracker.clear_flood_waits();
        assert!(tracker.recent_flood_waits().is_empty());
    }

    #[test]
    fn evicts_oldest_terminal_transfers_and_keeps_active_ones() {
        let tracker = TransferTracker::with_capacities(3, 4);
        tracker.start_transfer("active-1", None, "live.bin", TransferDirection::Upload, 100);
        for i in 1..=5 {
            let id = format!("job-{i}");
            tracker.start_transfer(&id, None, &id, TransferDirection::Upload, 10);
            if i % 2 == 0 {
                tracker.fail_transfer(&id, "boom");
            } else {
                tracker.complete_transfer(&id);
            }
        }
        let all = tracker.all_transfers();
        assert_eq!(all.len(), 4);
        let ids: Vec<String> = all.into_iter().map(|t| t.id).collect();
        assert!(ids.contains(&"active-1".to_string()));
        assert!(!ids.contains(&"job-1".to_string()));
        assert!(!ids.contains(&"job-2".to_string()));
        assert!(ids.contains(&"job-3".to_string()));
        assert!(ids.contains(&"job-4".to_string()));
        assert!(ids.contains(&"job-5".to_string()));
    }
}
