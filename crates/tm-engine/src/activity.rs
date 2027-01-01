//! Bounded RAM-only recent activity ring buffer with anti-spam coalescing.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use tm_core::{ActivityEntry, ActivityKind, NodeId};

use crate::time_util::unix_now_ms;

/// Default maximum retained activity rows in RAM.
pub const DEFAULT_ACTIVITY_CAPACITY: usize = 200;
/// Default coalescing window for repeated identical events (milliseconds).
pub const DEFAULT_COALESCE_WINDOW_MS: i64 = 3_000;

/// Thread-safe, strictly in-memory activity feed (zero disk writes).
pub struct ActivityLog {
    entries: Mutex<VecDeque<ActivityEntry>>,
    capacity: usize,
    coalesce_window_ms: i64,
    next_id: AtomicU64,
}

impl Default for ActivityLog {
    fn default() -> Self {
        Self::new(DEFAULT_ACTIVITY_CAPACITY)
    }
}

impl ActivityLog {
    /// Creates an activity ring buffer retaining at most `capacity` entries.
    pub fn new(capacity: usize) -> Self {
        Self::with_coalesce_window(capacity, DEFAULT_COALESCE_WINDOW_MS)
    }

    /// Creates an activity ring buffer with an explicit coalescing window in milliseconds.
    pub fn with_coalesce_window(capacity: usize, coalesce_window_ms: i64) -> Self {
        let cap = capacity.max(1);
        Self {
            entries: Mutex::new(VecDeque::with_capacity(cap)),
            capacity: cap,
            coalesce_window_ms: coalesce_window_ms.max(0),
            next_id: AtomicU64::new(1),
        }
    }

    /// Records an activity entry, coalescing consecutive duplicates inside the coalescing window.
    pub fn record(
        &self,
        kind: ActivityKind,
        title: impl Into<String>,
        detail: Option<String>,
        node_id: Option<NodeId>,
    ) {
        self.record_at(kind, title, detail, node_id, unix_now_ms());
    }

    /// Records an activity entry at an explicit Unix millisecond timestamp.
    pub fn record_at(
        &self,
        kind: ActivityKind,
        title: impl Into<String>,
        detail: Option<String>,
        node_id: Option<NodeId>,
        timestamp: i64,
    ) {
        let title = title.into();
        let Ok(mut guard) = self.entries.lock() else {
            return;
        };

        if let Some(back) = guard.back_mut()
            && back.kind == kind
            && back.title == title
            && back.node_id == node_id
            && timestamp.saturating_sub(back.timestamp) <= self.coalesce_window_ms
        {
            back.timestamp = timestamp;
            back.detail = detail;
            return;
        }

        if guard.len() >= self.capacity {
            guard.pop_front();
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        guard.push_back(ActivityEntry {
            id: format!("act-{id}"),
            kind,
            title,
            detail,
            node_id,
            timestamp,
        });
    }

    /// Returns up to `limit` most recent entries, newest first.
    pub fn list(&self, limit: usize) -> Vec<ActivityEntry> {
        let Ok(guard) = self.entries.lock() else {
            return Vec::new();
        };
        guard.iter().rev().take(limit).cloned().collect()
    }

    /// Returns the number of entries currently stored in memory.
    pub fn len(&self) -> usize {
        self.entries.lock().map(|g| g.len()).unwrap_or(0)
    }

    /// Returns `true` if no entries are stored.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clears all entries from memory.
    pub fn clear(&self) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.clear();
        }
    }
}
