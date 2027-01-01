//! Echo suppression guard so remote-sync placeholder mutations do not re-trigger dirty uploads.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Default post-operation grace window kept after an [`EchoGuard`] drops.
pub const DEFAULT_ECHO_GRACE: Duration = Duration::from_millis(1500);

#[derive(Debug, Clone, Copy)]
struct Entry {
    active: u32,
    expires_at: Instant,
}

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<String, Entry>,
    dir_entries: HashMap<String, Entry>,
}

/// Normalizes a relative path into a case-insensitive slash-separated lookup key.
pub fn normalize_echo_key(rel_path: &str) -> String {
    rel_path
        .replace('\\', "/")
        .trim_matches('/')
        .to_lowercase()
}

/// Thread-safe path suppression registry shared by remote-sync helpers, `CfApi` callbacks, and the watcher.
#[derive(Debug, Clone, Default)]
pub struct EchoSuppressor {
    inner: Arc<Mutex<Inner>>,
}

impl EchoSuppressor {
    /// Creates an empty echo suppressor.
    pub fn new() -> Self {
        Self::default()
    }

    /// Suppresses `rel_path` while the returned [`EchoGuard`] is alive and for `grace` after it drops.
    pub fn suppress(&self, rel_path: &str, grace: Duration) -> EchoGuard {
        self.suppress_inner(rel_path, grace, false)
    }

    /// Suppresses directory `rel_path` and all of its descendants while the returned [`EchoGuard`]
    /// is alive and for `grace` after it drops.
    pub fn suppress_dir(&self, rel_path: &str, grace: Duration) -> EchoGuard {
        self.suppress_inner(rel_path, grace, true)
    }

    fn suppress_inner(&self, rel_path: &str, grace: Duration, is_dir: bool) -> EchoGuard {
        let key = normalize_echo_key(rel_path);
        if !key.is_empty() {
            let mut guard = self.inner.lock().expect("echo lock poisoned");
            let now = Instant::now();
            prune_expired(&mut guard, now);
            let map = if is_dir {
                &mut guard.dir_entries
            } else {
                &mut guard.entries
            };
            let entry = map.entry(key.clone()).or_insert(Entry {
                active: 0,
                expires_at: now + grace,
            });
            entry.active = entry.active.saturating_add(1);
            entry.expires_at = entry.expires_at.max(now + grace);
        }
        EchoGuard {
            inner: Arc::clone(&self.inner),
            key,
            grace,
            is_dir,
        }
    }

    /// Suppresses `rel_path` for `ttl` without returning a guard.
    pub fn suppress_for(&self, rel_path: &str, ttl: Duration) {
        let key = normalize_echo_key(rel_path);
        if key.is_empty() {
            return;
        }
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        let now = Instant::now();
        prune_expired(&mut guard, now);
        let entry = guard.entries.entry(key).or_insert(Entry {
            active: 0,
            expires_at: now + ttl,
        });
        entry.expires_at = entry.expires_at.max(now + ttl);
    }

    /// Suppresses directory `rel_path` and its descendants for `ttl` without returning a guard.
    pub fn suppress_dir_for(&self, rel_path: &str, ttl: Duration) {
        let key = normalize_echo_key(rel_path);
        if key.is_empty() {
            return;
        }
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        let now = Instant::now();
        prune_expired(&mut guard, now);
        let entry = guard.dir_entries.entry(key).or_insert(Entry {
            active: 0,
            expires_at: now + ttl,
        });
        entry.expires_at = entry.expires_at.max(now + ttl);
    }

    /// Returns `true` if `rel_path` (or any suppressed ancestor directory) is currently suppressed.
    pub fn is_suppressed(&self, rel_path: &str) -> bool {
        let key = normalize_echo_key(rel_path);
        if key.is_empty() {
            return false;
        }
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        let now = Instant::now();
        prune_expired(&mut guard, now);
        if guard
            .entries
            .get(&key)
            .is_some_and(|e| e.active > 0 || e.expires_at > now)
        {
            return true;
        }
        guard.dir_entries.iter().any(|(prefix, entry)| {
            (entry.active > 0 || entry.expires_at > now)
                && (key == *prefix
                    || key
                        .strip_prefix(prefix.as_str())
                        .is_some_and(|rest| rest.starts_with('/')))
        })
    }

    /// Removes expired entries immediately.
    pub fn clear_expired(&self) {
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        prune_expired(&mut guard, Instant::now());
    }
}

fn prune_expired(inner: &mut Inner, now: Instant) {
    inner.entries.retain(|_, v| v.active > 0 || v.expires_at > now);
    inner
        .dir_entries
        .retain(|_, v| v.active > 0 || v.expires_at > now);
}

/// RAII guard keeping a relative path suppressed for the operation duration plus a trailing grace period.
#[derive(Debug)]
pub struct EchoGuard {
    inner: Arc<Mutex<Inner>>,
    key: String,
    grace: Duration,
    is_dir: bool,
}

impl Drop for EchoGuard {
    fn drop(&mut self) {
        if self.key.is_empty() {
            return;
        }
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        let map = if self.is_dir {
            &mut guard.dir_entries
        } else {
            &mut guard.entries
        };
        if let Some(entry) = map.get_mut(&self.key) {
            entry.active = entry.active.saturating_sub(1);
            let now = Instant::now();
            let deadline = now + self.grace;
            entry.expires_at = entry.expires_at.max(deadline);
            if entry.active == 0 && entry.expires_at <= now {
                map.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_suppresses_case_insensitively_and_keeps_grace() {
        let sup = EchoSuppressor::new();
        {
            let _g = sup.suppress(r"\Docs\Report.PDF", Duration::from_millis(80));
            assert!(sup.is_suppressed("docs/report.pdf"));
            assert!(sup.is_suppressed("DOCS\\REPORT.PDF"));
            assert!(!sup.is_suppressed("docs/other.pdf"));
        }
        // Still suppressed during grace window after drop.
        assert!(sup.is_suppressed("docs/report.pdf"));
        std::thread::sleep(Duration::from_millis(120));
        assert!(!sup.is_suppressed("docs/report.pdf"));
    }

    #[test]
    fn overlapping_guards_do_not_expire_early() {
        let sup = EchoSuppressor::new();
        let g1 = sup.suppress("a/b.bin", Duration::from_millis(20));
        let g2 = sup.suppress("a/b.bin", Duration::from_millis(20));
        drop(g1);
        std::thread::sleep(Duration::from_millis(40));
        // g2 is still held active.
        assert!(sup.is_suppressed("a/b.bin"));
        drop(g2);
        std::thread::sleep(Duration::from_millis(40));
        assert!(!sup.is_suppressed("a/b.bin"));
    }

    #[test]
    fn dir_guard_suppresses_descendants_without_prefix_collisions() {
        let sup = EchoSuppressor::new();
        {
            let _g = sup.suppress_dir(r"\Docs\Sub", Duration::from_millis(60));
            assert!(sup.is_suppressed("docs/sub"));
            assert!(sup.is_suppressed("docs/sub/file.txt"));
            assert!(sup.is_suppressed(r"DOCS\SUB\nested\a.bin"));
            assert!(!sup.is_suppressed("docs/sub2/file.txt"));
            assert!(!sup.is_suppressed("docs/subtitle.txt"));
        }
        assert!(sup.is_suppressed("docs/sub/file.txt"));
        std::thread::sleep(Duration::from_millis(90));
        assert!(!sup.is_suppressed("docs/sub/file.txt"));
    }

    #[test]
    fn zero_grace_exact_guard_never_suppresses_children_or_lingers_after_drop() {
        let sup = EchoSuppressor::new();
        {
            let _g = sup.suppress("MyDocs", Duration::ZERO);
            assert!(sup.is_suppressed("mydocs"));
            assert!(!sup.is_suppressed("mydocs/a.txt"));
            assert!(!sup.is_suppressed("mydocs/nested/b.txt"));
        }
        // Immediately unsuppressed after drop (zero trailing grace).
        assert!(!sup.is_suppressed("mydocs"));
        assert!(!sup.is_suppressed("mydocs/a.txt"));
    }
}
