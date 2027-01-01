//! Event-driven [`LocalSyncManager`] backed by `notify` + `notify-debouncer-mini` (1.5 s debounce).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use notify::RecursiveMode;
use notify_debouncer_mini::{
    Config as DebounceConfig, DebouncedEvent, DebouncedEventBatch, DebouncedEventKind, Debouncer,
    new_debouncer_opt,
};
use tm_core::{
    DEFAULT_LOCAL_SYNC_DEBOUNCE_MS, DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS, IgnoreMatcher, Result,
    SyncFolderMode, SyncFolderPair, SyncPairId, TmError, format_conflict_filename,
};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, watch};

use crate::backend::{
    LocalSyncBackend, LocalSyncConflictKind, LocalSyncConflictRecord, RemoteEntryMeta,
    SyncEntryState,
};
use crate::status::{LocalSyncStatusSnapshot, PairSyncStatus, ReconcileReport};

/// Timestamp tolerance (ms) ONLY for baseline-less cross-FS comparison (`loc.mtime_ms` vs `rem.mtime_ms`).
const MTIME_TOLERANCE_MS: i64 = 2_000;
/// Base cushion added on top of `2 * debounce_ms` (notify batch_mode max delay) to swallow watcher echoes.
const ECHO_GRACE_CUSHION_MS: u64 = 1_500;
/// Internal staging pattern always ignored even if the user clears all global ignore patterns.
const INTERNAL_DOWNLOAD_TMP_PATTERN: &str = "*.tm2dl.tmp";
/// Maximum attempts when disambiguating same-day conflict copy filenames.
const MAX_CONFLICT_SUFFIX_ATTEMPTS: u32 = 10_000;

/// Configuration for [`LocalSyncManager`].
#[derive(Debug, Clone)]
pub struct LocalSyncConfig {
    /// Cloud Filter Sync Root (rejected as overlapping target for Local Folder Sync).
    pub sync_root: PathBuf,
    /// TeleMount data/staging dir (rejected as overlapping target for Local Folder Sync).
    pub data_dir: PathBuf,
    /// Debounce interval for `ReadDirectoryChangesW` events (default: 1500 ms).
    pub debounce_ms: u64,
    /// Device name embedded into deterministic conflict copy filenames.
    pub device_name: String,
}

impl LocalSyncConfig {
    pub fn new(sync_root: PathBuf, data_dir: PathBuf, device_name: String) -> Self {
        Self {
            sync_root,
            data_dir,
            debounce_ms: DEFAULT_LOCAL_SYNC_DEBOUNCE_MS,
            device_name,
        }
    }
}

#[derive(Clone)]
struct RegisteredPair {
    pair: SyncFolderPair,
    ignore: Arc<IgnoreMatcher>,
    status: PairSyncStatus,
}

#[derive(Clone, Copy)]
struct EchoEntry {
    active: u32,
    expires_at: Instant,
}

#[derive(Default)]
struct EchoInner {
    entries: HashMap<String, EchoEntry>,
}

/// Refcounted echo suppressor whose trailing TTL starts strictly *after* I/O completes.
#[derive(Clone, Default)]
struct EchoMap {
    inner: Arc<Mutex<EchoInner>>,
}

impl EchoMap {
    fn suppress(&self, abs_path: &Path, grace: Duration) -> LocalEchoGuard {
        let key = normalize_abs_key(abs_path);
        if !key.is_empty() {
            let mut guard = self.inner.lock().expect("echo lock poisoned");
            let now = Instant::now();
            guard.entries.retain(|_, v| v.active > 0 || v.expires_at > now);
            let entry = guard.entries.entry(key.clone()).or_insert(EchoEntry {
                active: 0,
                expires_at: now + grace,
            });
            entry.active = entry.active.saturating_add(1);
            entry.expires_at = entry.expires_at.max(now + grace);
        }
        LocalEchoGuard {
            inner: Arc::clone(&self.inner),
            key,
            grace,
        }
    }

    fn is_suppressed(&self, abs_path: &Path) -> bool {
        let key = normalize_abs_key(abs_path);
        if key.is_empty() {
            return false;
        }
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        let now = Instant::now();
        guard.entries.retain(|_, v| v.active > 0 || v.expires_at > now);
        guard
            .entries
            .get(&key)
            .is_some_and(|v| v.active > 0 || v.expires_at > now)
    }
}

struct LocalEchoGuard {
    inner: Arc<Mutex<EchoInner>>,
    key: String,
    grace: Duration,
}

impl Drop for LocalEchoGuard {
    fn drop(&mut self) {
        if self.key.is_empty() {
            return;
        }
        let mut guard = self.inner.lock().expect("echo lock poisoned");
        if let Some(entry) = guard.entries.get_mut(&self.key) {
            entry.active = entry.active.saturating_sub(1);
            entry.expires_at = entry.expires_at.max(Instant::now() + self.grace);
        }
    }
}

#[derive(Clone, Copy)]
struct LocalFsEntry {
    is_dir: bool,
    size: u64,
    mtime_ms: i64,
}

#[derive(Clone)]
struct SharedState {
    backend: Arc<dyn LocalSyncBackend>,
    config: Arc<Mutex<LocalSyncConfig>>,
    global_ignore_patterns: Arc<Mutex<Vec<String>>>,
    pairs: Arc<Mutex<HashMap<SyncPairId, RegisteredPair>>>,
    echo: EchoMap,
    paused: Arc<AtomicBool>,
    sync_lock: Arc<AsyncMutex<()>>,
    debouncer: Arc<Mutex<Option<Debouncer<notify::RecommendedWatcher>>>>,
    watched_paths: Arc<Mutex<HashSet<PathBuf>>>,
    rescan_pending: Arc<AtomicBool>,
    rescan_running: Arc<AtomicBool>,
    remote_dirty_pairs: Arc<Mutex<HashSet<SyncPairId>>>,
    remote_reconcile_running: Arc<AtomicBool>,
    status_tx: watch::Sender<LocalSyncStatusSnapshot>,
}

impl SharedState {
    /// Computes echo suppression grace exceeding `notify-debouncer-mini` `batch_mode` max delay (`2 * debounce_ms + 1500ms`).
    fn echo_grace(&self) -> Duration {
        let debounce_ms = self
            .config
            .lock()
            .expect("config lock poisoned")
            .debounce_ms;
        Duration::from_millis(
            debounce_ms
                .saturating_mul(2)
                .saturating_add(ECHO_GRACE_CUSHION_MS),
        )
    }

    /// Suppresses `abs`'s parent and any newly created ancestor directories up to `pair_root`,
    /// then creates missing parent directories so `create_dir_all` / `rename` echoes are swallowed.
    fn suppress_parent_and_create_dirs(
        &self,
        pair_root: &Path,
        abs: &Path,
        grace: Duration,
    ) -> Result<Vec<LocalEchoGuard>> {
        let Some(parent) = abs.parent() else {
            return Ok(Vec::new());
        };
        let root_key = normalize_abs_key(pair_root);
        let mut to_suppress = Vec::new();
        let mut cur = parent.to_path_buf();
        while normalize_abs_key(&cur) != root_key {
            let existed = cur.exists();
            to_suppress.push(cur.clone());
            if existed {
                break;
            }
            if !cur.pop() {
                break;
            }
        }
        let mut guards = Vec::with_capacity(to_suppress.len());
        for dir in to_suppress {
            guards.push(self.echo.suppress(&dir, grace));
        }
        std::fs::create_dir_all(parent)?;
        Ok(guards)
    }

    /// Suppresses `abs`'s immediate parent (if inside `pair_root`) so file unlink/rename metadata
    /// updates on the parent directory do not trigger unnecessary sibling tree walks.
    fn suppress_immediate_parent(
        &self,
        pair_root: &Path,
        abs: &Path,
        grace: Duration,
    ) -> Option<LocalEchoGuard> {
        let parent = abs.parent()?;
        if normalize_abs_key(parent) == normalize_abs_key(pair_root) {
            return None;
        }
        Some(self.echo.suppress(parent, grace))
    }
    fn emit_status(&self) {
        let pairs_guard = self.pairs.lock().expect("pairs lock poisoned");
        let paused = self.paused.load(Ordering::Acquire);
        let mut pairs: Vec<PairSyncStatus> = pairs_guard
            .values()
            .map(|p| p.status.clone())
            .collect();
        pairs.sort_by(|a, b| a.label.cmp(&b.label).then_with(|| a.pair_id.cmp(&b.pair_id)));
        let watching_pairs = if paused {
            0
        } else {
            pairs.iter().filter(|p| p.enabled).count()
        };
        let active_syncs = pairs.iter().filter(|p| p.syncing).count();
        let _ = self.status_tx.send(LocalSyncStatusSnapshot {
            paused,
            watching_pairs,
            active_syncs,
            pairs,
        });
    }

    fn set_pair_syncing(&self, pair_id: SyncPairId, syncing: bool) {
        let mut pairs = self.pairs.lock().expect("pairs lock poisoned");
        if let Some(entry) = pairs.get_mut(&pair_id) {
            entry.status.syncing = syncing;
        }
        drop(pairs);
        self.emit_status();
    }

    fn set_pair_error(&self, pair_id: SyncPairId, err: Option<String>) {
        let mut pairs = self.pairs.lock().expect("pairs lock poisoned");
        if let Some(entry) = pairs.get_mut(&pair_id) {
            entry.status.last_error = err.clone();
            entry.pair.last_error = err;
        }
        drop(pairs);
        self.emit_status();
    }

    fn record_pair_report(&self, pair_id: SyncPairId, report: &ReconcileReport) {
        let mut pairs = self.pairs.lock().expect("pairs lock poisoned");
        if let Some(entry) = pairs.get_mut(&pair_id) {
            entry.pair.last_scan_at = Some(report.completed_at);
            entry.status.last_scan_at = Some(report.completed_at);
            entry.status.uploaded = entry.status.uploaded.saturating_add(report.uploaded);
            entry.status.downloaded = entry.status.downloaded.saturating_add(report.downloaded);
            entry.status.deleted_remote = entry
                .status
                .deleted_remote
                .saturating_add(report.deleted_remote);
            entry.status.deleted_local = entry
                .status
                .deleted_local
                .saturating_add(report.deleted_local);
            entry.status.conflicts = entry.status.conflicts.saturating_add(report.conflicts);
            entry.status.dedup_hits = entry.status.dedup_hits.saturating_add(report.dedup_hits);
            entry.status.last_error = report.errors.first().cloned();
            entry.pair.last_error = entry.status.last_error.clone();
        }
        drop(pairs);
        self.emit_status();
    }

    fn is_pair_active(&self, pair_id: SyncPairId) -> bool {
        if self.paused.load(Ordering::Acquire) {
            return false;
        }
        self.pairs
            .lock()
            .expect("pairs lock poisoned")
            .get(&pair_id)
            .is_some_and(|p| p.pair.enabled)
    }

    fn watch_path_if_active(&self, path: &Path) {
        if !path.is_dir() {
            return;
        }
        let mut deb_guard = self.debouncer.lock().expect("debouncer lock poisoned");
        let Some(deb) = deb_guard.as_mut() else {
            return;
        };
        let mut watched = self.watched_paths.lock().expect("watched lock poisoned");
        if watched.contains(path) {
            return;
        }
        if let Err(err) = deb.watcher().watch(path, RecursiveMode::Recursive) {
            tracing::warn!(path = %path.display(), error = %err, "failed to watch local sync folder");
        } else {
            watched.insert(path.to_path_buf());
        }
    }

    fn unwatch_path_if_active(&self, path: &Path) {
        let mut deb_guard = self.debouncer.lock().expect("debouncer lock poisoned");
        let mut watched = self.watched_paths.lock().expect("watched lock poisoned");
        if watched.remove(path)
            && let Some(deb) = deb_guard.as_mut()
        {
            let _ = deb.watcher().unwatch(path);
        }
    }

    fn prune_dead_roots(&self, reason: &str) {
        let watched_list: Vec<PathBuf> = self
            .watched_paths
            .lock()
            .expect("watched lock poisoned")
            .iter()
            .cloned()
            .collect();
        let dead_roots: Vec<PathBuf> = watched_list
            .into_iter()
            .filter(|p| !p.is_dir())
            .collect();
        if dead_roots.is_empty() {
            return;
        }
        for dead in &dead_roots {
            self.unwatch_path_if_active(dead);
        }
        let dead_keys: HashSet<String> = dead_roots.iter().map(|p| normalize_abs_key(p)).collect();
        let mut pairs = self.pairs.lock().expect("pairs lock poisoned");
        for entry in pairs.values_mut() {
            if dead_keys.contains(&normalize_abs_key(&entry.pair.local_path)) {
                let msg = format!(
                    "watched folder unavailable ('{}'): {reason}",
                    entry.pair.local_path.display()
                );
                entry.status.last_error = Some(msg.clone());
                entry.pair.last_error = Some(msg);
            }
        }
        drop(pairs);
        self.emit_status();
    }

    /// Recovers from transient `notify` watcher errors where `notify` internally unwatched a root
    /// even though the directory still exists on disk.
    fn recover_watcher_paths(&self, err_paths: &[PathBuf], reason: &str) {
        if !err_paths.is_empty() {
            let err_keys: HashSet<String> = err_paths.iter().map(|p| normalize_abs_key(p)).collect();
            let to_reset: Vec<PathBuf> = {
                let watched = self.watched_paths.lock().expect("watched lock poisoned");
                watched
                    .iter()
                    .filter(|w| {
                        let wk = normalize_abs_key(w);
                        err_keys.iter().any(|ek| {
                            *ek == wk
                                || ek.strip_prefix(&wk).is_some_and(|r| r.starts_with('/'))
                                || wk.strip_prefix(ek).is_some_and(|r| r.starts_with('/'))
                        })
                    })
                    .cloned()
                    .collect()
            };
            for path in to_reset {
                self.unwatch_path_if_active(&path);
                if path.is_dir() && !self.paused.load(Ordering::Acquire) {
                    self.watch_path_if_active(&path);
                }
            }
            for p in err_paths {
                self.unwatch_path_if_active(p);
                if p.is_dir() && !self.paused.load(Ordering::Acquire) {
                    let is_enabled_root = self
                        .pairs
                        .lock()
                        .expect("pairs lock poisoned")
                        .values()
                        .any(|reg| {
                            reg.pair.enabled
                                && normalize_abs_key(&reg.pair.local_path) == normalize_abs_key(p)
                        });
                    if is_enabled_root {
                        self.watch_path_if_active(p);
                    }
                }
            }
        }
        self.prune_dead_roots(reason);
    }
}

/// Manages event-driven Local Folder Sync pairs with zero idle polling.
pub struct LocalSyncManager {
    state: SharedState,
    rt_handle: Mutex<Option<Handle>>,
    status_rx: watch::Receiver<LocalSyncStatusSnapshot>,
}

impl LocalSyncManager {
    /// Creates a new manager without starting filesystem watching yet.
    ///
    /// Seeds `global_ignore_patterns` with [`DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS`] so removing
    /// any default pattern (e.g. `*.bak`) via [`Self::set_global_ignore_patterns`] takes effect.
    pub fn new(backend: Arc<dyn LocalSyncBackend>, config: LocalSyncConfig) -> Self {
        let (status_tx, status_rx) = watch::channel(LocalSyncStatusSnapshot::default());
        let initial_globals: Vec<String> = DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        Self {
            state: SharedState {
                backend,
                config: Arc::new(Mutex::new(config)),
                global_ignore_patterns: Arc::new(Mutex::new(initial_globals)),
                pairs: Arc::new(Mutex::new(HashMap::new())),
                echo: EchoMap::default(),
                paused: Arc::new(AtomicBool::new(false)),
                sync_lock: Arc::new(AsyncMutex::new(())),
                debouncer: Arc::new(Mutex::new(None)),
                watched_paths: Arc::new(Mutex::new(HashSet::new())),
                rescan_pending: Arc::new(AtomicBool::new(false)),
                rescan_running: Arc::new(AtomicBool::new(false)),
                remote_dirty_pairs: Arc::new(Mutex::new(HashSet::new())),
                remote_reconcile_running: Arc::new(AtomicBool::new(false)),
                status_tx,
            },
            rt_handle: Mutex::new(None),
            status_rx,
        }
    }

    /// Validates that `local_path` is an absolute existing directory and does not overlap
    /// `sync_root` or `data_dir`.
    pub fn validate_pair_path(&self, local_path: &Path) -> Result<()> {
        self.validate_pair_path_inner(local_path, true)
    }

    fn validate_pair_path_inner(&self, local_path: &Path, require_existing_dir: bool) -> Result<()> {
        if local_path.as_os_str().is_empty() {
            return Err(TmError::InvalidPath("local sync path cannot be empty".into()));
        }
        if !local_path.is_absolute() {
            return Err(TmError::InvalidPath(format!(
                "local sync path must be absolute: '{}'",
                local_path.display()
            )));
        }
        let cfg = self.state.config.lock().expect("config lock poisoned");
        if !cfg.sync_root.as_os_str().is_empty()
            && paths_overlap_canonical(local_path, &cfg.sync_root)
        {
            return Err(TmError::LoopDetected(format!(
                "'{}' overlaps Sync Root '{}'",
                local_path.display(),
                cfg.sync_root.display()
            )));
        }
        if !cfg.data_dir.as_os_str().is_empty()
            && paths_overlap_canonical(local_path, &cfg.data_dir)
        {
            return Err(TmError::LoopDetected(format!(
                "'{}' overlaps TeleMount data directory '{}'",
                local_path.display(),
                cfg.data_dir.display()
            )));
        }
        drop(cfg);
        if require_existing_dir && !local_path.is_dir() {
            return Err(TmError::InvalidPath(format!(
                "local sync path must be an existing directory: '{}'",
                local_path.display()
            )));
        }
        Ok(())
    }

    /// Updates `sync_root` and `data_dir` used for loop-overlap validation and re-validates all
    /// existing pairs, disabling and unwatching any pair that now overlaps a protected directory.
    pub fn update_protected_paths(&self, sync_root: PathBuf, data_dir: PathBuf) {
        {
            let mut cfg = self.state.config.lock().expect("config lock poisoned");
            cfg.sync_root = sync_root.clone();
            cfg.data_dir = data_dir.clone();
        }
        let mut to_unwatch = Vec::new();
        {
            let mut pairs = self.state.pairs.lock().expect("pairs lock poisoned");
            for entry in pairs.values_mut() {
                let overlaps_sr = !sync_root.as_os_str().is_empty()
                    && paths_overlap_canonical(&entry.pair.local_path, &sync_root);
                let overlaps_dd = !data_dir.as_os_str().is_empty()
                    && paths_overlap_canonical(&entry.pair.local_path, &data_dir);
                if overlaps_sr || overlaps_dd {
                    let target = if overlaps_sr { "Sync Root" } else { "data directory" };
                    let msg = format!(
                        "disabled: '{}' now overlaps TeleMount {target}",
                        entry.pair.local_path.display()
                    );
                    tracing::warn!(pair_id = %entry.pair.pair_id, "{msg}");
                    entry.pair.enabled = false;
                    entry.status.enabled = false;
                    entry.pair.last_error = Some(msg.clone());
                    entry.status.last_error = Some(msg);
                    to_unwatch.push(entry.pair.local_path.clone());
                }
            }
        }
        if !to_unwatch.is_empty() {
            for p in to_unwatch {
                self.state.unwatch_path_if_active(&p);
            }
            self.state.emit_status();
        }
    }

    /// Sets global ignore patterns merged into every existing and future pair's [`IgnoreMatcher`].
    ///
    /// Replaces the current global list completely (so removing a default pattern such as `*.bak`
    /// stops ignoring it), while internal download staging files (`*.tm2dl.tmp`) remain ignored.
    /// Validates all compiled matchers atomically before swapping state.
    pub fn set_global_ignore_patterns(&self, patterns: &[String]) -> Result<()> {
        // Validate standalone global patterns first (catches invalid globs even with zero pairs).
        let _ = IgnoreMatcher::new(patterns)?;

        let existing_pairs: Vec<(SyncPairId, Vec<String>)> = self
            .state
            .pairs
            .lock()
            .expect("pairs lock poisoned")
            .values()
            .map(|p| (p.pair.pair_id, p.pair.ignore_patterns.clone()))
            .collect();

        let mut recompiled = Vec::with_capacity(existing_pairs.len());
        for (pair_id, pair_patterns) in existing_pairs {
            let matcher = build_merged_ignore(patterns, &pair_patterns)?;
            recompiled.push((pair_id, Arc::new(matcher)));
        }

        *self
            .state
            .global_ignore_patterns
            .lock()
            .expect("global ignore lock poisoned") = patterns.to_vec();
        {
            let mut pairs = self.state.pairs.lock().expect("pairs lock poisoned");
            for (pair_id, matcher) in recompiled {
                if let Some(reg) = pairs.get_mut(&pair_id) {
                    reg.ignore = matcher;
                }
            }
        }
        Ok(())
    }

    /// Returns a snapshot of the currently active global ignore patterns.
    pub fn global_ignore_patterns(&self) -> Vec<String> {
        self.state
            .global_ignore_patterns
            .lock()
            .expect("global ignore lock poisoned")
            .clone()
    }

    /// Adds a [`SyncFolderPair`], enforcing absolute existing-directory + loop protection
    /// (including against existing pairs) and compiling its merged [`IgnoreMatcher`].
    pub fn add_pair(&self, pair: SyncFolderPair) -> Result<()> {
        self.add_pair_inner(pair, true)
    }

    /// Registers a persisted [`SyncFolderPair`] loaded from SQLite on startup, enforcing
    /// absolute path + loop protection while tolerating temporarily unmounted/offline directories.
    pub fn register_persisted_pair(&self, pair: SyncFolderPair) -> Result<()> {
        self.add_pair_inner(pair, false)
    }

    fn add_pair_inner(&self, pair: SyncFolderPair, require_existing_dir: bool) -> Result<()> {
        // Check absolute + protected overlap first, then pair overlap, then existing-dir check so
        // loop-overlap errors always report `LoopDetected` even for non-existent nested subpaths.
        self.validate_pair_path_inner(&pair.local_path, false)?;
        {
            let pairs = self.state.pairs.lock().expect("pairs lock poisoned");
            for existing in pairs.values() {
                if existing.pair.pair_id != pair.pair_id
                    && paths_overlap_canonical(&pair.local_path, &existing.pair.local_path)
                {
                    return Err(TmError::LoopDetected(format!(
                        "'{}' overlaps existing sync pair '{}'",
                        pair.local_path.display(),
                        existing.pair.local_path.display()
                    )));
                }
            }
        }
        if require_existing_dir && !pair.local_path.is_dir() {
            return Err(TmError::InvalidPath(format!(
                "local sync path must be an existing directory: '{}'",
                pair.local_path.display()
            )));
        }
        let global = self
            .state
            .global_ignore_patterns
            .lock()
            .expect("global ignore lock poisoned")
            .clone();
        let ignore = Arc::new(build_merged_ignore(&global, &pair.ignore_patterns)?);
        let status = PairSyncStatus {
            pair_id: pair.pair_id,
            label: pair.label.clone(),
            local_path: pair.local_path.clone(),
            remote_display_path: pair.remote_display_path.clone(),
            mode: pair.mode,
            enabled: pair.enabled,
            syncing: false,
            last_scan_at: pair.last_scan_at,
            last_error: pair.last_error.clone(),
            uploaded: 0,
            downloaded: 0,
            deleted_remote: 0,
            deleted_local: 0,
            conflicts: 0,
            dedup_hits: 0,
        };
        let path = pair.local_path.clone();
        let enabled = pair.enabled;
        self.state.pairs.lock().expect("pairs lock poisoned").insert(
            pair.pair_id,
            RegisteredPair {
                pair,
                ignore,
                status,
            },
        );
        if enabled && !self.is_paused() {
            self.state.watch_path_if_active(&path);
        }
        self.state.emit_status();
        Ok(())
    }

    /// Removes a configured pair and stops watching its directory.
    pub fn remove_pair(&self, pair_id: SyncPairId) -> Option<SyncFolderPair> {
        let removed = self
            .state
            .pairs
            .lock()
            .expect("pairs lock poisoned")
            .remove(&pair_id)?;
        self.state.unwatch_path_if_active(&removed.pair.local_path);
        self.state.emit_status();
        Some(removed.pair)
    }

    /// Enables or disables a configured pair dynamically.
    pub fn set_pair_enabled(&self, pair_id: SyncPairId, enabled: bool) -> Result<()> {
        let path = {
            let mut pairs = self.state.pairs.lock().expect("pairs lock poisoned");
            let entry = pairs
                .get_mut(&pair_id)
                .ok_or_else(|| TmError::NotFound(format!("sync pair {pair_id}")))?;
            entry.pair.enabled = enabled;
            entry.status.enabled = enabled;
            entry.pair.local_path.clone()
        };
        if enabled && !self.is_paused() {
            self.state.watch_path_if_active(&path);
        } else {
            self.state.unwatch_path_if_active(&path);
        }
        self.state.emit_status();
        Ok(())
    }

    /// Pauses all event-driven syncing and reconciliation.
    pub fn pause(&self) {
        self.state.paused.store(true, Ordering::Release);
        self.state.emit_status();
    }

    /// Resumes event-driven syncing, re-registers watchers (including recreated roots), and
    /// triggers background reconciliation if a Tokio runtime handle is active.
    pub fn resume(&self) {
        self.state.paused.store(false, Ordering::Release);
        let pairs: Vec<(SyncPairId, PathBuf)> = self
            .state
            .pairs
            .lock()
            .expect("pairs lock poisoned")
            .values()
            .filter(|p| p.pair.enabled)
            .map(|p| (p.pair.pair_id, p.pair.local_path.clone()))
            .collect();
        for (_, p) in &pairs {
            self.state.watch_path_if_active(p);
        }
        self.state.emit_status();

        if let Some(rt) = self
            .rt_handle
            .lock()
            .expect("rt_handle lock poisoned")
            .clone()
        {
            let st = self.state.clone();
            rt.spawn(async move {
                for (id, _) in pairs {
                    if !st.is_pair_active(id) {
                        continue;
                    }
                    if let Err(err) = reconcile_pair_internal(&st, id).await {
                        tracing::warn!(%id, error = %err, "post-resume reconcile failed");
                    }
                }
            });
        }
    }

    /// Returns `true` when Local Folder Sync is paused.
    pub fn is_paused(&self) -> bool {
        self.state.paused.load(Ordering::Acquire)
    }

    /// Returns the latest status snapshot.
    pub fn status_snapshot(&self) -> LocalSyncStatusSnapshot {
        self.status_rx.borrow().clone()
    }

    /// Subscribes to live status snapshot updates.
    pub fn subscribe_status(&self) -> watch::Receiver<LocalSyncStatusSnapshot> {
        self.status_rx.clone()
    }

    /// Starts the `notify` + `notify-debouncer-mini` watcher across all enabled pairs (no polling loop!).
    pub fn start_watching(&self, rt: Handle) -> Result<()> {
        *self.rt_handle.lock().expect("rt_handle lock poisoned") = Some(rt.clone());
        let debounce_ms = self
            .state
            .config
            .lock()
            .expect("config lock poisoned")
            .debounce_ms;
        let state = self.state.clone();

        let cfg = DebounceConfig::default()
            .with_timeout(Duration::from_millis(debounce_ms))
            .with_batch_mode(true);
        let debouncer = new_debouncer_opt(cfg, move |res: notify_debouncer_mini::DebounceEventResult| {
            match res {
                Ok(DebouncedEventBatch::Events(events)) => {
                    if state.paused.load(Ordering::Acquire) {
                        return;
                    }
                    let raw_paths = filter_completed_debounced_paths(events);
                    if raw_paths.is_empty() {
                        return;
                    }
                    let st = state.clone();
                    rt.spawn(async move {
                        handle_debounced_batch(&st, &raw_paths).await;
                    });
                }
                Ok(DebouncedEventBatch::Rescan) => {
                    if state.paused.load(Ordering::Acquire) {
                        return;
                    }
                    schedule_coalesced_rescan(&state, &rt);
                }
                Ok(_) => {}
                Err(err) => {
                    let msg = err.to_string();
                    let err_paths = err.paths.clone();
                    tracing::warn!(error = %msg, paths = ?err_paths, "LocalSync watcher error");
                    state.recover_watcher_paths(&err_paths, &msg);
                }
            }
        })
        .map_err(|e| TmError::Internal(format!("failed to start local sync watcher: {e}")))?;

        *self.state.debouncer.lock().expect("debouncer lock poisoned") = Some(debouncer);

        let enabled_paths: Vec<PathBuf> = self
            .state
            .pairs
            .lock()
            .expect("pairs lock poisoned")
            .values()
            .filter(|p| p.pair.enabled)
            .map(|p| p.pair.local_path.clone())
            .collect();
        for path in enabled_paths {
            self.state.watch_path_if_active(&path);
        }
        self.state.emit_status();
        Ok(())
    }

    /// Stops watching all local folders immediately.
    pub fn stop_watching(&self) {
        if let Some(mut deb) = self
            .state
            .debouncer
            .lock()
            .expect("debouncer lock poisoned")
            .take()
        {
            let mut watched = self.state.watched_paths.lock().expect("watched lock poisoned");
            for path in watched.drain() {
                let _ = deb.watcher().unwatch(&path);
            }
        }
    }

    /// Runs full reconciliation for every enabled pair (startup, reconnect, or manual "Sync Now").
    pub async fn reconcile_now(&self) -> Result<Vec<ReconcileReport>> {
        if self.is_paused() {
            return Err(TmError::Paused);
        }
        let ids: Vec<SyncPairId> = self
            .state
            .pairs
            .lock()
            .expect("pairs lock poisoned")
            .values()
            .filter(|p| p.pair.enabled)
            .map(|p| p.pair.pair_id)
            .collect();
        let mut reports = Vec::with_capacity(ids.len());
        for id in ids {
            if !self.state.is_pair_active(id) {
                continue;
            }
            reports.push(reconcile_pair_internal(&self.state, id).await?);
        }
        Ok(reports)
    }

    /// Runs full reconciliation for one pair by ID.
    pub async fn reconcile_pair(&self, pair_id: SyncPairId) -> Result<ReconcileReport> {
        if self.is_paused() {
            return Err(TmError::Paused);
        }
        reconcile_pair_internal(&self.state, pair_id).await
    }

    /// Incrementally syncs specific changed relative paths for one pair (used by watcher events).
    pub async fn sync_changed_paths(
        &self,
        pair_id: SyncPairId,
        rel_paths: &[String],
    ) -> Result<ReconcileReport> {
        if self.is_paused() {
            return Err(TmError::Paused);
        }
        sync_changed_paths_internal(&self.state, pair_id, rel_paths).await
    }

    /// Schedules a debounced background reconciliation for every enabled `Bidirectional` pair
    /// whose `remote_display_path` overlaps any path in `changed_remote_paths`.
    ///
    /// Passing an empty slice (or `"/"` / `""`) schedules all enabled `Bidirectional` pairs.
    /// Multiple rapid calls are coalesced behind `config.debounce_ms` so bulk remote OpLog pulls
    /// or `D:\TeleMount` edits trigger a single clean cloud -> local reconcile per affected pair.
    /// Returns the list of affected pair IDs queued for reconciliation.
    pub fn notify_remote_paths_changed(&self, changed_remote_paths: &[String]) -> Vec<SyncPairId> {
        if self.is_paused() {
            return Vec::new();
        }
        let affected = {
            let pairs = self.state.pairs.lock().expect("pairs lock poisoned");
            matching_bidirectional_pairs(&pairs, changed_remote_paths)
        };
        if affected.is_empty() {
            return affected;
        }
        {
            let mut dirty = self
                .state
                .remote_dirty_pairs
                .lock()
                .expect("remote_dirty_pairs lock poisoned");
            for &id in &affected {
                dirty.insert(id);
            }
        }
        let maybe_rt = self
            .rt_handle
            .lock()
            .expect("rt_handle lock poisoned")
            .clone()
            .or_else(|| Handle::try_current().ok());
        if let Some(rt) = maybe_rt {
            schedule_remote_reconcile_worker(&self.state, &rt);
        }
        affected
    }
}

impl Drop for LocalSyncManager {
    fn drop(&mut self) {
        self.stop_watching();
    }
}

fn filter_completed_debounced_paths(events: Vec<DebouncedEvent>) -> Vec<PathBuf> {
    events
        .into_iter()
        .filter(|e| e.kind != DebouncedEventKind::AnyContinuous)
        .map(|e| e.path)
        .collect()
}

fn normalize_remote_display_path(raw: &str) -> String {
    raw.replace('\\', "/")
        .trim_matches('/')
        .to_lowercase()
}

fn matching_bidirectional_pairs(
    pairs: &HashMap<SyncPairId, RegisteredPair>,
    changed_remote_paths: &[String],
) -> Vec<SyncPairId> {
    let norm_changed: Vec<String> = changed_remote_paths
        .iter()
        .map(|p| normalize_remote_display_path(p))
        .collect();
    let match_all = norm_changed.is_empty() || norm_changed.iter().any(|p| p.is_empty());

    let mut out = Vec::new();
    for reg in pairs.values() {
        if !reg.pair.enabled || reg.pair.mode != SyncFolderMode::Bidirectional {
            continue;
        }
        if match_all {
            out.push(reg.pair.pair_id);
            continue;
        }
        let pair_remote = normalize_remote_display_path(&reg.pair.remote_display_path);
        let overlaps = pair_remote.is_empty()
            || norm_changed.iter().any(|chg| {
                *chg == pair_remote
                    || chg
                        .strip_prefix(&pair_remote)
                        .is_some_and(|rest| rest.starts_with('/'))
                    || pair_remote
                        .strip_prefix(chg)
                        .is_some_and(|rest| rest.starts_with('/'))
            });
        if overlaps {
            out.push(reg.pair.pair_id);
        }
    }
    out.sort();
    out
}

fn schedule_coalesced_rescan(state: &SharedState, rt: &Handle) {
    state.rescan_pending.store(true, Ordering::Release);
    if state
        .rescan_running
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let st = state.clone();
    let rt_clone = rt.clone();
    rt.spawn(async move {
        loop {
            st.rescan_pending.store(false, Ordering::Release);
            let delay_ms = st.config.lock().expect("config lock poisoned").debounce_ms;
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            if st.paused.load(Ordering::Acquire) {
                break;
            }
            st.prune_dead_roots("rescan observed missing folder");
            let ids: Vec<SyncPairId> = st
                .pairs
                .lock()
                .expect("pairs lock poisoned")
                .values()
                .filter(|p| p.pair.enabled)
                .map(|p| p.pair.pair_id)
                .collect();
            for id in ids {
                if !st.is_pair_active(id) {
                    break;
                }
                let _ = reconcile_pair_internal(&st, id).await;
            }
            if !st.rescan_pending.swap(false, Ordering::AcqRel) {
                break;
            }
        }
        st.rescan_running.store(false, Ordering::Release);
        if st.rescan_pending.load(Ordering::Acquire) && !st.paused.load(Ordering::Acquire) {
            schedule_coalesced_rescan(&st, &rt_clone);
        }
    });
}

fn schedule_remote_reconcile_worker(state: &SharedState, rt: &Handle) {
    if state
        .remote_reconcile_running
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let st = state.clone();
    let rt_clone = rt.clone();
    rt.spawn(async move {
        loop {
            let delay_ms = st.config.lock().expect("config lock poisoned").debounce_ms;
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            if st.paused.load(Ordering::Acquire) {
                st.remote_dirty_pairs
                    .lock()
                    .expect("remote_dirty_pairs lock poisoned")
                    .clear();
                break;
            }
            let batch: Vec<SyncPairId> = {
                let mut dirty = st
                    .remote_dirty_pairs
                    .lock()
                    .expect("remote_dirty_pairs lock poisoned");
                dirty.drain().collect()
            };
            if batch.is_empty() {
                break;
            }
            for id in batch {
                if !st.is_pair_active(id) {
                    continue;
                }
                if let Err(err) = reconcile_pair_internal(&st, id).await {
                    tracing::warn!(%id, error = %err, "remote-triggered bidirectional reconcile failed");
                }
            }
            let more = !st
                .remote_dirty_pairs
                .lock()
                .expect("remote_dirty_pairs lock poisoned")
                .is_empty();
            if !more {
                break;
            }
        }
        st.remote_reconcile_running.store(false, Ordering::Release);
        let has_more = !st
            .remote_dirty_pairs
            .lock()
            .expect("remote_dirty_pairs lock poisoned")
            .is_empty();
        if has_more && !st.paused.load(Ordering::Acquire) {
            schedule_remote_reconcile_worker(&st, &rt_clone);
        }
    });
}

fn build_merged_ignore(global: &[String], pair: &[String]) -> Result<IgnoreMatcher> {
    let mut combined = Vec::with_capacity(global.len() + pair.len() + 1);
    combined.extend(global.iter().cloned());
    combined.extend(pair.iter().cloned());
    combined.push(INTERNAL_DOWNLOAD_TMP_PATTERN.to_string());
    IgnoreMatcher::new(&combined)
}

async fn handle_debounced_batch(state: &SharedState, raw_paths: &[PathBuf]) {
    let pair_list: Vec<(SyncPairId, PathBuf, Arc<IgnoreMatcher>)> = state
        .pairs
        .lock()
        .expect("pairs lock poisoned")
        .values()
        .filter(|p| p.pair.enabled)
        .map(|p| (p.pair.pair_id, p.pair.local_path.clone(), Arc::clone(&p.ignore)))
        .collect();

    let mut by_pair: HashMap<SyncPairId, Vec<String>> = HashMap::new();
    let mut root_missing = false;

    for abs in raw_paths {
        let abs_key = normalize_abs_key(abs);
        for (pair_id, root, ignore) in &pair_list {
            let root_key = normalize_abs_key(root);
            if abs_key == root_key {
                if !root.is_dir() {
                    root_missing = true;
                }
                continue;
            }
            if state.echo.is_suppressed(abs) {
                continue;
            }
            let Some(rel) = relative_slash_path(root, abs) else {
                continue;
            };
            if ignore.is_ignored_str(&rel) {
                continue;
            }
            by_pair.entry(*pair_id).or_default().push(rel);
        }
    }

    if root_missing {
        state.prune_dead_roots("watched root directory was deleted or moved");
    }

    for (pair_id, rels) in by_pair {
        if !state.is_pair_active(pair_id) {
            continue;
        }
        if let Err(err) = sync_changed_paths_internal(state, pair_id, &rels).await {
            tracing::warn!(%pair_id, error = %err, "incremental local sync failed");
        }
    }
}

fn verify_local_root(state: &SharedState, pair: &SyncFolderPair) -> Result<()> {
    match std::fs::symlink_metadata(&pair.local_path) {
        Ok(meta) if meta.is_dir() => {
            state.watch_path_if_active(&pair.local_path);
            Ok(())
        }
        Ok(_) => {
            state.unwatch_path_if_active(&pair.local_path);
            Err(TmError::InvalidPath(format!(
                "local sync root '{}' is not a directory",
                pair.local_path.display()
            )))
        }
        Err(err) => {
            state.unwatch_path_if_active(&pair.local_path);
            Err(TmError::Io(err))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PathSyncOutcome {
    Deleted,
    Surviving,
}

fn remote_rel_with_meta_name(rel: &str, remote_name: &str) -> String {
    match rel.rsplit_once('/') {
        Some((parent, _)) => format!("{parent}/{remote_name}"),
        None => remote_name.to_string(),
    }
}

fn mark_ancestors(rel_key: &str, out: &mut HashSet<String>) {
    let mut cur = rel_key;
    while let Some((parent, _)) = cur.rsplit_once('/') {
        if parent.is_empty() {
            break;
        }
        out.insert(parent.to_string());
        cur = parent;
    }
}

async fn sync_changed_paths_internal(
    state: &SharedState,
    pair_id: SyncPairId,
    rel_paths: &[String],
) -> Result<ReconcileReport> {
    let _guard = state.sync_lock.lock().await;
    if !state.is_pair_active(pair_id) {
        return Ok(ReconcileReport {
            pair_id,
            completed_at: now_unix_ms(),
            ..ReconcileReport::default()
        });
    }
    let (pair, ignore, device_name) = get_pair_snapshot(state, pair_id)?;
    state.set_pair_syncing(pair_id, true);

    let mut report = ReconcileReport {
        pair_id,
        ..ReconcileReport::default()
    };

    if let Err(err) = verify_local_root(state, &pair) {
        report.errors.push(format!("local root check failed: {err}"));
        report.completed_at = now_unix_ms();
        state.set_pair_syncing(pair_id, false);
        state.record_pair_report(pair_id, &report);
        return Ok(report);
    }

    let baseline_vec = match state.backend.load_entries(pair_id).await {
        Ok(v) => v,
        Err(err) => {
            state.set_pair_syncing(pair_id, false);
            state.set_pair_error(pair_id, Some(format!("load_entries failed: {err}")));
            return Err(err);
        }
    };
    let mut baseline: HashMap<String, SyncEntryState> = baseline_vec
        .into_iter()
        .map(|e| (normalize_rel_key(&e.rel_path), e))
        .collect();

    let mut work_locals: BTreeMap<String, (String, LocalFsEntry)> = BTreeMap::new();
    let mut candidates: BTreeMap<String, String> = BTreeMap::new();

    for raw in rel_paths {
        let norm = normalize_rel_str(raw);
        let key = normalize_rel_key(&norm);
        if key.is_empty() {
            continue;
        }
        if ignore.is_ignored_str(&norm) {
            report.ignored = report.ignored.saturating_add(1);
            continue;
        }
        let abs = match join_rel_path(&pair.local_path, &norm) {
            Ok(p) => p,
            Err(err) => {
                report.errors.push(format!("{norm}: {err}"));
                continue;
            }
        };
        match read_local_meta(&abs) {
            Ok(Some(loc)) => {
                work_locals.insert(key.clone(), (norm.clone(), loc));
                candidates.insert(key.clone(), norm.clone());
                if loc.is_dir {
                    // On Windows ReadDirectoryChangesW, moved/renamed dirs often emit only the dir path.
                    if let Err(err) =
                        walk_local_tree(&pair.local_path, &norm, &ignore, &mut work_locals, &mut report.ignored)
                    {
                        report.errors.push(format!("{norm}: scan failed: {err}"));
                    }
                }
            }
            Ok(None) => {
                candidates.insert(key.clone(), norm.clone());
                // Expand deleted-directory baseline children so nested deletes propagate.
                let prefix = format!("{key}/");
                let child_entries: Vec<(String, String)> = baseline
                    .iter()
                    .filter(|(bk, _)| bk.starts_with(&prefix))
                    .map(|(bk, be)| (bk.clone(), be.rel_path.clone()))
                    .collect();
                for (ck, crel) in child_entries {
                    candidates.entry(ck).or_insert(crel);
                }
            }
            Err(err) => {
                // Permission/IO/offline error: NEVER treat as a deletion!
                report.errors.push(format!("{norm}: stat failed: {err}"));
            }
        }
    }

    for (k, (crel, _)) in &work_locals {
        candidates.entry(k.clone()).or_insert_with(|| crel.clone());
    }

    let mut ordered_creates: Vec<(String, String)> = Vec::new();
    let mut pending_deletes: Vec<(String, String)> = Vec::new();
    for (key, rel) in candidates {
        if work_locals.contains_key(&key) {
            ordered_creates.push((key, rel));
        } else {
            pending_deletes.push((key, rel));
        }
    }
    ordered_creates.sort_by_key(|(k, _)| (k.matches('/').count(), k.len()));

    // Populate `protected_dirs` strictly from entries that actually survive (never pre-populate
    // from keys deferred to `pending_deletes`, so nested folder trees delete in a single pass).
    let mut protected_dirs: HashSet<String> = HashSet::new();

    for (key, rel) in ordered_creates {
        if !state.is_pair_active(pair_id) {
            break;
        }
        let local = work_locals.get(&key).map(|(_, e)| *e);
        let remote = match state.backend.stat(pair.remote_root_node_id, &rel).await {
            Ok(m) => m,
            Err(err) => {
                report.errors.push(format!("{rel}: {err}"));
                mark_ancestors(&key, &mut protected_dirs);
                continue;
            }
        };
        let base = baseline.get(&key).cloned();
        let is_potential_delete =
            pair.mode == SyncFolderMode::Bidirectional && local.is_some() && remote.is_none() && base.is_some();
        if is_potential_delete {
            pending_deletes.push((key, rel));
            continue;
        }
        let remote_with_rel = remote
            .as_ref()
            .map(|r| (remote_rel_with_meta_name(&rel, &r.name), r.clone()));
        match sync_single_path(
            state,
            &pair,
            &device_name,
            &key,
            &rel,
            local,
            remote_with_rel.as_ref().map(|(r, m)| (r.as_str(), m.clone())),
            base,
            &mut baseline,
            &protected_dirs,
            true,
            &mut report,
        )
        .await
        {
            Ok(PathSyncOutcome::Surviving) => {
                mark_ancestors(&key, &mut protected_dirs);
            }
            Ok(PathSyncOutcome::Deleted) => {}
            Err(err) => {
                report.errors.push(format!("{rel}: {err}"));
                mark_ancestors(&key, &mut protected_dirs);
            }
        }
    }

    pending_deletes.sort_by_key(|(k, _)| std::cmp::Reverse((k.matches('/').count(), k.len())));
    for (key, rel) in pending_deletes {
        if !state.is_pair_active(pair_id) {
            break;
        }
        let local = work_locals.get(&key).map(|(_, e)| *e);
        let remote = match state.backend.stat(pair.remote_root_node_id, &rel).await {
            Ok(m) => m,
            Err(err) => {
                report.errors.push(format!("{rel}: {err}"));
                mark_ancestors(&key, &mut protected_dirs);
                continue;
            }
        };
        let base = baseline.get(&key).cloned();
        let remote_with_rel = remote
            .as_ref()
            .map(|r| (remote_rel_with_meta_name(&rel, &r.name), r.clone()));
        match sync_single_path(
            state,
            &pair,
            &device_name,
            &key,
            &rel,
            local,
            remote_with_rel.as_ref().map(|(r, m)| (r.as_str(), m.clone())),
            base,
            &mut baseline,
            &protected_dirs,
            true,
            &mut report,
        )
        .await
        {
            Ok(PathSyncOutcome::Surviving) => {
                mark_ancestors(&key, &mut protected_dirs);
            }
            Ok(PathSyncOutcome::Deleted) => {}
            Err(err) => {
                report.errors.push(format!("{rel}: {err}"));
                mark_ancestors(&key, &mut protected_dirs);
            }
        }
    }

    report.completed_at = now_unix_ms();
    state.set_pair_syncing(pair_id, false);
    state.record_pair_report(pair_id, &report);
    Ok(report)
}

async fn reconcile_pair_internal(
    state: &SharedState,
    pair_id: SyncPairId,
) -> Result<ReconcileReport> {
    let _guard = state.sync_lock.lock().await;
    if !state.is_pair_active(pair_id) {
        return Ok(ReconcileReport {
            pair_id,
            completed_at: now_unix_ms(),
            ..ReconcileReport::default()
        });
    }
    let (pair, ignore, device_name) = get_pair_snapshot(state, pair_id)?;
    state.set_pair_syncing(pair_id, true);

    let mut report = ReconcileReport {
        pair_id,
        ..ReconcileReport::default()
    };

    if let Err(err) = verify_local_root(state, &pair) {
        report.errors.push(format!("local root check failed: {err}"));
        report.completed_at = now_unix_ms();
        state.set_pair_syncing(pair_id, false);
        state.record_pair_report(pair_id, &report);
        return Ok(report);
    }

    let baseline_vec = match state.backend.load_entries(pair_id).await {
        Ok(v) => v,
        Err(err) => {
            state.set_pair_syncing(pair_id, false);
            state.set_pair_error(pair_id, Some(format!("load_entries failed: {err}")));
            return Err(err);
        }
    };
    let mut baseline: HashMap<String, SyncEntryState> = baseline_vec
        .into_iter()
        .map(|e| (normalize_rel_key(&e.rel_path), e))
        .collect();

    let mut local_map: BTreeMap<String, (String, LocalFsEntry)> = BTreeMap::new();
    if let Err(err) = walk_local_tree(&pair.local_path, "", &ignore, &mut local_map, &mut report.ignored) {
        report.errors.push(format!("local scan failed (aborting deletes): {err}"));
        report.completed_at = now_unix_ms();
        state.set_pair_syncing(pair_id, false);
        state.record_pair_report(pair_id, &report);
        return Ok(report);
    }

    let mut remote_map: BTreeMap<String, (String, RemoteEntryMeta)> = BTreeMap::new();
    if let Err(err) = walk_remote_tree(
        state.backend.as_ref(),
        pair.remote_root_node_id,
        "",
        &ignore,
        &mut remote_map,
    )
    .await
    {
        report.errors.push(format!("remote scan failed: {err}"));
        report.completed_at = now_unix_ms();
        state.set_pair_syncing(pair_id, false);
        state.record_pair_report(pair_id, &report);
        return Ok(report);
    }

    let mut all_keys: BTreeSet<String> = BTreeSet::new();
    all_keys.extend(local_map.keys().cloned());
    all_keys.extend(remote_map.keys().cloned());
    all_keys.extend(baseline.keys().cloned());

    let mut deletes: Vec<String> = Vec::new();
    let mut ordered_creates: Vec<String> = Vec::new();
    for key in all_keys {
        let has_local = local_map.contains_key(&key);
        let has_remote = remote_map.contains_key(&key);
        if has_local || has_remote {
            ordered_creates.push(key);
        } else {
            deletes.push(key);
        }
    }
    ordered_creates.sort_by_key(|k| (k.matches('/').count(), k.len()));

    // Track directories that must not be deleted in pass 2 ONLY from pass-1 surviving entries
    // and pass-2 entries that survive deletion (conflict re-upload/download, error, or non-empty dir).
    // Never pre-populate from all local/remote keys, so nested folder trees delete in 1 pass.
    let mut protected_dirs: HashSet<String> = HashSet::new();

    // Pass 1: creates/updates shallowest-first; defer 2-way potential deletions to pass 2.
    let mut pending_side_deletes: Vec<String> = Vec::new();
    for key in ordered_creates {
        if !state.is_pair_active(pair_id) {
            break;
        }
        let local_pair = local_map.remove(&key);
        let remote_pair = remote_map.remove(&key);
        let base = baseline.get(&key).cloned();
        let is_potential_delete =
            (local_pair.is_none() && remote_pair.is_some() && base.is_some())
                || (remote_pair.is_none() && local_pair.is_some() && base.is_some());
        if is_potential_delete && pair.mode == SyncFolderMode::Bidirectional {
            if let Some(l) = local_pair {
                local_map.insert(key.clone(), l);
            }
            if let Some(r) = remote_pair {
                remote_map.insert(key.clone(), r);
            }
            pending_side_deletes.push(key);
            continue;
        }
        let canonical_rel = local_pair
            .as_ref()
            .map(|(r, _)| r.clone())
            .or_else(|| remote_pair.as_ref().map(|(r, _)| r.clone()))
            .or_else(|| base.as_ref().map(|b| b.rel_path.clone()))
            .unwrap_or_else(|| key.clone());
        let local_entry = local_pair.map(|(_, e)| e);
        let remote_arg = remote_pair;

        match sync_single_path(
            state,
            &pair,
            &device_name,
            &key,
            &canonical_rel,
            local_entry,
            remote_arg.as_ref().map(|(r, m)| (r.as_str(), m.clone())),
            base,
            &mut baseline,
            &protected_dirs,
            false,
            &mut report,
        )
        .await
        {
            Ok(PathSyncOutcome::Surviving) => {
                mark_ancestors(&key, &mut protected_dirs);
            }
            Ok(PathSyncOutcome::Deleted) => {}
            Err(err) => {
                report.errors.push(format!("{canonical_rel}: {err}"));
                mark_ancestors(&key, &mut protected_dirs);
            }
        }
    }

    // Pass 2: deletions deepest-first.
    pending_side_deletes.sort_by_key(|k| std::cmp::Reverse((k.matches('/').count(), k.len())));
    for key in pending_side_deletes {
        if !state.is_pair_active(pair_id) {
            break;
        }
        let local_pair = local_map.remove(&key);
        let remote_pair = remote_map.remove(&key);
        let base = baseline.get(&key).cloned();
        let canonical_rel = local_pair
            .as_ref()
            .map(|(r, _)| r.clone())
            .or_else(|| remote_pair.as_ref().map(|(r, _)| r.clone()))
            .or_else(|| base.as_ref().map(|b| b.rel_path.clone()))
            .unwrap_or_else(|| key.clone());
        let local_entry = local_pair.map(|(_, e)| e);
        let remote_arg = remote_pair;

        match sync_single_path(
            state,
            &pair,
            &device_name,
            &key,
            &canonical_rel,
            local_entry,
            remote_arg.as_ref().map(|(r, m)| (r.as_str(), m.clone())),
            base,
            &mut baseline,
            &protected_dirs,
            false,
            &mut report,
        )
        .await
        {
            Ok(PathSyncOutcome::Surviving) => {
                mark_ancestors(&key, &mut protected_dirs);
            }
            Ok(PathSyncOutcome::Deleted) => {}
            Err(err) => {
                report.errors.push(format!("{canonical_rel}: {err}"));
                mark_ancestors(&key, &mut protected_dirs);
            }
        }
    }

    // Drop stale baseline rows where both sides are gone.
    for key in deletes {
        if !state.is_pair_active(pair_id) {
            break;
        }
        if let Some(removed) = baseline.remove(&key) {
            let _ = state.backend.delete_entry(pair.pair_id, &removed.rel_path).await;
        }
    }

    report.completed_at = now_unix_ms();
    state.set_pair_syncing(pair_id, false);
    state.record_pair_report(pair_id, &report);
    Ok(report)
}

#[inline]
fn is_local_changed(base: &SyncEntryState, loc: &LocalFsEntry) -> bool {
    base.local_size != loc.size || base.local_mtime_ms != loc.mtime_ms
}

#[inline]
fn is_remote_changed(base: &SyncEntryState, rem: &RemoteEntryMeta) -> bool {
    if base.remote_size != rem.size || base.remote_mtime_ms != rem.mtime_ms {
        return true;
    }
    if base.remote_node_id != Some(rem.node_id) {
        return true;
    }
    if let (Some(bh), Some(rh)) = (base.remote_hash, rem.content_hash)
        && bh != rh
    {
        return true;
    }
    false
}

/// Propagates case-only renames between local disk and remote catalog when `rel` and `remote_rel`
/// differ only in casing, returning the winning canonical relative path.
async fn propagate_case_only_rename<'a>(
    state: &SharedState,
    pair: &SyncFolderPair,
    local_rel: &'a str,
    remote_rel: &'a str,
    baseline_rel: &str,
) -> Result<&'a str> {
    if local_rel == remote_rel {
        return Ok(local_rel);
    }
    if local_rel != baseline_rel {
        // Local renamed casing (or both changed -> local wins): propagate to remote.
        state
            .backend
            .rename_remote(pair.remote_root_node_id, remote_rel, local_rel)
            .await?;
        Ok(local_rel)
    } else {
        // Remote renamed casing: propagate locally via echo-suppressed in-place rename.
        let local_abs = join_rel_path(&pair.local_path, local_rel)?;
        let remote_abs = join_rel_path(&pair.local_path, remote_rel)?;
        let grace = state.echo_grace();
        let _parent_guard = state.suppress_immediate_parent(&pair.local_path, &local_abs, grace);
        let _echo_old = state.echo.suppress(&local_abs, grace);
        let _echo_new = state.echo.suppress(&remote_abs, grace);
        std::fs::rename(&local_abs, &remote_abs)?;
        Ok(remote_rel)
    }
}

#[allow(clippy::too_many_arguments)]
async fn emit_conflict_record(
    state: &SharedState,
    pair: &SyncFolderPair,
    device_name: &str,
    rel_path: &str,
    kind: LocalSyncConflictKind,
    node_id: Option<tm_core::NodeId>,
    conflict_copy_node_id: Option<tm_core::NodeId>,
    conflict_copy_rel_path: Option<String>,
    local_won: bool,
    detail: String,
) {
    let record = LocalSyncConflictRecord {
        pair_id: pair.pair_id,
        root_node_id: pair.remote_root_node_id,
        rel_path: rel_path.to_string(),
        kind,
        node_id,
        conflict_copy_node_id,
        conflict_copy_rel_path,
        local_won,
        device_name: device_name.to_string(),
        detail,
        detected_at: now_unix_ms(),
    };
    if let Err(err) = state.backend.record_conflict(record).await {
        tracing::warn!(
            pair_id = %pair.pair_id,
            rel_path = %rel_path,
            error = %err,
            "LocalSyncBackend::record_conflict failed"
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn sync_single_path(
    state: &SharedState,
    pair: &SyncFolderPair,
    device_name: &str,
    rel_key: &str,
    rel: &str,
    local: Option<LocalFsEntry>,
    remote: Option<(&str, RemoteEntryMeta)>,
    base: Option<SyncEntryState>,
    baseline: &mut HashMap<String, SyncEntryState>,
    protected_dirs: &HashSet<String>,
    from_watcher: bool,
    report: &mut ReconcileReport,
) -> Result<PathSyncOutcome> {
    let abs = join_rel_path(&pair.local_path, rel)?;

    match pair.mode {
        SyncFolderMode::BackupOneWay => {
            // 1-way Backup: Local -> Cloud ONLY. Never deletes or overwrites local files.
            let Some(loc) = local else {
                // Local removed: clean baseline without touching remote backup or local disk.
                if let Some(b) = base {
                    baseline.remove(rel_key);
                    let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                }
                return Ok(PathSyncOutcome::Deleted);
            };
            if let Some((_, ref rem)) = remote
                && loc.is_dir != rem.is_dir
            {
                let detail = format!(
                    "type mismatch on '{rel}': local is_dir={}, remote is_dir={}",
                    loc.is_dir, rem.is_dir
                );
                report.conflicts = report.conflicts.saturating_add(1);
                emit_conflict_record(
                    state,
                    pair,
                    device_name,
                    rel,
                    LocalSyncConflictKind::TypeMismatch,
                    Some(rem.node_id),
                    None,
                    None,
                    false,
                    detail.clone(),
                )
                .await;
                return Err(TmError::Conflict(detail));
            }
            if loc.is_dir {
                if let Some((remote_rel, rem)) = remote {
                    if remote_rel != rel {
                        state
                            .backend
                            .rename_remote(pair.remote_root_node_id, remote_rel, rel)
                            .await?;
                        if let Some(b) = &base
                            && b.rel_path != rel
                        {
                            let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                        }
                        let entry = make_entry(pair.pair_id, rel, &loc, &rem);
                        state.backend.save_entry(entry.clone()).await?;
                        baseline.insert(rel_key.to_string(), entry);
                    }
                } else {
                    let meta = state.backend.mkdir(pair.remote_root_node_id, rel).await?;
                    report.created_dirs = report.created_dirs.saturating_add(1);
                    let entry = make_entry(pair.pair_id, rel, &loc, &meta);
                    state.backend.save_entry(entry.clone()).await?;
                    baseline.insert(rel_key.to_string(), entry);
                }
                return Ok(PathSyncOutcome::Surviving);
            }
            if let Some((remote_rel, _)) = &remote
                && *remote_rel != rel
            {
                state
                    .backend
                    .rename_remote(pair.remote_root_node_id, remote_rel, rel)
                    .await?;
                if let Some(b) = &base
                    && b.rel_path != rel
                {
                    let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                }
            }
            let mut local_changed = match (&base, &remote) {
                (Some(b), Some(_)) => is_local_changed(b, &loc),
                (_, None) => true,
                (None, Some((_, r))) => {
                    r.size != loc.size || (r.mtime_ms - loc.mtime_ms).abs() > MTIME_TOLERANCE_MS
                }
            };
            if !local_changed
                && from_watcher
                && let Some(b) = &base
                && let Some(base_hash) = b.local_hash.or(b.remote_hash)
                && let Ok(Some(loc_hash)) = state.backend.hash_local_file(&abs).await
                && loc_hash != base_hash
            {
                local_changed = true;
            }
            if !local_changed {
                if let Some((remote_rel, r)) = remote
                    && (base.is_none() || base.as_ref().is_some_and(|b| b.rel_path != rel) || remote_rel != rel)
                {
                    let entry = make_entry(pair.pair_id, rel, &loc, &r);
                    state.backend.save_entry(entry.clone()).await?;
                    baseline.insert(rel_key.to_string(), entry);
                }
                return Ok(PathSyncOutcome::Surviving);
            }
            let _ = upload_and_record(
                state,
                pair,
                rel_key,
                rel,
                &abs,
                &loc,
                baseline,
                report,
            )
            .await?;
            Ok(PathSyncOutcome::Surviving)
        }

        SyncFolderMode::Bidirectional => match (local, remote, base) {
            // Both sides exist + baseline exists: 3-way merge.
            (Some(loc), Some((remote_rel, rem)), Some(b)) => {
                if loc.is_dir != rem.is_dir {
                    let detail = format!(
                        "type mismatch on '{rel}': local is_dir={}, remote is_dir={}",
                        loc.is_dir, rem.is_dir
                    );
                    report.conflicts = report.conflicts.saturating_add(1);
                    emit_conflict_record(
                        state,
                        pair,
                        device_name,
                        rel,
                        LocalSyncConflictKind::TypeMismatch,
                        Some(rem.node_id),
                        None,
                        None,
                        false,
                        detail.clone(),
                    )
                    .await;
                    return Err(TmError::Conflict(detail));
                }
                if loc.is_dir && rem.is_dir {
                    if b.rel_path != rel || b.rel_path != remote_rel || rel != remote_rel {
                        let canonical =
                            propagate_case_only_rename(state, pair, rel, remote_rel, &b.rel_path)
                                .await?;
                        if b.rel_path != canonical {
                            let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                        }
                        let entry = make_entry(pair.pair_id, canonical, &loc, &rem);
                        state.backend.save_entry(entry.clone()).await?;
                        baseline.insert(rel_key.to_string(), entry);
                    }
                    return Ok(PathSyncOutcome::Surviving);
                }
                let mut local_changed = is_local_changed(&b, &loc);
                if !local_changed
                    && from_watcher
                    && let Some(base_hash) = b.local_hash.or(b.remote_hash)
                    && let Ok(Some(loc_hash)) = state.backend.hash_local_file(&abs).await
                    && loc_hash != base_hash
                {
                    local_changed = true;
                }
                let remote_changed = is_remote_changed(&b, &rem);
                match (local_changed, remote_changed) {
                    (false, false) => {
                        // Propagate case-only renames across both sides without deleting either side.
                        if b.rel_path != rel || b.rel_path != remote_rel || rel != remote_rel {
                            let canonical = propagate_case_only_rename(
                                state,
                                pair,
                                rel,
                                remote_rel,
                                &b.rel_path,
                            )
                            .await?;
                            if b.rel_path != canonical {
                                let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                            }
                            let entry = make_entry(pair.pair_id, canonical, &loc, &rem);
                            state.backend.save_entry(entry.clone()).await?;
                            baseline.insert(rel_key.to_string(), entry);
                        }
                        Ok(PathSyncOutcome::Surviving)
                    }
                    (true, false) => {
                        if remote_rel != rel {
                            state
                                .backend
                                .rename_remote(pair.remote_root_node_id, remote_rel, rel)
                                .await?;
                        }
                        if b.rel_path != rel {
                            let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                        }
                        let _ = upload_and_record(
                            state,
                            pair,
                            rel_key,
                            rel,
                            &abs,
                            &loc,
                            baseline,
                            report,
                        )
                        .await?;
                        Ok(PathSyncOutcome::Surviving)
                    }
                    (false, true) => {
                        if rel != remote_rel {
                            let remote_abs = join_rel_path(&pair.local_path, remote_rel)?;
                            let grace = state.echo_grace();
                            let _parent_guard =
                                state.suppress_immediate_parent(&pair.local_path, &abs, grace);
                            let _echo_old = state.echo.suppress(&abs, grace);
                            let _echo_new = state.echo.suppress(&remote_abs, grace);
                            let _ = std::fs::rename(&abs, &remote_abs);
                        }
                        if b.rel_path != remote_rel {
                            let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                        }
                        let remote_abs = join_rel_path(&pair.local_path, remote_rel)?;
                        download_and_record(
                            state,
                            pair,
                            rel_key,
                            remote_rel,
                            &remote_abs,
                            &rem,
                            baseline,
                            report,
                        )
                        .await?;
                        Ok(PathSyncOutcome::Surviving)
                    }
                    (true, true) => {
                        // Content-hash dedup before creating a conflict copy when both sides
                        // independently wrote identical bytes with different timestamps.
                        let mut same_content = false;
                        if loc.size == rem.size
                            && let Some(rem_hash) = rem.content_hash
                            && let Ok(Some(loc_hash)) = state.backend.hash_local_file(&abs).await
                            && loc_hash == rem_hash
                        {
                            same_content = true;
                        }
                        if same_content {
                            let canonical = propagate_case_only_rename(
                                state,
                                pair,
                                rel,
                                remote_rel,
                                &b.rel_path,
                            )
                            .await?;
                            if b.rel_path != canonical {
                                let _ = state.backend.delete_entry(pair.pair_id, &b.rel_path).await;
                            }
                            let entry = make_entry(pair.pair_id, canonical, &loc, &rem);
                            state.backend.save_entry(entry.clone()).await?;
                            baseline.insert(rel_key.to_string(), entry);
                            return Ok(PathSyncOutcome::Surviving);
                        }
                        resolve_file_conflict(
                            state,
                            pair,
                            device_name,
                            rel_key,
                            rel,
                            &abs,
                            &loc,
                            &rem,
                            baseline,
                            report,
                        )
                        .await?;
                        Ok(PathSyncOutcome::Surviving)
                    }
                }
            }

            // Both sides exist with NO baseline (initial sync of pre-existing trees).
            (Some(loc), Some((_, rem)), None) => {
                if loc.is_dir != rem.is_dir {
                    let detail = format!(
                        "type mismatch on '{rel}': local is_dir={}, remote is_dir={}",
                        loc.is_dir, rem.is_dir
                    );
                    report.conflicts = report.conflicts.saturating_add(1);
                    emit_conflict_record(
                        state,
                        pair,
                        device_name,
                        rel,
                        LocalSyncConflictKind::TypeMismatch,
                        Some(rem.node_id),
                        None,
                        None,
                        false,
                        detail.clone(),
                    )
                    .await;
                    return Err(TmError::Conflict(detail));
                }
                if loc.is_dir && rem.is_dir {
                    let entry = make_entry(pair.pair_id, rel, &loc, &rem);
                    state.backend.save_entry(entry.clone()).await?;
                    baseline.insert(rel_key.to_string(), entry);
                    return Ok(PathSyncOutcome::Surviving);
                }
                let mtime_close = (loc.mtime_ms - rem.mtime_ms).abs() <= MTIME_TOLERANCE_MS;
                let mut same_file = loc.size == rem.size && mtime_close;
                if !same_file
                    && loc.size == rem.size
                    && let Some(rem_hash) = rem.content_hash
                    && let Ok(Some(loc_hash)) = state.backend.hash_local_file(&abs).await
                    && loc_hash == rem_hash
                {
                    same_file = true;
                }
                if same_file {
                    let entry = make_entry(pair.pair_id, rel, &loc, &rem);
                    state.backend.save_entry(entry.clone()).await?;
                    baseline.insert(rel_key.to_string(), entry);
                    Ok(PathSyncOutcome::Surviving)
                } else {
                    resolve_file_conflict(
                        state,
                        pair,
                        device_name,
                        rel_key,
                        rel,
                        &abs,
                        &loc,
                        &rem,
                        baseline,
                        report,
                    )
                    .await?;
                    Ok(PathSyncOutcome::Surviving)
                }
            }

            // Local only, previously synced -> remote deleted it.
            (Some(loc), None, Some(b)) => {
                if !loc.is_dir && is_local_changed(&b, &loc) {
                    // Delete-vs-modify conflict: preserve unsynced local edit by re-uploading.
                    let meta = upload_and_record(
                        state,
                        pair,
                        rel_key,
                        rel,
                        &abs,
                        &loc,
                        baseline,
                        report,
                    )
                    .await?;
                    report.conflicts = report.conflicts.saturating_add(1);
                    emit_conflict_record(
                        state,
                        pair,
                        device_name,
                        rel,
                        LocalSyncConflictKind::DeleteVsModify,
                        Some(meta.node_id),
                        None,
                        None,
                        true,
                        format!(
                            "remote deleted '{rel}' while modified locally; preserved local version"
                        ),
                    )
                    .await;
                    return Ok(PathSyncOutcome::Surviving);
                }
                if loc.is_dir {
                    if protected_dirs.contains(rel_key) {
                        return Ok(PathSyncOutcome::Surviving);
                    }
                    // Never use remove_dir_all: leave any unsynced or ignored local files intact.
                    match std::fs::read_dir(&abs) {
                        Ok(mut rd) => {
                            if rd.next().is_some() {
                                baseline.remove(rel_key);
                                state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                                return Ok(PathSyncOutcome::Surviving);
                            }
                        }
                        Err(err) if err.kind() == ErrorKind::NotFound => {
                            baseline.remove(rel_key);
                            state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                            return Ok(PathSyncOutcome::Deleted);
                        }
                        Err(err) => return Err(TmError::Io(err)),
                    }
                    let grace = state.echo_grace();
                    let _parent_guard =
                        state.suppress_immediate_parent(&pair.local_path, &abs, grace);
                    let _echo = state.echo.suppress(&abs, grace);
                    match std::fs::remove_dir(&abs) {
                        Ok(()) => {
                            report.deleted_local = report.deleted_local.saturating_add(1);
                            baseline.remove(rel_key);
                            state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                            return Ok(PathSyncOutcome::Deleted);
                        }
                        Err(err) if err.kind() == ErrorKind::NotFound => {
                            baseline.remove(rel_key);
                            state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                            return Ok(PathSyncOutcome::Deleted);
                        }
                        Err(err) if err.kind() == ErrorKind::DirectoryNotEmpty => {
                            baseline.remove(rel_key);
                            state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                            return Ok(PathSyncOutcome::Surviving);
                        }
                        Err(err) => return Err(TmError::Io(err)),
                    }
                }

                let grace = state.echo_grace();
                let _parent_guard = state.suppress_immediate_parent(&pair.local_path, &abs, grace);
                let _echo = state.echo.suppress(&abs, grace);
                match std::fs::remove_file(&abs) {
                    Ok(()) => {
                        report.deleted_local = report.deleted_local.saturating_add(1);
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(TmError::Io(err)),
                }
                baseline.remove(rel_key);
                state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                Ok(PathSyncOutcome::Deleted)
            }

            // Local only, brand new -> upload / mkdir.
            (Some(loc), None, None) => {
                if loc.is_dir {
                    let meta = state.backend.mkdir(pair.remote_root_node_id, rel).await?;
                    report.created_dirs = report.created_dirs.saturating_add(1);
                    let entry = make_entry(pair.pair_id, rel, &loc, &meta);
                    state.backend.save_entry(entry.clone()).await?;
                    baseline.insert(rel_key.to_string(), entry);
                    Ok(PathSyncOutcome::Surviving)
                } else {
                    let _ = upload_and_record(
                        state,
                        pair,
                        rel_key,
                        rel,
                        &abs,
                        &loc,
                        baseline,
                        report,
                    )
                    .await?;
                    Ok(PathSyncOutcome::Surviving)
                }
            }

            // Remote only, previously synced -> local deleted it.
            (None, Some((remote_rel, rem)), Some(b)) => {
                if !rem.is_dir && is_remote_changed(&b, &rem) {
                    // Delete-vs-modify conflict: preserve remote edit by downloading.
                    let remote_abs = join_rel_path(&pair.local_path, remote_rel)?;
                    download_and_record(
                        state,
                        pair,
                        rel_key,
                        remote_rel,
                        &remote_abs,
                        &rem,
                        baseline,
                        report,
                    )
                    .await?;
                    report.conflicts = report.conflicts.saturating_add(1);
                    emit_conflict_record(
                        state,
                        pair,
                        device_name,
                        remote_rel,
                        LocalSyncConflictKind::DeleteVsModify,
                        Some(rem.node_id),
                        None,
                        None,
                        false,
                        format!(
                            "local deleted '{remote_rel}' while modified remotely; restored remote version"
                        ),
                    )
                    .await;
                    return Ok(PathSyncOutcome::Surviving);
                }
                if rem.is_dir {
                    if protected_dirs.contains(rel_key) {
                        return Ok(PathSyncOutcome::Surviving);
                    }
                    let live_children = state
                        .backend
                        .list_dir(pair.remote_root_node_id, remote_rel)
                        .await?;
                    if !live_children.is_empty() {
                        return Ok(PathSyncOutcome::Surviving);
                    }
                }
                state
                    .backend
                    .delete_remote(pair.remote_root_node_id, remote_rel, rem.is_dir)
                    .await?;
                report.deleted_remote = report.deleted_remote.saturating_add(1);
                baseline.remove(rel_key);
                state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                Ok(PathSyncOutcome::Deleted)
            }

            // Remote only, brand new -> download / create local dir.
            (None, Some((remote_rel, rem)), None) => {
                let remote_abs = join_rel_path(&pair.local_path, remote_rel)?;
                if rem.is_dir {
                    let grace = state.echo_grace();
                    let _parent_guards = state.suppress_parent_and_create_dirs(
                        &pair.local_path,
                        &remote_abs,
                        grace,
                    )?;
                    let _echo = state.echo.suppress(&remote_abs, grace);
                    std::fs::create_dir_all(&remote_abs)?;
                    let loc = read_local_meta(&remote_abs)?.unwrap_or(LocalFsEntry {
                        is_dir: true,
                        size: 0,
                        mtime_ms: rem.mtime_ms,
                    });
                    report.created_dirs = report.created_dirs.saturating_add(1);
                    let entry = make_entry(pair.pair_id, remote_rel, &loc, &rem);
                    state.backend.save_entry(entry.clone()).await?;
                    baseline.insert(rel_key.to_string(), entry);
                    Ok(PathSyncOutcome::Surviving)
                } else {
                    download_and_record(
                        state,
                        pair,
                        rel_key,
                        remote_rel,
                        &remote_abs,
                        &rem,
                        baseline,
                        report,
                    )
                    .await?;
                    Ok(PathSyncOutcome::Surviving)
                }
            }

            // Neither exists -> clear stale baseline entry.
            (None, None, Some(b)) => {
                baseline.remove(rel_key);
                state.backend.delete_entry(pair.pair_id, &b.rel_path).await?;
                Ok(PathSyncOutcome::Deleted)
            }
            (None, None, None) => Ok(PathSyncOutcome::Deleted),
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn upload_and_record(
    state: &SharedState,
    pair: &SyncFolderPair,
    rel_key: &str,
    rel: &str,
    abs: &Path,
    loc: &LocalFsEntry,
    baseline: &mut HashMap<String, SyncEntryState>,
    report: &mut ReconcileReport,
) -> Result<RemoteEntryMeta> {
    let (meta, dedup_hit) = state
        .backend
        .upload_file_with_dedup(pair.remote_root_node_id, rel, abs, loc.size, loc.mtime_ms)
        .await?;
    report.uploaded = report.uploaded.saturating_add(1);
    if dedup_hit {
        report.dedup_hits = report.dedup_hits.saturating_add(1);
    }
    let entry = make_entry(pair.pair_id, rel, loc, &meta);
    state.backend.save_entry(entry.clone()).await?;
    baseline.insert(rel_key.to_string(), entry);
    Ok(meta)
}

#[allow(clippy::too_many_arguments)]
async fn download_and_record(
    state: &SharedState,
    pair: &SyncFolderPair,
    rel_key: &str,
    rel: &str,
    abs: &Path,
    rem: &RemoteEntryMeta,
    baseline: &mut HashMap<String, SyncEntryState>,
    report: &mut ReconcileReport,
) -> Result<()> {
    let grace = state.echo_grace();
    let _parent_guards = state.suppress_parent_and_create_dirs(&pair.local_path, abs, grace)?;
    let _echo = state.echo.suppress(abs, grace);
    state
        .backend
        .download_file(pair.remote_root_node_id, rel, abs)
        .await?;
    drop(_echo);
    drop(_parent_guards);
    report.downloaded = report.downloaded.saturating_add(1);
    let loc = read_local_meta(abs)?.unwrap_or(LocalFsEntry {
        is_dir: false,
        size: rem.size,
        mtime_ms: rem.mtime_ms,
    });
    let entry = make_entry(pair.pair_id, rel, &loc, rem);
    state.backend.save_entry(entry.clone()).await?;
    baseline.insert(rel_key.to_string(), entry);
    Ok(())
}

/// Inserts ` (2)`, ` (3)`, ... before the file extension to avoid overwriting same-day conflict copies.
fn with_conflict_collision_suffix(file_name: &str, n: u32) -> String {
    if n <= 1 {
        return file_name.to_string();
    }
    match file_name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => format!("{stem} ({n}).{ext}"),
        _ => format!("{file_name} ({n})"),
    }
}

async fn pick_unique_conflict_rel(
    state: &SharedState,
    pair: &SyncFolderPair,
    rel: &str,
    device_name: &str,
    baseline: &HashMap<String, SyncEntryState>,
) -> Result<(String, PathBuf)> {
    let now_ms = now_unix_ms();
    let date_ymd = utc_ymd_from_unix_ms(now_ms);
    let (parent_prefix, file_name) = match rel.rsplit_once('/') {
        Some((p, n)) => (Some(p), n),
        None => (None, rel),
    };
    let base_conflict_name = format_conflict_filename(file_name, device_name, &date_ymd);

    for n in 1..=MAX_CONFLICT_SUFFIX_ATTEMPTS {
        let candidate_name = with_conflict_collision_suffix(&base_conflict_name, n);
        let candidate_rel = match parent_prefix {
            Some(p) => format!("{p}/{candidate_name}"),
            None => candidate_name,
        };
        let candidate_key = normalize_rel_key(&candidate_rel);
        let candidate_abs = join_rel_path(&pair.local_path, &candidate_rel)?;
        if candidate_abs.exists() || baseline.contains_key(&candidate_key) {
            continue;
        }
        let remote_exists = state
            .backend
            .stat(pair.remote_root_node_id, &candidate_rel)
            .await?
            .is_some();
        if !remote_exists {
            return Ok((candidate_rel, candidate_abs));
        }
    }

    let fallback_name = with_conflict_collision_suffix(&base_conflict_name, (now_ms % 1_000_000) as u32 + 2);
    let fallback_rel = match parent_prefix {
        Some(p) => format!("{p}/{fallback_name}"),
        None => fallback_name,
    };
    let fallback_abs = join_rel_path(&pair.local_path, &fallback_rel)?;
    Ok((fallback_rel, fallback_abs))
}

#[allow(clippy::too_many_arguments)]
async fn resolve_file_conflict(
    state: &SharedState,
    pair: &SyncFolderPair,
    device_name: &str,
    rel_key: &str,
    rel: &str,
    abs: &Path,
    loc: &LocalFsEntry,
    rem: &RemoteEntryMeta,
    baseline: &mut HashMap<String, SyncEntryState>,
    report: &mut ReconcileReport,
) -> Result<()> {
    let (conflict_rel, conflict_abs) =
        pick_unique_conflict_rel(state, pair, rel, device_name, baseline).await?;
    let conflict_key = normalize_rel_key(&conflict_rel);
    let grace = state.echo_grace();

    let _parent_guards =
        state.suppress_parent_and_create_dirs(&pair.local_path, &conflict_abs, grace)?;
    // Keep `_echo` alive across BOTH conflict file creation AND `upload_file_with_dedup`.
    let _echo = state.echo.suppress(&conflict_abs, grace);

    let local_won = loc.mtime_ms >= rem.mtime_ms;
    let (primary_node_id, conflict_copy_node_id) = if local_won {
        // Local wins original name; preserve remote copy under conflict filename on both sides.
        state
            .backend
            .download_file(pair.remote_root_node_id, rel, &conflict_abs)
            .await?;
        let c_loc = read_local_meta(&conflict_abs)?.unwrap_or(LocalFsEntry {
            is_dir: false,
            size: rem.size,
            mtime_ms: rem.mtime_ms,
        });
        let (c_meta, dedup_hit) = state
            .backend
            .upload_file_with_dedup(
                pair.remote_root_node_id,
                &conflict_rel,
                &conflict_abs,
                c_loc.size,
                c_loc.mtime_ms,
            )
            .await?;
        if dedup_hit {
            report.dedup_hits = report.dedup_hits.saturating_add(1);
        }
        let c_entry = make_entry(pair.pair_id, &conflict_rel, &c_loc, &c_meta);
        state.backend.save_entry(c_entry.clone()).await?;
        baseline.insert(conflict_key, c_entry);

        let primary_meta =
            upload_and_record(state, pair, rel_key, rel, abs, loc, baseline, report).await?;
        (primary_meta.node_id, c_meta.node_id)
    } else {
        // Remote wins original name; preserve local copy under conflict filename on both sides.
        std::fs::copy(abs, &conflict_abs)?;
        let c_loc = read_local_meta(&conflict_abs)?.unwrap_or(LocalFsEntry {
            is_dir: false,
            size: loc.size,
            mtime_ms: loc.mtime_ms,
        });
        let (c_meta, dedup_hit) = state
            .backend
            .upload_file_with_dedup(
                pair.remote_root_node_id,
                &conflict_rel,
                &conflict_abs,
                c_loc.size,
                c_loc.mtime_ms,
            )
            .await?;
        if dedup_hit {
            report.dedup_hits = report.dedup_hits.saturating_add(1);
        }
        let c_entry = make_entry(pair.pair_id, &conflict_rel, &c_loc, &c_meta);
        state.backend.save_entry(c_entry.clone()).await?;
        baseline.insert(conflict_key, c_entry);

        download_and_record(state, pair, rel_key, rel, abs, rem, baseline, report).await?;
        (rem.node_id, c_meta.node_id)
    };
    drop(_echo);
    drop(_parent_guards);

    report.conflicts = report.conflicts.saturating_add(1);
    emit_conflict_record(
        state,
        pair,
        device_name,
        rel,
        LocalSyncConflictKind::ModifyVsModify,
        Some(primary_node_id),
        Some(conflict_copy_node_id),
        Some(conflict_rel.clone()),
        local_won,
        format!("concurrent edit on '{rel}'; preserved conflict copy '{conflict_rel}'"),
    )
    .await;
    Ok(())
}

fn get_pair_snapshot(
    state: &SharedState,
    pair_id: SyncPairId,
) -> Result<(SyncFolderPair, Arc<IgnoreMatcher>, String)> {
    let device_name = state
        .config
        .lock()
        .expect("config lock poisoned")
        .device_name
        .clone();
    let pairs = state.pairs.lock().expect("pairs lock poisoned");
    let reg = pairs
        .get(&pair_id)
        .ok_or_else(|| TmError::NotFound(format!("sync pair {pair_id}")))?;
    Ok((reg.pair.clone(), Arc::clone(&reg.ignore), device_name))
}

fn make_entry(
    pair_id: SyncPairId,
    rel_path: &str,
    loc: &LocalFsEntry,
    rem: &RemoteEntryMeta,
) -> SyncEntryState {
    SyncEntryState {
        pair_id,
        rel_path: rel_path.to_string(),
        is_dir: loc.is_dir || rem.is_dir,
        local_size: loc.size,
        local_mtime_ms: loc.mtime_ms,
        local_hash: rem.content_hash,
        remote_node_id: Some(rem.node_id),
        remote_size: rem.size,
        remote_mtime_ms: rem.mtime_ms,
        remote_hash: rem.content_hash,
        last_synced_at: now_unix_ms(),
    }
}

/// Walks the local directory tree, returning `Err` on any `read_dir` / IO / permission error
/// so callers abort delete propagation instead of treating unreadable directories as empty.
fn walk_local_tree(
    root: &Path,
    rel_dir: &str,
    ignore: &IgnoreMatcher,
    out: &mut BTreeMap<String, (String, LocalFsEntry)>,
    ignored: &mut u64,
) -> Result<()> {
    let cur = if rel_dir.is_empty() {
        root.to_path_buf()
    } else {
        join_rel_path(root, rel_dir)?
    };
    let rd = std::fs::read_dir(&cur)?;
    for entry_res in rd {
        let entry = entry_res?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let rel = if rel_dir.is_empty() {
            name
        } else {
            format!("{rel_dir}/{name}")
        };
        if ignore.is_ignored_str(&rel) {
            *ignored = ignored.saturating_add(1);
            continue;
        }
        let meta = match std::fs::symlink_metadata(entry.path()) {
            Ok(m) => m,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => return Err(TmError::Io(err)),
        };
        let mtime_ms = meta.modified().map(unix_ms_from_sys).unwrap_or(0);
        let key = normalize_rel_key(&rel);
        if meta.is_dir() {
            out.insert(
                key,
                (
                    rel.clone(),
                    LocalFsEntry {
                        is_dir: true,
                        size: 0,
                        mtime_ms,
                    },
                ),
            );
            walk_local_tree(root, &rel, ignore, out, ignored)?;
        } else if meta.is_file() {
            out.insert(
                key,
                (
                    rel,
                    LocalFsEntry {
                        is_dir: false,
                        size: meta.len(),
                        mtime_ms,
                    },
                ),
            );
        }
    }
    Ok(())
}

fn walk_remote_tree<'a>(
    backend: &'a dyn LocalSyncBackend,
    root_node_id: tm_core::NodeId,
    rel_dir: &'a str,
    ignore: &'a IgnoreMatcher,
    out: &'a mut BTreeMap<String, (String, RemoteEntryMeta)>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let children = backend.list_dir(root_node_id, rel_dir).await?;
        for child in children {
            let rel = if rel_dir.is_empty() {
                child.name.clone()
            } else {
                format!("{rel_dir}/{}", child.name)
            };
            // Validate remote child names early against traversal/ADS injection.
            let _ = join_rel_path(Path::new("."), &rel)?;
            if ignore.is_ignored_str(&rel) {
                continue;
            }
            let is_dir = child.is_dir;
            let key = normalize_rel_key(&rel);
            out.insert(key, (rel.clone(), child));
            if is_dir {
                walk_remote_tree(backend, root_node_id, &rel, ignore, out).await?;
            }
        }
        Ok(())
    })
}

/// Reads metadata for `abs`, returning `Ok(None)` strictly for `ErrorKind::NotFound` and
/// propagating permission/IO/offline-drive errors as `Err`.
fn read_local_meta(abs: &Path) -> Result<Option<LocalFsEntry>> {
    let meta = match std::fs::symlink_metadata(abs) {
        Ok(m) => m,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(TmError::Io(err)),
    };
    let mtime_ms = meta.modified().map(unix_ms_from_sys).unwrap_or(0);
    if meta.is_dir() {
        Ok(Some(LocalFsEntry {
            is_dir: true,
            size: 0,
            mtime_ms,
        }))
    } else if meta.is_file() {
        Ok(Some(LocalFsEntry {
            is_dir: false,
            size: meta.len(),
            mtime_ms,
        }))
    } else {
        Ok(None)
    }
}

fn relative_slash_path(root: &Path, abs: &Path) -> Option<String> {
    let r = normalize_abs_key(root);
    let a_raw = strip_verbatim_prefix(&abs.to_string_lossy().replace('\\', "/"))
        .trim_end_matches('/')
        .to_string();
    let a_key = a_raw.to_lowercase();
    if a_key.len() <= r.len() || !a_key.starts_with(&r) {
        return None;
    }
    // Check character boundary safely on normalized slash-delimited paths.
    let root_segs: Vec<&str> = r.split('/').filter(|s| !s.is_empty()).collect();
    let abs_segs: Vec<&str> = a_raw.split('/').filter(|s| !s.is_empty()).collect();
    if abs_segs.len() <= root_segs.len() {
        return None;
    }
    for (rs, asg) in root_segs.iter().zip(abs_segs.iter()) {
        if asg.to_lowercase() != *rs {
            return None;
        }
    }
    let rel = abs_segs[root_segs.len()..].join("/");
    if rel.is_empty() { None } else { Some(rel) }
}

fn strip_verbatim_prefix(raw_slash: &str) -> String {
    if let Some(rest) = raw_slash.strip_prefix("//?/UNC/") {
        format!("//{rest}")
    } else if let Some(rest) = raw_slash.strip_prefix("//?/unc/") {
        format!("//{rest}")
    } else if let Some(rest) = raw_slash.strip_prefix("//?/") {
        rest.to_string()
    } else {
        raw_slash.to_string()
    }
}

fn normalize_abs_key(path: &Path) -> String {
    strip_verbatim_prefix(&path.to_string_lossy().replace('\\', "/"))
        .trim_end_matches('/')
        .to_lowercase()
}

fn canonicalize_deepest_existing(path: &Path) -> PathBuf {
    let mut tail = Vec::new();
    let mut cur = path.to_path_buf();
    loop {
        if cur.exists() {
            let base = std::fs::canonicalize(&cur).unwrap_or(cur);
            let mut full = base;
            for seg in tail.into_iter().rev() {
                full.push(seg);
            }
            return full;
        }
        let Some(name) = cur.file_name().map(|n| n.to_os_string()) else {
            return path.to_path_buf();
        };
        tail.push(name);
        if !cur.pop() {
            return path.to_path_buf();
        }
    }
}

fn normalize_canonical_segments(path: &Path) -> Vec<String> {
    let resolved = canonicalize_deepest_existing(path);
    let raw = strip_verbatim_prefix(&resolved.to_string_lossy().replace('\\', "/"));
    let is_unc = raw.starts_with("//");
    let mut segs: Vec<String> = Vec::new();
    if is_unc {
        segs.push("unc".to_string());
    }
    for part in raw.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if segs.len() > usize::from(is_unc) {
                    segs.pop();
                }
            }
            other => segs.push(other.to_lowercase()),
        }
    }
    segs
}

/// Checks whether `a` and `b` overlap after resolving deepest existing ancestors (symlinks,
/// junctions, 8.3 short names), collapsing `..`, normalizing `\\?\UNC\`, and Unicode lowercasing.
pub(crate) fn paths_overlap_canonical(a: &Path, b: &Path) -> bool {
    let na = normalize_canonical_segments(a);
    let nb = normalize_canonical_segments(b);
    if na.is_empty() || nb.is_empty() {
        return false;
    }
    na.starts_with(&nb) || nb.starts_with(&na)
}

fn normalize_rel_str(rel: &str) -> String {
    rel.replace('\\', "/")
        .trim_start_matches("./")
        .trim_matches('/')
        .to_string()
}

fn normalize_rel_key(rel: &str) -> String {
    normalize_rel_str(rel).to_lowercase()
}

/// Joins `rel` onto `root`, rejecting traversal (`..`), ADS (`:`), NUL bytes, and root/prefix components.
pub(crate) fn join_rel_path(root: &Path, rel: &str) -> Result<PathBuf> {
    if rel.contains('\0') {
        return Err(TmError::InvalidPath(format!(
            "relative path contains NUL byte: '{rel}'"
        )));
    }
    let mut p = root.to_path_buf();
    for seg in rel.replace('\\', "/").split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." || seg.contains(':') {
            return Err(TmError::InvalidPath(format!(
                "invalid segment '{seg}' in relative path '{rel}'"
            )));
        }
        for comp in Path::new(seg).components() {
            match comp {
                Component::Normal(os) => p.push(os),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(TmError::InvalidPath(format!(
                        "disallowed path component in '{rel}'"
                    )));
                }
            }
        }
    }
    Ok(p)
}

fn unix_ms_from_sys(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn now_unix_ms() -> i64 {
    unix_ms_from_sys(SystemTime::now())
}

/// Formats UTC `YYYY-MM-DD` from Unix milliseconds (Howard Hinnant civil-from-days).
fn utc_ymd_from_unix_ms(unix_ms: i64) -> String {
    let days = unix_ms.div_euclid(86_400_000);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::BoxFuture;
    use tm_core::NodeId;

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(tag: &str) -> Self {
            let p = std::env::temp_dir().join(format!("tm-localsync-{tag}-{}", NodeId::new()));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone)]
    struct RemoteNode {
        rel_path: String,
        meta: RemoteEntryMeta,
        bytes: Vec<u8>,
    }

    #[derive(Default)]
    struct MockBackend {
        files: Mutex<HashMap<(NodeId, String), RemoteNode>>,
        entries: Mutex<HashMap<(SyncPairId, String), SyncEntryState>>,
        known_hashes: Mutex<HashSet<[u8; 32]>>,
        conflicts: Mutex<Vec<LocalSyncConflictRecord>>,
        renames: Mutex<Vec<(String, String)>>,
        fail_load_entries: AtomicBool,
        use_content_hash: AtomicBool,
    }

    impl MockBackend {
        fn hash_bytes(bytes: &[u8]) -> [u8; 32] {
            let mut h = [0u8; 32];
            for (i, b) in bytes.iter().enumerate() {
                h[i % 32] ^= b.wrapping_add(i as u8);
            }
            h
        }

        fn put_remote(&self, root: NodeId, rel: &str, bytes: Vec<u8>, mtime_ms: i64) {
            let name = rel.rsplit('/').next().unwrap_or(rel).to_string();
            let content_hash = if self.use_content_hash.load(Ordering::Relaxed) {
                Some(Self::hash_bytes(&bytes))
            } else {
                None
            };
            let meta = RemoteEntryMeta {
                node_id: NodeId::new(),
                name,
                is_dir: false,
                size: bytes.len() as u64,
                mtime_ms,
                content_hash,
            };
            self.files.lock().unwrap().insert(
                (root, normalize_rel_key(rel)),
                RemoteNode {
                    rel_path: rel.to_string(),
                    meta,
                    bytes,
                },
            );
        }

        fn put_remote_dir(&self, root: NodeId, rel: &str) {
            let name = rel.rsplit('/').next().unwrap_or(rel).to_string();
            let meta = RemoteEntryMeta {
                node_id: NodeId::new(),
                name,
                is_dir: true,
                size: 0,
                mtime_ms: now_unix_ms(),
                content_hash: None,
            };
            self.files.lock().unwrap().insert(
                (root, normalize_rel_key(rel)),
                RemoteNode {
                    rel_path: rel.to_string(),
                    meta,
                    bytes: Vec::new(),
                },
            );
        }

        fn get_remote(&self, root: NodeId, rel: &str) -> Option<Vec<u8>> {
            self.files
                .lock()
                .unwrap()
                .get(&(root, normalize_rel_key(rel)))
                .map(|n| n.bytes.clone())
        }

        fn has_remote(&self, root: NodeId, rel: &str) -> bool {
            self.files
                .lock()
                .unwrap()
                .contains_key(&(root, normalize_rel_key(rel)))
        }

        fn remove_remote(&self, root: NodeId, rel: &str) {
            self.files
                .lock()
                .unwrap()
                .remove(&(root, normalize_rel_key(rel)));
        }

        fn remote_keys(&self, root: NodeId) -> Vec<String> {
            let mut keys: Vec<String> = self
                .files
                .lock()
                .unwrap()
                .iter()
                .filter(|((r, _), _)| *r == root)
                .map(|(_, node)| node.rel_path.clone())
                .collect();
            keys.sort();
            keys
        }
    }

    impl LocalSyncBackend for MockBackend {
        fn stat(&self, root: NodeId, rel: &str) -> BoxFuture<Result<Option<RemoteEntryMeta>>> {
            let out = self
                .files
                .lock()
                .unwrap()
                .get(&(root, normalize_rel_key(rel)))
                .map(|n| n.meta.clone());
            Box::pin(async move { Ok(out) })
        }

        fn list_dir(&self, root: NodeId, rel_dir: &str) -> BoxFuture<Result<Vec<RemoteEntryMeta>>> {
            let prefix = if rel_dir.is_empty() {
                String::new()
            } else {
                format!("{}/", normalize_rel_key(rel_dir))
            };
            let mut out = Vec::new();
            let guard = self.files.lock().unwrap();
            for ((r, key), node) in guard.iter() {
                if *r != root {
                    continue;
                }
                if !prefix.is_empty() && !key.starts_with(&prefix) {
                    continue;
                }
                let rest = if prefix.is_empty() {
                    key.as_str()
                } else {
                    &key[prefix.len()..]
                };
                if !rest.is_empty() && !rest.contains('/') {
                    out.push(node.meta.clone());
                }
            }
            Box::pin(async move { Ok(out) })
        }

        fn upload_file(
            &self,
            root: NodeId,
            rel: &str,
            local_path: &Path,
            size: u64,
            mtime_ms: i64,
        ) -> BoxFuture<Result<RemoteEntryMeta>> {
            let bytes = std::fs::read(local_path).unwrap_or_default();
            let content_hash = if self.use_content_hash.load(Ordering::Relaxed) {
                let h = Self::hash_bytes(&bytes);
                self.known_hashes.lock().unwrap().insert(h);
                Some(h)
            } else {
                None
            };
            let name = rel.rsplit('/').next().unwrap_or(rel).to_string();
            let key = normalize_rel_key(rel);
            let mut guard = self.files.lock().unwrap();
            let node_id = guard
                .get(&(root, key.clone()))
                .map(|n| n.meta.node_id)
                .unwrap_or_default();
            let meta = RemoteEntryMeta {
                node_id,
                name,
                is_dir: false,
                size,
                mtime_ms,
                content_hash,
            };
            guard.insert(
                (root, key),
                RemoteNode {
                    rel_path: rel.to_string(),
                    meta: meta.clone(),
                    bytes,
                },
            );
            Box::pin(async move { Ok(meta) })
        }

        fn upload_file_with_dedup(
            &self,
            root: NodeId,
            rel: &str,
            local_path: &Path,
            size: u64,
            mtime_ms: i64,
        ) -> BoxFuture<Result<(RemoteEntryMeta, bool)>> {
            let bytes = std::fs::read(local_path).unwrap_or_default();
            let dedup_hit = if self.use_content_hash.load(Ordering::Relaxed) {
                let h = Self::hash_bytes(&bytes);
                self.known_hashes.lock().unwrap().contains(&h)
            } else {
                false
            };
            let fut = self.upload_file(root, rel, local_path, size, mtime_ms);
            Box::pin(async move { Ok((fut.await?, dedup_hit)) })
        }

        fn hash_local_file(&self, local_path: &Path) -> BoxFuture<Result<Option<[u8; 32]>>> {
            let enabled = self.use_content_hash.load(Ordering::Relaxed);
            let path = local_path.to_path_buf();
            Box::pin(async move {
                if !enabled {
                    return Ok(None);
                }
                let bytes = std::fs::read(path)?;
                Ok(Some(Self::hash_bytes(&bytes)))
            })
        }

        fn download_file(
            &self,
            root: NodeId,
            rel: &str,
            dest_path: &Path,
        ) -> BoxFuture<Result<()>> {
            let maybe = self
                .files
                .lock()
                .unwrap()
                .get(&(root, normalize_rel_key(rel)))
                .map(|n| (n.bytes.clone(), n.meta.mtime_ms));
            let dest = dest_path.to_path_buf();
            let rel_owned = rel.to_string();
            Box::pin(async move {
                let (bytes, _mtime) =
                    maybe.ok_or_else(|| TmError::NotFound(format!("remote {rel_owned}")))?;
                if let Some(p) = dest.parent() {
                    std::fs::create_dir_all(p)?;
                }
                std::fs::write(&dest, bytes)?;
                Ok(())
            })
        }

        fn mkdir(&self, root: NodeId, rel: &str) -> BoxFuture<Result<RemoteEntryMeta>> {
            let name = rel.rsplit('/').next().unwrap_or(rel).to_string();
            let meta = RemoteEntryMeta {
                node_id: NodeId::new(),
                name,
                is_dir: true,
                size: 0,
                mtime_ms: now_unix_ms(),
                content_hash: None,
            };
            self.files.lock().unwrap().insert(
                (root, normalize_rel_key(rel)),
                RemoteNode {
                    rel_path: rel.to_string(),
                    meta: meta.clone(),
                    bytes: Vec::new(),
                },
            );
            Box::pin(async move { Ok(meta) })
        }

        fn delete_remote(
            &self,
            root: NodeId,
            rel: &str,
            _is_dir: bool,
        ) -> BoxFuture<Result<()>> {
            self.files
                .lock()
                .unwrap()
                .remove(&(root, normalize_rel_key(rel)));
            Box::pin(async { Ok(()) })
        }

        fn lookup_hash_exists(&self, hash: [u8; 32]) -> BoxFuture<Result<bool>> {
            let exists = self.known_hashes.lock().unwrap().contains(&hash);
            Box::pin(async move { Ok(exists) })
        }

        fn load_entries(&self, pair_id: SyncPairId) -> BoxFuture<Result<Vec<SyncEntryState>>> {
            if self.fail_load_entries.load(Ordering::Acquire) {
                return Box::pin(async { Err(TmError::Internal("SQLITE_BUSY".into())) });
            }
            let out: Vec<SyncEntryState> = self
                .entries
                .lock()
                .unwrap()
                .iter()
                .filter(|((p, _), _)| *p == pair_id)
                .map(|(_, e)| e.clone())
                .collect();
            Box::pin(async move { Ok(out) })
        }

        fn save_entry(&self, entry: SyncEntryState) -> BoxFuture<Result<()>> {
            self.entries
                .lock()
                .unwrap()
                .insert((entry.pair_id, normalize_rel_key(&entry.rel_path)), entry);
            Box::pin(async { Ok(()) })
        }

        fn delete_entry(&self, pair_id: SyncPairId, rel: &str) -> BoxFuture<Result<()>> {
            self.entries
                .lock()
                .unwrap()
                .remove(&(pair_id, normalize_rel_key(rel)));
            Box::pin(async { Ok(()) })
        }

        fn record_conflict(&self, conflict: LocalSyncConflictRecord) -> BoxFuture<Result<()>> {
            self.conflicts.lock().unwrap().push(conflict);
            Box::pin(async { Ok(()) })
        }

        fn rename_remote(
            &self,
            root: NodeId,
            old_rel: &str,
            new_rel: &str,
        ) -> BoxFuture<Result<()>> {
            self.renames
                .lock()
                .unwrap()
                .push((old_rel.to_string(), new_rel.to_string()));
            let mut guard = self.files.lock().unwrap();
            let old_key = normalize_rel_key(old_rel);
            let new_key = normalize_rel_key(new_rel);
            if let Some(mut node) = guard.remove(&(root, old_key)) {
                node.rel_path = new_rel.to_string();
                node.meta.name = new_rel.rsplit('/').next().unwrap_or(new_rel).to_string();
                guard.insert((root, new_key), node);
            }
            Box::pin(async { Ok(()) })
        }
    }

    fn mk_pair(local_path: &Path, mode: SyncFolderMode, extra_ignore: Vec<String>) -> SyncFolderPair {
        SyncFolderPair {
            pair_id: SyncPairId::new(),
            label: "Docs".into(),
            local_path: local_path.to_path_buf(),
            remote_root_node_id: NodeId::new(),
            remote_display_path: "/Computers/PC/Docs".into(),
            mode,
            ignore_patterns: extra_ignore,
            enabled: true,
            last_scan_at: None,
            last_error: None,
        }
    }

    #[test]
    fn loop_overlap_protection_rejects_sync_root_data_dir_and_overlapping_pairs() {
        let sync_root = TempDir::new("syncroot");
        let data_dir = TempDir::new("datadir");
        let pair_a = TempDir::new("pair-a");
        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend,
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "TestPC".into(),
            ),
        );

        let err1 = mgr
            .add_pair(mk_pair(&sync_root.path().join("Sub"), SyncFolderMode::BackupOneWay, vec![]))
            .unwrap_err();
        assert_eq!(err1.error_code(), "loop_detected");

        let err2 = mgr
            .add_pair(mk_pair(data_dir.path(), SyncFolderMode::Bidirectional, vec![]))
            .unwrap_err();
        assert_eq!(err2.error_code(), "loop_detected");

        mgr.add_pair(mk_pair(pair_a.path(), SyncFolderMode::Bidirectional, vec![]))
            .unwrap();
        let err3 = mgr
            .add_pair(mk_pair(&pair_a.path().join("nested"), SyncFolderMode::BackupOneWay, vec![]))
            .unwrap_err();
        assert_eq!(err3.error_code(), "loop_detected");

        // update_protected_paths re-validates existing pairs and disables overlapping ones.
        mgr.update_protected_paths(pair_a.path().to_path_buf(), data_dir.path().to_path_buf());
        let snap = mgr.status_snapshot();
        assert!(!snap.pairs[0].enabled);
        assert!(snap.pairs[0].last_error.is_some());
    }

    #[test]
    fn join_rel_path_rejects_traversal_ads_and_prefixes() {
        let root = Path::new(r"D:\Sync");
        assert!(join_rel_path(root, "sub/file.txt").is_ok());
        assert!(join_rel_path(root, "../escape").is_err());
        assert!(join_rel_path(root, "sub/../../escape").is_err());
        assert!(join_rel_path(root, "a.txt:ads").is_err());
        assert!(join_rel_path(root, "C:/Windows/System32").is_err());
        assert!(join_rel_path(root, "bad\0name").is_err());
    }

    #[test]
    fn canonical_overlap_handles_dotdot_unc_and_unicode() {
        assert!(paths_overlap_canonical(
            Path::new(r"\\?\UNC\Server\Share\Docs\sub"),
            Path::new(r"\\server\share\docs")
        ));
        assert!(paths_overlap_canonical(
            Path::new(r"D:\Root\A\..\B\Child"),
            Path::new(r"D:\Root\B")
        ));
        assert!(paths_overlap_canonical(
            Path::new(r"D:\ThưMục\Sub"),
            Path::new(r"D:\thưmục")
        ));
    }

    #[tokio::test]
    async fn one_way_backup_uploads_ignores_junk_and_never_deletes_local() {
        let sync_root = TempDir::new("ow-sr");
        let data_dir = TempDir::new("ow-dd");
        let local = TempDir::new("ow-local");
        std::fs::create_dir_all(local.path().join("sub")).unwrap();
        std::fs::write(local.path().join("keep.txt"), b"local-data").unwrap();
        std::fs::write(local.path().join("sub/note.md"), b"nested").unwrap();
        std::fs::write(local.path().join("~$lock.docx"), b"junk").unwrap();
        std::fs::write(local.path().join("skip.log"), b"ignored").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-A".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::BackupOneWay, vec!["*.log".into()]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();

        backend.put_remote(root_id, "remote-only.txt", b"cloud".to_vec(), now_unix_ms());

        let rep = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep.uploaded, 2);
        assert_eq!(rep.created_dirs, 1);
        assert_eq!(rep.downloaded, 0);
        assert_eq!(rep.deleted_local, 0);
        assert_eq!(backend.get_remote(root_id, "keep.txt").unwrap(), b"local-data");
        assert_eq!(backend.get_remote(root_id, "sub/note.md").unwrap(), b"nested");
        assert!(!backend.has_remote(root_id, "~$lock.docx"));
        assert!(!backend.has_remote(root_id, "skip.log"));
        assert!(!local.path().join("remote-only.txt").exists());

        backend.remove_remote(root_id, "keep.txt");
        let rep2 = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep2.deleted_local, 0);
        assert!(local.path().join("keep.txt").exists());
        assert_eq!(backend.get_remote(root_id, "keep.txt").unwrap(), b"local-data");
    }

    #[tokio::test]
    async fn bidirectional_sync_propagates_adds_deletes_and_conflicts() {
        let sync_root = TempDir::new("bi-sr");
        let data_dir = TempDir::new("bi-dd");
        let local = TempDir::new("bi-local");
        std::fs::write(local.path().join("a.txt"), b"from-local").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-B".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();

        backend.put_remote_dir(root_id, "cloud-dir");
        backend.put_remote(root_id, "cloud-dir/b.txt", b"from-cloud".to_vec(), now_unix_ms());

        let r1 = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r1.uploaded, 1);
        assert_eq!(r1.downloaded, 1);
        assert_eq!(backend.get_remote(root_id, "a.txt").unwrap(), b"from-local");
        assert_eq!(
            std::fs::read(local.path().join("cloud-dir/b.txt")).unwrap(),
            b"from-cloud"
        );

        let local_mtime = now_unix_ms();
        std::fs::write(local.path().join("a.txt"), b"local-v2-longer").unwrap();
        backend.put_remote(root_id, "a.txt", b"remote-v2".to_vec(), local_mtime + 60_000);

        let r2 = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r2.conflicts, 1);
        assert_eq!(std::fs::read(local.path().join("a.txt")).unwrap(), b"remote-v2");
        let keys = backend.remote_keys(root_id);
        let conflict_key = keys
            .iter()
            .find(|k| k.contains("(Conflict - PC-B "))
            .expect("expected conflict copy");
        assert_eq!(backend.get_remote(root_id, conflict_key).unwrap(), b"local-v2-longer");
        assert_eq!(
            std::fs::read(local.path().join(conflict_key)).unwrap(),
            b"local-v2-longer"
        );

        // Second same-day conflict must create a distinct `(2)` copy rather than overwriting.
        std::fs::write(local.path().join("a.txt"), b"local-v3").unwrap();
        backend.put_remote(root_id, "a.txt", b"remote-v3".to_vec(), local_mtime + 120_000);
        let r2b = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r2b.conflicts, 1);
        let conflict_copies: Vec<String> = backend
            .remote_keys(root_id)
            .into_iter()
            .filter(|k| k.contains("(Conflict - PC-B "))
            .collect();
        assert_eq!(conflict_copies.len(), 2);

        backend.remove_remote(root_id, "cloud-dir/b.txt");
        let r3 = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r3.deleted_local, 1);
        assert!(!local.path().join("cloud-dir/b.txt").exists());

        std::fs::remove_file(local.path().join("a.txt")).unwrap();
        let r4 = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r4.deleted_remote, 1);
        assert!(!backend.has_remote(root_id, "a.txt"));
    }

    #[tokio::test]
    async fn safe_delete_preserves_ignored_files_pass1_children_and_delete_vs_modify() {
        let sync_root = TempDir::new("sd-sr");
        let data_dir = TempDir::new("sd-dd");
        let local = TempDir::new("sd-local");
        std::fs::create_dir_all(local.path().join("keepdir")).unwrap();
        std::fs::write(local.path().join("keepdir/tracked.txt"), b"v1").unwrap();
        std::fs::write(local.path().join("keepdir/local.bak"), b"ignored-keep").unwrap();
        std::fs::write(local.path().join("editme.txt"), b"v1").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-S".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();
        mgr.reconcile_now().await.unwrap();

        // Remotely delete keepdir and editme.txt, while adding keepdir/new.txt locally and editing editme.txt locally.
        backend.remove_remote(root_id, "keepdir");
        backend.remove_remote(root_id, "keepdir/tracked.txt");
        backend.remove_remote(root_id, "editme.txt");
        std::fs::write(local.path().join("keepdir/new.txt"), b"new-local").unwrap();
        std::fs::write(local.path().join("editme.txt"), b"unsynced-edit-longer").unwrap();

        let rep = mgr.reconcile_now().await.unwrap().pop().unwrap();
        // Unsynced edit survives and is re-uploaded as conflict; ignored file and new child survive!
        assert!(local.path().join("keepdir/local.bak").exists());
        assert!(local.path().join("keepdir/new.txt").exists());
        assert!(local.path().join("editme.txt").exists());
        assert_eq!(backend.get_remote(root_id, "editme.txt").unwrap(), b"unsynced-edit-longer");
        assert!(rep.conflicts >= 1);
    }

    #[tokio::test]
    async fn case_only_rename_and_type_mismatch_and_load_entries_error_and_missing_root() {
        let sync_root = TempDir::new("misc-sr");
        let data_dir = TempDir::new("misc-dd");
        let local = TempDir::new("misc-local");
        std::fs::write(local.path().join("Notes.txt"), b"hello").unwrap();

        let backend = Arc::new(MockBackend::default());
        backend.use_content_hash.store(true, Ordering::Relaxed);
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-M".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();
        mgr.reconcile_now().await.unwrap();

        // Case-only rename on NTFS must NOT delete the file on either side.
        std::fs::rename(local.path().join("Notes.txt"), local.path().join("notes.txt")).unwrap();
        let r_case = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r_case.deleted_remote, 0);
        assert_eq!(r_case.deleted_local, 0);
        assert!(backend.has_remote(root_id, "notes.txt"));
        assert!(local.path().join("notes.txt").exists());

        // Type mismatch (local file vs remote dir) must report conflict without overwriting.
        std::fs::write(local.path().join("clash"), b"file").unwrap();
        backend.put_remote_dir(root_id, "clash");
        let r_clash = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(r_clash.conflicts, 1);
        assert!(!r_clash.errors.is_empty());

        // load_entries error must abort reconcile cleanly instead of treating baseline as empty.
        backend.fail_load_entries.store(true, Ordering::Release);
        assert!(mgr.reconcile_now().await.is_err());
        backend.fail_load_entries.store(false, Ordering::Release);

        // Missing local root (deleted/unplugged after registration) must NOT wipe remote files.
        let missing_dir = sync_root.path().parent().unwrap().join(format!("tm-missing-{}", NodeId::new()));
        std::fs::create_dir_all(&missing_dir).unwrap();
        let p2 = mk_pair(&missing_dir, SyncFolderMode::Bidirectional, vec![]);
        let r2_id = p2.remote_root_node_id;
        backend.put_remote(r2_id, "precious.txt", b"safe".to_vec(), now_unix_ms());
        mgr.add_pair(p2).unwrap();
        std::fs::remove_dir_all(&missing_dir).unwrap();
        let r_miss = mgr.reconcile_now().await.unwrap();
        let miss_rep = r_miss.into_iter().find(|r| r.errors.iter().any(|e| e.contains("local root"))).unwrap();
        assert_eq!(miss_rep.deleted_remote, 0);
        assert!(backend.has_remote(r2_id, "precious.txt"));
    }

    #[tokio::test]
    async fn global_ignore_dedup_hits_and_initial_hash_match() {
        let sync_root = TempDir::new("gi-sr");
        let data_dir = TempDir::new("gi-dd");
        let local = TempDir::new("gi-local");
        std::fs::write(local.path().join("dup1.bin"), b"identical-content").unwrap();
        std::fs::write(local.path().join("dup2.bin"), b"identical-content").unwrap();
        std::fs::write(local.path().join("secret.skip"), b"nope").unwrap();
        std::fs::write(local.path().join("same.txt"), b"same-body").unwrap();

        let backend = Arc::new(MockBackend::default());
        backend.use_content_hash.store(true, Ordering::Relaxed);
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-G".into(),
            ),
        );
        mgr.set_global_ignore_patterns(&["*.skip".into()]).unwrap();
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let root_id = pair.remote_root_node_id;
        // Remote already has same.txt with identical content but much older mtime (> 2s).
        backend.put_remote(root_id, "same.txt", b"same-body".to_vec(), 1_000);
        mgr.add_pair(pair).unwrap();

        let rep = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert!(!backend.has_remote(root_id, "secret.skip"));
        assert_eq!(rep.conflicts, 0);
        assert_eq!(rep.dedup_hits, 1);
    }

    #[tokio::test]
    async fn incremental_dir_event_walks_nested_files() {
        let sync_root = TempDir::new("inc-sr");
        let data_dir = TempDir::new("inc-dd");
        let local = TempDir::new("inc-local");
        std::fs::create_dir_all(local.path().join("moved_dir/inner")).unwrap();
        std::fs::write(local.path().join("moved_dir/inner/doc.txt"), b"nested").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-I".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let pid = pair.pair_id;
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();

        let rep = mgr
            .sync_changed_paths(pid, &["moved_dir".into()])
            .await
            .unwrap();
        assert_eq!(rep.uploaded, 1);
        assert_eq!(
            backend.get_remote(root_id, "moved_dir/inner/doc.txt").as_deref(),
            Some(b"nested".as_slice())
        );

        // Removing local dir and emitting only the dir path expands baseline children.
        std::fs::remove_dir_all(local.path().join("moved_dir")).unwrap();
        let rep_del = mgr
            .sync_changed_paths(pid, &["moved_dir".into()])
            .await
            .unwrap();
        assert!(rep_del.deleted_remote >= 2);
        assert!(!backend.has_remote(root_id, "moved_dir/inner/doc.txt"));
    }

    #[tokio::test]
    async fn pause_resume_and_live_watcher_event_trigger() {
        let sync_root = TempDir::new("wt-sr");
        let data_dir = TempDir::new("wt-dd");
        let local = TempDir::new("wt-local");

        let backend = Arc::new(MockBackend::default());
        let mut cfg = LocalSyncConfig::new(
            sync_root.path().to_path_buf(),
            data_dir.path().to_path_buf(),
            "LivePC".into(),
        );
        cfg.debounce_ms = 120;
        let mgr = LocalSyncManager::new(backend.clone(), cfg);
        let pair = mk_pair(local.path(), SyncFolderMode::BackupOneWay, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();

        mgr.pause();
        assert_eq!(mgr.reconcile_now().await.unwrap_err().error_code(), "paused");
        assert!(mgr.status_snapshot().paused);
        mgr.resume();
        assert!(!mgr.status_snapshot().paused);

        mgr.start_watching(tokio::runtime::Handle::current()).unwrap();
        let target = local.path().join("live.txt");
        std::fs::write(&target, b"event-driven").unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if backend.get_remote(root_id, "live.txt").as_deref() == Some(b"event-driven") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        mgr.stop_watching();

        assert_eq!(
            backend.get_remote(root_id, "live.txt").as_deref(),
            Some(b"event-driven".as_slice())
        );
    }

    #[test]
    fn utc_ymd_formats_known_dates() {
        assert_eq!(utc_ymd_from_unix_ms(0), "1970-01-01");
        assert_eq!(utc_ymd_from_unix_ms(1_798_761_600_000), "2027-01-01");
    }

    #[tokio::test]
    async fn same_size_fast_edit_within_2s_and_remote_hash_change_are_detected() {
        let sync_root = TempDir::new("fast-sr");
        let data_dir = TempDir::new("fast-dd");
        let local = TempDir::new("fast-local");
        let file = local.path().join("doc.txt");
        std::fs::write(&file, b"AAAA").unwrap();

        let backend = Arc::new(MockBackend::default());
        backend.use_content_hash.store(true, Ordering::Relaxed);
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-Fast".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let pair_id = pair.pair_id;
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();
        mgr.reconcile_now().await.unwrap();
        assert_eq!(backend.get_remote(root_id, "doc.txt").unwrap(), b"AAAA");

        // Same-size edit ONLY 50 ms later (well within 2s!) must still be detected and uploaded.
        tokio::time::sleep(Duration::from_millis(50)).await;
        std::fs::write(&file, b"BBBB").unwrap();
        let rep = mgr
            .sync_changed_paths(pair_id, &["doc.txt".into()])
            .await
            .unwrap();
        assert_eq!(rep.uploaded, 1);
        assert_eq!(backend.get_remote(root_id, "doc.txt").unwrap(), b"BBBB");

        // Remote edit with identical size and identical mtime_ms, differing ONLY in content_hash
        // (same node_id) must be detected by `is_remote_changed` and downloaded.
        {
            let mut guard = backend.files.lock().unwrap();
            let entry = guard.get_mut(&(root_id, "doc.txt".to_string())).unwrap();
            entry.bytes = b"CCCC".to_vec();
            entry.meta.content_hash = Some(MockBackend::hash_bytes(b"CCCC"));
        }
        let rep2 = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep2.downloaded, 1);
        assert_eq!(std::fs::read(&file).unwrap(), b"CCCC");
    }

    #[tokio::test]
    async fn conflicts_record_to_backend_case_renames_propagate_and_3way_hash_dedups() {
        let sync_root = TempDir::new("cr-sr");
        let data_dir = TempDir::new("cr-dd");
        let local = TempDir::new("cr-local");
        std::fs::write(local.path().join("Notes.txt"), b"v1").unwrap();
        std::fs::write(local.path().join("same.txt"), b"init").unwrap();
        std::fs::write(local.path().join("delmod.txt"), b"orig").unwrap();

        let backend = Arc::new(MockBackend::default());
        backend.use_content_hash.store(true, Ordering::Relaxed);
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-CR".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();
        mgr.reconcile_now().await.unwrap();

        // 1. Local case-only rename propagates to remote via `rename_remote`.
        std::fs::rename(local.path().join("Notes.txt"), local.path().join("notes.txt")).unwrap();
        let _ = mgr.reconcile_now().await.unwrap();
        assert!(
            backend
                .renames
                .lock()
                .unwrap()
                .iter()
                .any(|(o, n)| o == "Notes.txt" && n == "notes.txt")
        );
        assert_eq!(
            backend
                .files
                .lock()
                .unwrap()
                .get(&(root_id, "notes.txt".to_string()))
                .unwrap()
                .meta
                .name,
            "notes.txt"
        );

        // 1b. Remote-only case rename propagates locally via in-place rename.
        {
            let mut guard = backend.files.lock().unwrap();
            let node = guard.get_mut(&(root_id, "notes.txt".to_string())).unwrap();
            node.rel_path = "NOTES.TXT".to_string();
            node.meta.name = "NOTES.TXT".to_string();
        }
        let _ = mgr.reconcile_now().await.unwrap();
        let disk_name = std::fs::read_dir(local.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .find(|n| n.eq_ignore_ascii_case("notes.txt"))
            .unwrap();
        assert_eq!(disk_name, "NOTES.TXT");
        // Restore casing for step 3 below.
        std::fs::rename(local.path().join("NOTES.TXT"), local.path().join("notes.txt")).unwrap();
        let _ = mgr.reconcile_now().await.unwrap();

        // 2. 3-way (true, true) with identical content hash deduplicates with ZERO conflicts!
        tokio::time::sleep(Duration::from_millis(40)).await;
        std::fs::write(local.path().join("same.txt"), b"identical-v2").unwrap();
        backend.put_remote(
            root_id,
            "same.txt",
            b"identical-v2".to_vec(),
            now_unix_ms() + 30_000,
        );
        let rep_dedup = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep_dedup.conflicts, 0);
        assert!(backend.conflicts.lock().unwrap().is_empty());

        // 3. Delete-vs-modify, Modify-vs-modify, and TypeMismatch all invoke `record_conflict`.
        tokio::time::sleep(Duration::from_millis(40)).await;
        std::fs::write(local.path().join("delmod.txt"), b"local-modified").unwrap();
        backend.remove_remote(root_id, "delmod.txt");

        std::fs::write(local.path().join("notes.txt"), b"local-conflict-v2").unwrap();
        backend.put_remote(
            root_id,
            "notes.txt",
            b"remote-conflict-v2".to_vec(),
            now_unix_ms() + 60_000,
        );

        std::fs::write(local.path().join("mismatch"), b"as-file").unwrap();
        backend.put_remote_dir(root_id, "mismatch");

        let rep_conf = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep_conf.conflicts, 3);
        let recorded = backend.conflicts.lock().unwrap().clone();
        assert_eq!(recorded.len(), 3);
        assert!(recorded.iter().any(|c| c.kind == LocalSyncConflictKind::DeleteVsModify));
        assert!(recorded.iter().any(|c| c.kind == LocalSyncConflictKind::ModifyVsModify && c.conflict_copy_node_id.is_some()));
        assert!(recorded.iter().any(|c| c.kind == LocalSyncConflictKind::TypeMismatch));
    }

    #[tokio::test]
    async fn removing_default_bak_ignore_syncs_bak_while_internal_tm2dl_tmp_stays_ignored() {
        let sync_root = TempDir::new("ign-sr");
        let data_dir = TempDir::new("ign-dd");
        let local = TempDir::new("ign-local");
        std::fs::write(local.path().join("db.bak"), b"backup-bytes").unwrap();
        std::fs::write(local.path().join("partial.tm2dl.tmp"), b"staging").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-Ign".into(),
            ),
        );
        // Default global ignores include *.bak.
        assert!(mgr.global_ignore_patterns().iter().any(|p| p == "*.bak"));

        // Clear all user global ignore patterns (removing *.bak and *.tmp).
        mgr.set_global_ignore_patterns(&[]).unwrap();
        let pair = mk_pair(local.path(), SyncFolderMode::BackupOneWay, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();

        let rep = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep.uploaded, 1);
        assert_eq!(backend.get_remote(root_id, "db.bak").unwrap(), b"backup-bytes");
        // Internal download temp file is ALWAYS ignored even with empty user ignore list.
        assert!(!backend.has_remote(root_id, "partial.tm2dl.tmp"));
    }

    #[tokio::test]
    async fn nested_folder_tree_deletes_in_one_pass_both_directions() {
        let sync_root = TempDir::new("tree-sr");
        let data_dir = TempDir::new("tree-dd");
        let local = TempDir::new("tree-local");
        std::fs::create_dir_all(local.path().join("a/b/c")).unwrap();
        std::fs::write(local.path().join("a/b/c/file.txt"), b"deep").unwrap();
        std::fs::create_dir_all(local.path().join("x/y/z")).unwrap();
        std::fs::write(local.path().join("x/y/z/leaf.txt"), b"leaf").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mgr = LocalSyncManager::new(
            backend.clone(),
            LocalSyncConfig::new(
                sync_root.path().to_path_buf(),
                data_dir.path().to_path_buf(),
                "PC-Tree".into(),
            ),
        );
        let pair = mk_pair(local.path(), SyncFolderMode::Bidirectional, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();
        mgr.reconcile_now().await.unwrap();

        // Remote deletes entire a/b/c/file.txt tree; local deletes entire x/y/z/leaf.txt tree.
        backend.remove_remote(root_id, "a/b/c/file.txt");
        backend.remove_remote(root_id, "a/b/c");
        backend.remove_remote(root_id, "a/b");
        backend.remove_remote(root_id, "a");
        std::fs::remove_dir_all(local.path().join("x")).unwrap();

        // ONE single reconcile pass must remove every nested file and directory with zero ghosts!
        let rep = mgr.reconcile_now().await.unwrap().pop().unwrap();
        assert_eq!(rep.deleted_local, 4);
        assert_eq!(rep.deleted_remote, 4);
        assert!(!local.path().join("a").exists());
        assert!(!backend.has_remote(root_id, "x"));
        assert!(!backend.has_remote(root_id, "x/y"));
        assert!(!backend.has_remote(root_id, "x/y/z"));
        assert!(!backend.has_remote(root_id, "x/y/z/leaf.txt"));
    }

    #[test]
    fn watcher_filters_any_continuous_and_validates_pair_paths_and_echo_grace() {
        let events = vec![
            DebouncedEvent::new(PathBuf::from("copying.iso"), DebouncedEventKind::AnyContinuous),
            DebouncedEvent::new(PathBuf::from("ready.txt"), DebouncedEventKind::Any),
        ];
        assert_eq!(
            filter_completed_debounced_paths(events),
            vec![PathBuf::from("ready.txt")]
        );

        let sync_root = TempDir::new("val-sr");
        let data_dir = TempDir::new("val-dd");
        let file_path = data_dir.path().parent().unwrap().join(format!("tm-notdir-{}.txt", NodeId::new()));
        std::fs::write(&file_path, b"not a dir").unwrap();

        let backend = Arc::new(MockBackend::default());
        let mut cfg = LocalSyncConfig::new(
            sync_root.path().to_path_buf(),
            data_dir.path().to_path_buf(),
            "PC-Val".into(),
        );
        cfg.debounce_ms = 1_500;
        let mgr = LocalSyncManager::new(backend, cfg);

        // Echo grace = 2 * debounce_ms + 1500ms = 4500ms.
        assert_eq!(mgr.state.echo_grace(), Duration::from_millis(4_500));

        // Relative path rejected.
        assert!(mgr.validate_pair_path(Path::new("relative/folder")).is_err());
        // Missing directory rejected.
        let missing = sync_root.path().parent().unwrap().join(format!("tm-nope-{}", NodeId::new()));
        assert!(mgr.validate_pair_path(&missing).is_err());
        // Regular file rejected.
        assert!(mgr.validate_pair_path(&file_path).is_err());
        let _ = std::fs::remove_file(&file_path);
    }

    #[tokio::test]
    async fn notify_remote_paths_changed_triggers_debounced_reconcile_for_matching_bidirectional_pairs() {
        let sync_root = TempDir::new("nr-sr");
        let data_dir = TempDir::new("nr-dd");
        let bi_local = TempDir::new("nr-bi");
        let ow_local = TempDir::new("nr-ow");

        let backend = Arc::new(MockBackend::default());
        let mut cfg = LocalSyncConfig::new(
            sync_root.path().to_path_buf(),
            data_dir.path().to_path_buf(),
            "PC-NR".into(),
        );
        cfg.debounce_ms = 60;
        let mgr = LocalSyncManager::new(backend.clone(), cfg);

        let mut bi_pair = mk_pair(bi_local.path(), SyncFolderMode::Bidirectional, vec![]);
        bi_pair.remote_display_path = "/Work/Projects".into();
        let bi_id = bi_pair.pair_id;
        let bi_root = bi_pair.remote_root_node_id;
        mgr.add_pair(bi_pair).unwrap();

        let mut ow_pair = mk_pair(ow_local.path(), SyncFolderMode::BackupOneWay, vec![]);
        ow_pair.remote_display_path = "/Work/Projects".into();
        mgr.add_pair(ow_pair).unwrap();

        // Unrelated remote path matches 0 pairs.
        assert!(
            mgr.notify_remote_paths_changed(&["/Photos/pic.jpg".into()])
                .is_empty()
        );

        // Place new remote file under bi_root and notify with matching path (case-insensitive).
        backend.put_remote(bi_root, "spec.md", b"from-cloud".to_vec(), now_unix_ms());
        let matched = mgr.notify_remote_paths_changed(&["work/projects/spec.md".into()]);
        assert_eq!(matched, vec![bi_id]);

        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if bi_local.path().join("spec.md").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        assert_eq!(
            std::fs::read(bi_local.path().join("spec.md")).unwrap(),
            b"from-cloud"
        );
        // BackupOneWay pair never downloads.
        assert!(!ow_local.path().join("spec.md").exists());
    }

    #[tokio::test]
    async fn transient_watcher_error_unwedges_watched_paths_and_rewatches_existing_dir() {
        let sync_root = TempDir::new("rw-sr");
        let data_dir = TempDir::new("rw-dd");
        let local = TempDir::new("rw-local");

        let backend = Arc::new(MockBackend::default());
        let mut cfg = LocalSyncConfig::new(
            sync_root.path().to_path_buf(),
            data_dir.path().to_path_buf(),
            "PC-RW".into(),
        );
        cfg.debounce_ms = 100;
        let mgr = LocalSyncManager::new(backend.clone(), cfg);
        let pair = mk_pair(local.path(), SyncFolderMode::BackupOneWay, vec![]);
        let root_id = pair.remote_root_node_id;
        mgr.add_pair(pair).unwrap();
        mgr.start_watching(tokio::runtime::Handle::current()).unwrap();
        assert!(
            mgr.state
                .watched_paths
                .lock()
                .unwrap()
                .contains(local.path())
        );

        // Simulate transient notify error: path still exists on disk, so recover_watcher_paths
        // removes it from watched_paths and re-arms watching cleanly.
        mgr.state
            .recover_watcher_paths(&[local.path().to_path_buf()], "transient rearm error");
        assert!(
            mgr.state
                .watched_paths
                .lock()
                .unwrap()
                .contains(local.path())
        );

        std::fs::write(local.path().join("after_recover.txt"), b"recovered").unwrap();
        let deadline = Instant::now() + Duration::from_secs(4);
        while Instant::now() < deadline {
            if backend.get_remote(root_id, "after_recover.txt").as_deref()
                == Some(b"recovered".as_slice())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        mgr.stop_watching();
        assert_eq!(
            backend.get_remote(root_id, "after_recover.txt").as_deref(),
            Some(b"recovered".as_slice())
        );
    }
}
