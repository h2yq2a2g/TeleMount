//! LRU Auto-Dehydration Space Manager using `GetCompressedFileSizeW` and `CfDehydratePlaceholder`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tm_core::{CacheUsageSummary, Result, TmError};

use crate::echo::{DEFAULT_ECHO_GRACE, EchoSuppressor};
use crate::port::{CfBackendPort, DehydrationCandidate};

/// Pure dehydration plan produced by [`plan_lru_dehydration`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LruDehydrationPlan {
    pub current_bytes: u64,
    pub limit_bytes: u64,
    pub bytes_to_free: u64,
    pub candidates: Vec<DehydrationCandidate>,
}

/// Summary returned after enforcing the cache limit or freeing all unpinned space.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DehydrateOutcome {
    pub dehydrated_files: u64,
    pub reclaimed_bytes: u64,
    pub skipped_locked: u64,
    pub skipped_missing: u64,
    pub errors: Vec<String>,
}

/// Orders all candidates with `hydrated_bytes > 0` oldest-first (ties broken by `node_id`).
pub(crate) fn ordered_dehydration_candidates(
    candidates: &[DehydrationCandidate],
) -> Vec<DehydrationCandidate> {
    let mut ordered: Vec<DehydrationCandidate> = candidates
        .iter()
        .filter(|c| c.hydrated_bytes > 0)
        .cloned()
        .collect();
    ordered.sort_by_key(|c| (c.last_access_ns, c.node_id));
    ordered
}

/// Computes the deterministic LRU eviction list to bring `current_bytes` at or below `limit_bytes`.
///
/// Oldest `last_access_ns` entries are selected first (ties broken by `node_id`).
pub fn plan_lru_dehydration(
    candidates: &[DehydrationCandidate],
    current_bytes: u64,
    limit_bytes: u64,
) -> LruDehydrationPlan {
    let bytes_to_free = current_bytes.saturating_sub(limit_bytes);
    if bytes_to_free == 0 {
        return LruDehydrationPlan {
            current_bytes,
            limit_bytes,
            bytes_to_free: 0,
            candidates: Vec::new(),
        };
    }

    let ordered = ordered_dehydration_candidates(candidates);
    let mut selected = Vec::new();
    let mut freed = 0u64;
    for item in ordered {
        if freed >= bytes_to_free {
            break;
        }
        freed = freed.saturating_add(item.hydrated_bytes);
        selected.push(item);
    }

    LruDehydrationPlan {
        current_bytes,
        limit_bytes,
        bytes_to_free,
        candidates: selected,
    }
}

/// Returns physical bytes allocated on disk for `path`.
///
/// On Windows uses `GetCompressedFileSizeW` so NTFS sparse/dehydrated placeholders report `0`.
#[cfg(windows)]
pub fn physical_size_on_disk(path: &Path) -> Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows::Win32::Foundation::{ERROR_SUCCESS, GetLastError, SetLastError};
    use windows::Win32::Storage::FileSystem::{GetCompressedFileSizeW, INVALID_FILE_SIZE};
    use windows::core::PCWSTR;

    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut high = 0u32;
    // Clear thread last-error so a legitimate size with low DWORD == INVALID_FILE_SIZE (e.g. 4 GiB - 1)
    // is never misclassified as an error from a stale prior Win32 call.
    unsafe { SetLastError(ERROR_SUCCESS) };
    let low = unsafe { GetCompressedFileSizeW(PCWSTR::from_raw(wide.as_ptr()), Some(&mut high)) };
    if low == INVALID_FILE_SIZE {
        let err = unsafe { GetLastError() };
        if err != ERROR_SUCCESS {
            return Err(TmError::Io(std::io::Error::from_raw_os_error(err.0 as i32)));
        }
    }
    Ok((u64::from(high) << 32) | u64::from(low))
}

#[cfg(not(windows))]
pub fn physical_size_on_disk(path: &Path) -> Result<u64> {
    Ok(std::fs::metadata(path)?.len())
}

/// Classifies local Sync Root disk usage across cloud-only, cached, and pinned files.
#[derive(Clone)]
pub struct SpaceManager {
    sync_root: PathBuf,
    cache_limit_bytes: Arc<AtomicU64>,
    backend: Arc<dyn CfBackendPort>,
    echo: Arc<EchoSuppressor>,
}

impl SpaceManager {
    /// Creates a new `SpaceManager` guarding `sync_root` against `cache_limit_bytes`.
    pub fn new(
        sync_root: PathBuf,
        cache_limit_bytes: u64,
        backend: Arc<dyn CfBackendPort>,
        echo: Arc<EchoSuppressor>,
    ) -> Self {
        Self {
            sync_root,
            cache_limit_bytes: Arc::new(AtomicU64::new(cache_limit_bytes)),
            backend,
            echo,
        }
    }

    /// Returns the currently configured cache limit in bytes.
    pub fn cache_limit_bytes(&self) -> u64 {
        self.cache_limit_bytes.load(Ordering::Relaxed)
    }

    /// Updates the cache limit dynamically without restarting the Sync Root.
    pub fn set_cache_limit_bytes(&self, limit_bytes: u64) {
        self.cache_limit_bytes.store(limit_bytes, Ordering::Relaxed);
    }

    /// Walks the Sync Root and summarizes cloud-only, cached (unpinned), and pinned file sizes.
    pub fn compute_usage(&self) -> Result<CacheUsageSummary> {
        let mut summary = CacheUsageSummary {
            limit_bytes: self.cache_limit_bytes(),
            hydrated_unpinned_bytes: 0,
            pinned_bytes: 0,
            total_on_disk_bytes: 0,
            cloud_only_files: 0,
            cached_files: 0,
            pinned_files: 0,
        };
        if !self.sync_root.exists() {
            return Ok(summary);
        }
        walk_usage(&self.sync_root, &mut summary);
        Ok(summary)
    }

    /// Enforces `cache_limit_bytes` by dehydrating oldest unpinned `InSync` placeholders.
    pub async fn enforce_limit(&self) -> Result<DehydrateOutcome> {
        self.dehydrate_to_limit(self.cache_limit_bytes()).await
    }

    /// Manually dehydrates all unpinned `InSync` placeholders ("Free Unpinned Space").
    pub async fn free_all_unpinned_space(&self) -> Result<DehydrateOutcome> {
        self.dehydrate_to_limit(0).await
    }

    async fn dehydrate_to_limit(&self, limit_bytes: u64) -> Result<DehydrateOutcome> {
        let raw_candidates = self.backend.lru_dehydration_candidates().await?;
        let sync_root = self.sync_root.clone();
        let echo = Arc::clone(&self.echo);

        let (outcome, updated_sizes) = tokio::task::spawn_blocking(move || {
            let mut measured = Vec::with_capacity(raw_candidates.len());
            let mut total_unpinned = 0u64;
            let mut skipped_missing = 0u64;
            let mut path_errors = Vec::new();

            for mut cand in raw_candidates {
                let abs = match crate::sync_root::safe_join_rel_path(&sync_root, &cand.rel_path) {
                    Ok(p) => p,
                    Err(err) => {
                        path_errors.push(format!("{}: {err}", cand.rel_path));
                        continue;
                    }
                };
                if !abs.exists() {
                    skipped_missing = skipped_missing.saturating_add(1);
                    continue;
                }
                match physical_size_on_disk(&abs) {
                    Ok(on_disk) => {
                        cand.hydrated_bytes = on_disk;
                        total_unpinned = total_unpinned.saturating_add(on_disk);
                        if on_disk > 0 {
                            measured.push(cand);
                        }
                    }
                    Err(_) => {
                        skipped_missing = skipped_missing.saturating_add(1);
                    }
                }
            }

            let bytes_to_free = total_unpinned.saturating_sub(limit_bytes);
            let ordered = ordered_dehydration_candidates(&measured);
            let (mut outcome, dehydrated_nodes) =
                execute_dehydration_until_freed(&ordered, bytes_to_free, |cand| {
                    let abs = crate::sync_root::safe_join_rel_path(&sync_root, &cand.rel_path)?;
                    let _guard = echo.suppress(&cand.rel_path, DEFAULT_ECHO_GRACE);
                    dehydrate_file_os(&abs)
                });
            outcome.skipped_missing = outcome.skipped_missing.saturating_add(skipped_missing);
            outcome.errors.extend(path_errors);

            let mut updated = Vec::with_capacity(dehydrated_nodes.len());
            for (node_id, rel_path) in dehydrated_nodes {
                if let Ok(abs) = crate::sync_root::safe_join_rel_path(&sync_root, &rel_path)
                    && let Ok(after) = physical_size_on_disk(&abs)
                {
                    updated.push((node_id, after));
                }
            }
            (outcome, updated)
        })
        .await
        .map_err(|e| TmError::Internal(format!("LRU dehydration task failed: {e}")))?;

        // Update hydrated byte counts ONLY for actually dehydrated entries, without bumping LRU recency.
        for (node_id, after) in updated_sizes {
            let _ = self.backend.update_hydrated_bytes(node_id, after).await;
        }
        Ok(outcome)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DehydrateStep {
    Dehydrated,
    SkippedLocked,
    SkippedMissing,
}

/// Walks ordered candidates until `bytes_to_free` is actually reclaimed, continuing past locked/missing
/// or failed entries so the cache reaches `limit_bytes` in a single pass.
pub(crate) fn execute_dehydration_until_freed<F>(
    ordered: &[DehydrationCandidate],
    bytes_to_free: u64,
    mut dehydrate_fn: F,
) -> (DehydrateOutcome, Vec<(tm_core::NodeId, String)>)
where
    F: FnMut(&DehydrationCandidate) -> Result<DehydrateStep>,
{
    let mut outcome = DehydrateOutcome::default();
    let mut dehydrated = Vec::new();
    let mut freed = 0u64;
    for cand in ordered {
        if freed >= bytes_to_free {
            break;
        }
        match dehydrate_fn(cand) {
            Ok(DehydrateStep::Dehydrated) => {
                outcome.dehydrated_files = outcome.dehydrated_files.saturating_add(1);
                outcome.reclaimed_bytes = outcome.reclaimed_bytes.saturating_add(cand.hydrated_bytes);
                freed = freed.saturating_add(cand.hydrated_bytes);
                dehydrated.push((cand.node_id, cand.rel_path.clone()));
            }
            Ok(DehydrateStep::SkippedLocked) => {
                outcome.skipped_locked = outcome.skipped_locked.saturating_add(1);
            }
            Ok(DehydrateStep::SkippedMissing) => {
                outcome.skipped_missing = outcome.skipped_missing.saturating_add(1);
            }
            Err(err) => {
                outcome.errors.push(format!("{}: {err}", cand.rel_path));
            }
        }
    }
    (outcome, dehydrated)
}

/// Executes a precomputed LRU plan using a caller-supplied dehydration callback (testable without `CfApi`).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn execute_dehydration_plan<F>(
    plan: &LruDehydrationPlan,
    dehydrate_fn: F,
) -> DehydrateOutcome
where
    F: FnMut(&DehydrationCandidate) -> Result<DehydrateStep>,
{
    execute_dehydration_until_freed(&plan.candidates, plan.bytes_to_free, dehydrate_fn).0
}

#[cfg(windows)]
fn dehydrate_file_os(path: &Path) -> Result<DehydrateStep> {
    use crate::sync_root::{OpenOplockError, open_exclusive_oplock_with_attrs};
    use windows::Win32::Foundation::{
        ERROR_CLOUD_FILE_IN_USE, ERROR_CLOUD_FILE_NOT_IN_SYNC, ERROR_CLOUD_FILE_PINNED,
        ERROR_LOCK_VIOLATION, ERROR_OPLOCK_NOT_GRANTED, ERROR_SHARING_VIOLATION,
    };
    use windows::Win32::Storage::CloudFilters::{
        CF_DEHYDRATE_FLAG_BACKGROUND, CF_PLACEHOLDER_STATE_IN_SYNC, CfDehydratePlaceholder,
        CfGetPlaceholderStateFromAttributeTag,
    };
    use windows::Win32::Storage::FileSystem::FILE_ATTRIBUTE_PINNED;

    let oplock = match open_exclusive_oplock_with_attrs(path, false, false) {
        Ok(h) => h,
        Err(OpenOplockError::Missing) => return Ok(DehydrateStep::SkippedMissing),
        Err(OpenOplockError::Locked) => return Ok(DehydrateStep::SkippedLocked),
        Err(OpenOplockError::Other(msg)) => return Err(TmError::SyncRoot(msg)),
    };

    // Only dehydrate unpinned placeholders that are currently IN_SYNC.
    let pinned = (oplock.attrs() & FILE_ATTRIBUTE_PINNED.0) != 0;
    let state =
        unsafe { CfGetPlaceholderStateFromAttributeTag(oplock.attrs(), oplock.reparse_tag()) };
    if pinned || !state.contains(CF_PLACEHOLDER_STATE_IN_SYNC) {
        return Ok(DehydrateStep::SkippedLocked);
    }

    // Pass length = -1 to dehydrate the entire placeholder down to 0 sparse bytes.
    let res = unsafe {
        CfDehydratePlaceholder(
            oplock.win32_handle(),
            0,
            -1,
            CF_DEHYDRATE_FLAG_BACKGROUND,
            None,
        )
    };
    drop(oplock);

    match res {
        Ok(()) => Ok(DehydrateStep::Dehydrated),
        Err(err) => {
            let code = (err.code().0 as u32) & 0xFFFF;
            if code == ERROR_SHARING_VIOLATION.0
                || code == ERROR_LOCK_VIOLATION.0
                || code == ERROR_OPLOCK_NOT_GRANTED.0
                || code == ERROR_CLOUD_FILE_IN_USE.0
                || code == ERROR_CLOUD_FILE_PINNED.0
                || code == ERROR_CLOUD_FILE_NOT_IN_SYNC.0
            {
                Ok(DehydrateStep::SkippedLocked)
            } else {
                Err(TmError::SyncRoot(format!(
                    "CfDehydratePlaceholder '{}' failed: {err}",
                    path.display()
                )))
            }
        }
    }
}

#[cfg(not(windows))]
fn dehydrate_file_os(_path: &Path) -> Result<DehydrateStep> {
    Err(TmError::Configuration(
        "CfDehydratePlaceholder requires Windows".into(),
    ))
}

fn walk_usage(dir: &Path, summary: &mut CacheUsageSummary) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_dir() {
            walk_usage(&path, summary);
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let on_disk = physical_size_on_disk(&path).unwrap_or(0);
        let (pinned, recall_on_access) = file_cf_flags(&path);
        summary.total_on_disk_bytes = summary.total_on_disk_bytes.saturating_add(on_disk);
        if pinned {
            summary.pinned_files = summary.pinned_files.saturating_add(1);
            summary.pinned_bytes = summary.pinned_bytes.saturating_add(on_disk);
        } else if recall_on_access && on_disk == 0 {
            summary.cloud_only_files = summary.cloud_only_files.saturating_add(1);
        } else {
            summary.cached_files = summary.cached_files.saturating_add(1);
            summary.hydrated_unpinned_bytes =
                summary.hydrated_unpinned_bytes.saturating_add(on_disk);
        }
    }
}

#[cfg(windows)]
fn file_cf_flags(path: &Path) -> (bool, bool) {
    use std::os::windows::ffi::OsStrExt;
    use windows::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_PINNED, FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS,
        GetFileAttributesW, INVALID_FILE_ATTRIBUTES,
    };
    use windows::core::PCWSTR;

    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let attrs = unsafe { GetFileAttributesW(PCWSTR::from_raw(wide.as_ptr())) };
    if attrs == INVALID_FILE_ATTRIBUTES {
        return (false, false);
    }
    let pinned = (attrs & FILE_ATTRIBUTE_PINNED.0) != 0;
    let recall = (attrs & FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS.0) != 0
        || (attrs & FILE_ATTRIBUTE_OFFLINE.0) != 0;
    (pinned, recall)
}

#[cfg(not(windows))]
fn file_cf_flags(_path: &Path) -> (bool, bool) {
    (false, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tm_core::NodeId;

    fn cand(name: &str, bytes: u64, access_ns: i64) -> DehydrationCandidate {
        DehydrationCandidate {
            node_id: NodeId::new(),
            rel_path: name.into(),
            hydrated_bytes: bytes,
            last_access_ns: access_ns,
        }
    }

    #[test]
    fn planner_selects_oldest_candidates_until_limit_met() {
        let items = vec![
            cand("newest.bin", 300, 30),
            cand("oldest.bin", 250, 10),
            cand("middle.bin", 200, 20),
            cand("empty.bin", 0, 1),
        ];
        let plan = plan_lru_dehydration(&items, 750, 400);
        assert_eq!(plan.bytes_to_free, 350);
        let names: Vec<&str> = plan.candidates.iter().map(|c| c.rel_path.as_str()).collect();
        assert_eq!(names, vec!["oldest.bin", "middle.bin"]);

        // Already within limit -> empty plan.
        let noop = plan_lru_dehydration(&items, 300, 400);
        assert_eq!(noop.bytes_to_free, 0);
        assert!(noop.candidates.is_empty());
    }

    #[test]
    fn executor_skips_locked_and_free_all_targets_zero() {
        let items = vec![
            cand("locked.bin", 200, 5),
            cand("free1.bin", 300, 10),
            cand("free2.bin", 400, 20),
        ];
        let plan = plan_lru_dehydration(&items, 900, 0);
        assert_eq!(plan.candidates.len(), 3);

        let outcome = execute_dehydration_plan(&plan, |c| {
            if c.rel_path == "locked.bin" {
                Ok(DehydrateStep::SkippedLocked)
            } else {
                Ok(DehydrateStep::Dehydrated)
            }
        });
        assert_eq!(outcome.dehydrated_files, 2);
        assert_eq!(outcome.skipped_locked, 1);
        assert_eq!(outcome.reclaimed_bytes, 700);
        assert!(outcome.errors.is_empty());
    }

    #[test]
    fn executor_continues_past_locked_candidates_beyond_minimal_plan() {
        let items = vec![
            cand("oldest-locked.bin", 400, 1),
            cand("second-free.bin", 400, 2),
        ];
        let ordered = ordered_dehydration_candidates(&items);
        let (outcome, dehydrated) = execute_dehydration_until_freed(&ordered, 400, |c| {
            if c.rel_path == "oldest-locked.bin" {
                Ok(DehydrateStep::SkippedLocked)
            } else {
                Ok(DehydrateStep::Dehydrated)
            }
        });
        assert_eq!(outcome.skipped_locked, 1);
        assert_eq!(outcome.dehydrated_files, 1);
        assert_eq!(outcome.reclaimed_bytes, 400);
        assert_eq!(dehydrated.len(), 1);
        assert_eq!(dehydrated[0].1, "second-free.bin");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn dehydrate_to_limit_does_not_call_record_access_for_skipped_entries() {
        use crate::port::{BoxFuture, RemoteNodeEntry};
        use std::sync::Mutex;
        use windows::Win32::Foundation::{ERROR_ACCESS_DENIED, SetLastError};

        struct SpyBackend {
            candidates: Vec<DehydrationCandidate>,
            record_access_calls: Mutex<Vec<(NodeId, u64)>>,
            hydrated_updates: Mutex<Vec<(NodeId, u64)>>,
        }
        impl CfBackendPort for SpyBackend {
            fn fetch_range(&self, _id: NodeId, _o: u64, _l: u64) -> BoxFuture<Result<Vec<u8>>> {
                Box::pin(async { Ok(Vec::new()) })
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
            fn record_access(&self, id: NodeId, b: u64) -> BoxFuture<Result<()>> {
                self.record_access_calls.lock().unwrap().push((id, b));
                Box::pin(async { Ok(()) })
            }
            fn update_hydrated_bytes(&self, id: NodeId, b: u64) -> BoxFuture<Result<()>> {
                self.hydrated_updates.lock().unwrap().push((id, b));
                Box::pin(async { Ok(()) })
            }
            fn lru_dehydration_candidates(&self) -> BoxFuture<Result<Vec<DehydrationCandidate>>> {
                let c = self.candidates.clone();
                Box::pin(async move { Ok(c) })
            }
        }

        let dir = std::env::temp_dir().join(format!("tm-cfapi-lru-{}", NodeId::new()));
        std::fs::create_dir_all(&dir).unwrap();
        let plain = dir.join("plain.bin");
        std::fs::write(&plain, vec![0xABu8; 8192]).unwrap();

        // Preset stale last-error to confirm physical_size_on_disk clears it.
        unsafe { SetLastError(ERROR_ACCESS_DENIED) };
        let sz = physical_size_on_disk(&plain).unwrap();
        assert!(sz >= 8192);

        let spy = Arc::new(SpyBackend {
            candidates: vec![DehydrationCandidate {
                node_id: NodeId::new(),
                rel_path: "plain.bin".into(),
                hydrated_bytes: sz,
                last_access_ns: 1,
            }],
            record_access_calls: Mutex::new(Vec::new()),
            hydrated_updates: Mutex::new(Vec::new()),
        });
        let mgr = SpaceManager::new(dir.clone(), 0, spy.clone(), Arc::new(EchoSuppressor::new()));
        let outcome = mgr.enforce_limit().await.unwrap();
        // Plain non-placeholder file is not IN_SYNC -> safely skipped as locked.
        assert_eq!(outcome.skipped_locked, 1);
        assert_eq!(outcome.dehydrated_files, 0);
        assert!(spy.record_access_calls.lock().unwrap().is_empty());
        assert!(spy.hydrated_updates.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
