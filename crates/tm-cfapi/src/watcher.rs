//! Debounced Sync Root filesystem watcher (`notify` + `notify-debouncer-mini`, 500 ms default).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use notify::RecursiveMode;
use notify_debouncer_mini::{
    Config as DebounceConfig, DebouncedEvent, DebouncedEventBatch, DebouncedEventKind, Debouncer,
    new_debouncer_opt,
};
use tm_core::{DEFAULT_CFAPI_DEBOUNCE_MS, IgnoreMatcher, NodeId, Result, TmError};
use tokio::runtime::Handle;

use crate::echo::EchoSuppressor;
use crate::identity::unix_ms_from_system_time;
use crate::port::CfBackendPort;
use crate::readahead::ReadAheadCache;

/// Strips Windows extended-length prefixes (`//?/UNC/`, `//?/`) from a slash-normalized path.
fn strip_verbatim_slash_prefix(raw_slash: &str) -> String {
    if raw_slash
        .as_bytes()
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"//?/unc/"))
    {
        format!("//{}", &raw_slash[8..])
    } else if let Some(rest) = raw_slash.strip_prefix("//?/") {
        rest.to_string()
    } else {
        raw_slash.to_string()
    }
}

/// Extracts a slash-normalized relative path inside `sync_root`, returning `None` if outside or equal to root.
///
/// Uses full Unicode segment-wise `.to_lowercase()` so non-ASCII Sync Root paths (e.g. Vietnamese)
/// match case-insensitively without invalid byte-offset slicing.
pub fn normalize_sync_root_rel_path(sync_root: &Path, abs_path: &Path) -> Option<String> {
    let root_raw = strip_verbatim_slash_prefix(&sync_root.to_string_lossy().replace('\\', "/"));
    let abs_raw = strip_verbatim_slash_prefix(&abs_path.to_string_lossy().replace('\\', "/"));

    let root_segs: Vec<&str> = root_raw.split('/').filter(|s| !s.is_empty()).collect();
    let abs_segs: Vec<&str> = abs_raw.split('/').filter(|s| !s.is_empty()).collect();
    if root_segs.is_empty() || abs_segs.len() <= root_segs.len() {
        return None;
    }
    for (rs, asg) in root_segs.iter().zip(abs_segs.iter()) {
        if asg.to_lowercase() != rs.to_lowercase() {
            return None;
        }
    }
    let rel = abs_segs[root_segs.len()..].join("/");
    if rel.is_empty() { None } else { Some(rel) }
}

/// Filters debounced filesystem events to exclude mid-write `AnyContinuous` notifications so
/// large in-progress file copies are not repeatedly uploaded before writes finish.
pub(crate) fn filter_completed_debounced_paths(events: Vec<DebouncedEvent>) -> Vec<PathBuf> {
    events
        .into_iter()
        .filter(|e| e.kind != DebouncedEventKind::AnyContinuous)
        .map(|e| e.path)
        .collect()
}

/// Checks whether `path` is already an `InSync` Cloud Filter placeholder (so hydration touches
/// never bounce back as dirty uploads).
#[cfg(windows)]
pub fn is_in_sync_placeholder(path: &Path) -> bool {
    use windows::Win32::Foundation::CloseHandle;
    use windows::Win32::Storage::CloudFilters::{
        CF_PLACEHOLDER_STATE_IN_SYNC, CfGetPlaceholderStateFromAttributeTag,
    };
    use windows::Win32::Storage::FileSystem::{
        CreateFileW, FILE_ATTRIBUTE_TAG_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_NO_RECALL, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE, FileAttributeTagInfo, GetFileInformationByHandleEx,
        OPEN_EXISTING,
    };
    use windows::core::PCWSTR;

    let wide = crate::sync_root::to_wide_win32_path(path);
    let Ok(handle) = (unsafe {
        CreateFileW(
            PCWSTR::from_raw(wide.as_ptr()),
            0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_OPEN_NO_RECALL,
            None,
        )
    }) else {
        return false;
    };

    let mut info = FILE_ATTRIBUTE_TAG_INFO::default();
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileAttributeTagInfo,
            (&mut info as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    }
    .is_ok();
    unsafe {
        let _ = CloseHandle(handle);
    }
    if !ok {
        return false;
    }
    let state = unsafe { CfGetPlaceholderStateFromAttributeTag(info.FileAttributes, info.ReparseTag) };
    state.contains(CF_PLACEHOLDER_STATE_IN_SYNC)
}

#[cfg(not(windows))]
pub fn is_in_sync_placeholder(_path: &Path) -> bool {
    false
}

/// Processes a batch of debounced paths, filtering ignore globs, echo-suppressed paths, and
/// already-synced placeholders before forwarding changes to `backend`.
///
/// Also inspects `FILE_ATTRIBUTE_PINNED` / `FILE_ATTRIBUTE_UNPINNED` even on `InSync` placeholders
/// (for both files and directories), and recursively scans newly added/unconverted directories
/// (dirs shallowest-first, then files) so same-volume folder drags upload all nested content.
pub async fn process_debounced_paths(
    sync_root: &Path,
    paths: &[PathBuf],
    ignore: &IgnoreMatcher,
    echo: &EchoSuppressor,
    backend: &dyn CfBackendPort,
) {
    let ephemeral_pins = Arc::new(Mutex::new(HashMap::new()));
    process_debounced_paths_with_context(
        sync_root,
        paths,
        ignore,
        echo,
        backend,
        None,
        &ephemeral_pins,
        None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn process_debounced_paths_with_context(
    sync_root: &Path,
    paths: &[PathBuf],
    ignore: &IgnoreMatcher,
    echo: &EchoSuppressor,
    backend: &dyn CfBackendPort,
    backend_arc: Option<Arc<dyn CfBackendPort>>,
    pin_states: &Arc<Mutex<HashMap<NodeId, bool>>>,
    read_cache: Option<&Arc<ReadAheadCache>>,
) {
    let mut seen = HashSet::new();
    // Process shallowest paths first so parent directories are created before direct children.
    let mut normalized: Vec<(String, PathBuf)> = paths
        .iter()
        .filter_map(|abs| {
            normalize_sync_root_rel_path(sync_root, abs).map(|rel| (rel, abs.clone()))
        })
        .collect();
    normalized.sort_by_key(|(rel, _)| (rel.matches('/').count(), rel.to_lowercase()));

    for (rel, abs) in normalized {
        let key = rel.to_lowercase();
        if !seen.insert(key) {
            continue;
        }
        if ignore.is_ignored_str(&rel) || echo.is_suppressed(&rel) {
            continue;
        }
        let abs_fs = crate::sync_root::to_extended_win32_path(&abs);
        let Ok(meta) = std::fs::symlink_metadata(&abs_fs) else {
            // Deletions of Cloud Filter placeholders are delivered authoritatively via NOTIFY_DELETE.
            continue;
        };

        // Always inspect PINNED/UNPINNED attribute transitions (even for InSync files and folders).
        #[cfg(windows)]
        {
            crate::sync_root::handle_pin_attributes_for_path(
                sync_root,
                &rel,
                &abs,
                echo,
                read_cache,
                pin_states,
                backend,
                backend_arc.clone(),
            )
            .await;
        }
        #[cfg(not(windows))]
        let _ = (pin_states, read_cache, &backend_arc);

        if is_in_sync_placeholder(&abs) {
            continue;
        }
        if meta.is_dir() {
            if let Err(err) = backend.on_local_mkdir(&rel).await {
                tracing::warn!(rel_path = %rel, error = %err, "on_local_mkdir failed");
            }
            // Same-volume folder drag/move emits only the top directory path via ReadDirectoryChangesW.
            // Recursively scan the newly added directory's subtree (dirs shallowest-first, then files).
            let nested = collect_subtree_entries(abs.clone(), MAX_RESCAN_ENTRIES).await;
            let mut nested_dirs = Vec::new();
            let mut nested_files = Vec::new();
            for (child_abs, child_is_dir) in nested {
                let Some(child_rel) = normalize_sync_root_rel_path(sync_root, &child_abs) else {
                    continue;
                };
                if child_is_dir {
                    nested_dirs.push((child_rel, child_abs));
                } else {
                    nested_files.push((child_rel, child_abs));
                }
            }
            nested_dirs.sort_by_key(|(r, _)| (r.matches('/').count(), r.to_lowercase()));
            nested_files.sort_by_key(|(r, _)| r.to_lowercase());

            for (child_rel, child_abs) in nested_dirs {
                let child_key = child_rel.to_lowercase();
                if !seen.insert(child_key) {
                    continue;
                }
                if ignore.is_ignored_str(&child_rel)
                    || echo.is_suppressed(&child_rel)
                    || is_in_sync_placeholder(&child_abs)
                {
                    continue;
                }
                if let Err(err) = backend.on_local_mkdir(&child_rel).await {
                    tracing::warn!(rel_path = %child_rel, error = %err, "nested on_local_mkdir failed");
                }
            }
            for (child_rel, child_abs) in nested_files {
                let child_key = child_rel.to_lowercase();
                if !seen.insert(child_key) {
                    continue;
                }
                if ignore.is_ignored_str(&child_rel)
                    || echo.is_suppressed(&child_rel)
                    || is_in_sync_placeholder(&child_abs)
                {
                    continue;
                }
                let child_fs = crate::sync_root::to_extended_win32_path(&child_abs);
                if let Ok(cmeta) = std::fs::symlink_metadata(&child_fs)
                    && cmeta.is_file()
                {
                    let mtime_ms = cmeta
                        .modified()
                        .map(unix_ms_from_system_time)
                        .unwrap_or(0);
                    if let Err(err) = backend
                        .on_local_dirty(&child_rel, cmeta.len(), mtime_ms)
                        .await
                    {
                        tracing::warn!(rel_path = %child_rel, error = %err, "nested on_local_dirty failed");
                    }
                }
            }
        } else if meta.is_file() {
            let mtime_ms = meta
                .modified()
                .map(unix_ms_from_system_time)
                .unwrap_or(0);
            if let Err(err) = backend.on_local_dirty(&rel, meta.len(), mtime_ms).await {
                tracing::warn!(rel_path = %rel, error = %err, "on_local_dirty failed");
            }
        }
    }
}

/// Bounded recursive directory walk returning `(path, is_dir)` pairs under `root_dir`.
pub(crate) async fn collect_subtree_entries(
    root_dir: PathBuf,
    max_entries: usize,
) -> Vec<(PathBuf, bool)> {
    tokio::task::spawn_blocking(move || collect_subtree_entries_sync(&root_dir, max_entries))
        .await
        .unwrap_or_default()
}

pub(crate) fn collect_subtree_entries_sync(
    root_dir: &Path,
    max_entries: usize,
) -> Vec<(PathBuf, bool)> {
    let mut out = Vec::new();
    let mut stack = vec![root_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if out.len() >= max_entries {
            break;
        }
        let dir_fs = crate::sync_root::to_extended_win32_path(&dir);
        let Ok(rd) = std::fs::read_dir(&dir_fs) else {
            continue;
        };
        for entry in rd.flatten() {
            if out.len() >= max_entries {
                break;
            }
            let name = entry.file_name();
            let path = dir.join(name);
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() {
                continue;
            }
            let is_dir = ft.is_dir();
            if is_dir {
                stack.push(path.clone());
            }
            if is_dir || ft.is_file() {
                out.push((path, is_dir));
            }
        }
    }
    out
}

/// Maximum number of filesystem entries examined during a single bounded rescan after watcher overflow.
pub const MAX_RESCAN_ENTRIES: usize = 10_000;

/// Walks `sync_root` up to `max_entries` paths and processes non-ignored, non-echo-suppressed entries.
///
/// Used when `ReadDirectoryChangesW` overflows and emits `DebouncedEventBatch::Rescan`.
pub async fn rescan_sync_root_bounded(
    sync_root: &Path,
    ignore: &IgnoreMatcher,
    echo: &EchoSuppressor,
    backend: &dyn CfBackendPort,
    max_entries: usize,
) -> usize {
    let root = sync_root.to_path_buf();
    let collected = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            if out.len() >= max_entries {
                break;
            }
            let Ok(rd) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in rd.flatten() {
                if out.len() >= max_entries {
                    break;
                }
                let path = entry.path();
                if let Ok(ft) = entry.file_type()
                    && ft.is_dir()
                {
                    stack.push(path.clone());
                }
                out.push(path);
            }
        }
        out
    })
    .await
    .unwrap_or_default();

    let count = collected.len();
    if count >= max_entries {
        tracing::warn!(
            sync_root = %sync_root.display(),
            max_entries,
            "SyncRootWatcher bounded rescan hit entry cap"
        );
    }
    if !collected.is_empty() {
        process_debounced_paths(sync_root, &collected, ignore, echo, backend).await;
    }
    count
}

/// Watches the Sync Root recursively for local file creations and edits (500 ms debounce).
pub struct SyncRootWatcher {
    debouncer: Option<Debouncer<notify::RecommendedWatcher>>,
    sync_root: PathBuf,
}

impl SyncRootWatcher {
    /// Starts watching `sync_root` with `debounce_ms` (default 500 ms) and bounded overflow rescan.
    pub fn start(
        sync_root: PathBuf,
        debounce_ms: Option<u64>,
        ignore: Arc<IgnoreMatcher>,
        echo: Arc<EchoSuppressor>,
        backend: Arc<dyn CfBackendPort>,
        rt: Handle,
    ) -> Result<Self> {
        Self::start_with_rescan(sync_root, debounce_ms, ignore, echo, backend, rt, None)
    }

    /// Starts watching `sync_root` with an optional extra callback invoked on `DebouncedEventBatch::Rescan`.
    pub fn start_with_rescan(
        sync_root: PathBuf,
        debounce_ms: Option<u64>,
        ignore: Arc<IgnoreMatcher>,
        echo: Arc<EchoSuppressor>,
        backend: Arc<dyn CfBackendPort>,
        rt: Handle,
        on_rescan: Option<Arc<dyn Fn() + Send + Sync + 'static>>,
    ) -> Result<Self> {
        Self::start_with_pin_context(
            sync_root,
            debounce_ms,
            ignore,
            echo,
            backend,
            rt,
            on_rescan,
            Arc::new(Mutex::new(HashMap::new())),
            None,
        )
    }

    /// Starts watching `sync_root` with shared `pin_states` and optional `ReadAheadCache`
    /// so Explorer pin/unpin attribute updates share state with CfApi callbacks.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_with_pin_context(
        sync_root: PathBuf,
        debounce_ms: Option<u64>,
        ignore: Arc<IgnoreMatcher>,
        echo: Arc<EchoSuppressor>,
        backend: Arc<dyn CfBackendPort>,
        rt: Handle,
        on_rescan: Option<Arc<dyn Fn() + Send + Sync + 'static>>,
        pin_states: Arc<Mutex<HashMap<NodeId, bool>>>,
        read_cache: Option<Arc<ReadAheadCache>>,
    ) -> Result<Self> {
        let timeout = Duration::from_millis(debounce_ms.unwrap_or(DEFAULT_CFAPI_DEBOUNCE_MS));
        let root_for_cb = sync_root.clone();
        let rescan_in_flight = Arc::new(AtomicBool::new(false));

        let cfg = DebounceConfig::default()
            .with_timeout(timeout)
            .with_batch_mode(true);
        let mut debouncer = new_debouncer_opt(cfg, move |res: notify_debouncer_mini::DebounceEventResult| {
            match res {
                Ok(DebouncedEventBatch::Events(events)) => {
                    let paths = filter_completed_debounced_paths(events);
                    if paths.is_empty() {
                        return;
                    }
                    let root = root_for_cb.clone();
                    let ig = Arc::clone(&ignore);
                    let ec = Arc::clone(&echo);
                    let bk = Arc::clone(&backend);
                    let ps = Arc::clone(&pin_states);
                    let rc = read_cache.clone();
                    rt.spawn(async move {
                        process_debounced_paths_with_context(
                            &root,
                            &paths,
                            &ig,
                            &ec,
                            bk.as_ref(),
                            Some(Arc::clone(&bk)),
                            &ps,
                            rc.as_ref(),
                        )
                        .await;
                    });
                }
                Ok(DebouncedEventBatch::Rescan) => {
                    if let Some(cb) = &on_rescan {
                        cb();
                    }
                    if rescan_in_flight
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        tracing::info!(
                            sync_root = %root_for_cb.display(),
                            "SyncRootWatcher received rescan notification; running bounded rescan"
                        );
                        let root = root_for_cb.clone();
                        let ig = Arc::clone(&ignore);
                        let ec = Arc::clone(&echo);
                        let bk = Arc::clone(&backend);
                        let ps = Arc::clone(&pin_states);
                        let rc = read_cache.clone();
                        let flag = Arc::clone(&rescan_in_flight);
                        rt.spawn(async move {
                            let collected = collect_subtree_entries(
                                root.clone(),
                                MAX_RESCAN_ENTRIES,
                            )
                            .await;
                            let count = collected.len();
                            if count >= MAX_RESCAN_ENTRIES {
                                tracing::warn!(
                                    sync_root = %root.display(),
                                    max_entries = MAX_RESCAN_ENTRIES,
                                    "SyncRootWatcher bounded rescan hit entry cap"
                                );
                            }
                            let paths: Vec<PathBuf> =
                                collected.into_iter().map(|(p, _)| p).collect();
                            if !paths.is_empty() {
                                process_debounced_paths_with_context(
                                    &root,
                                    &paths,
                                    &ig,
                                    &ec,
                                    bk.as_ref(),
                                    Some(Arc::clone(&bk)),
                                    &ps,
                                    rc.as_ref(),
                                )
                                .await;
                            }
                            tracing::debug!(scanned = count, "SyncRootWatcher bounded rescan finished");
                            flag.store(false, Ordering::Release);
                        });
                    }
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "SyncRootWatcher error");
                }
            }
        })
        .map_err(|e| TmError::SyncRoot(format!("failed to create Sync Root watcher: {e}")))?;

        debouncer
            .watcher()
            .watch(&sync_root, RecursiveMode::Recursive)
            .map_err(|e| {
                TmError::SyncRoot(format!(
                    "failed to watch Sync Root '{}': {e}",
                    sync_root.display()
                ))
            })?;

        Ok(Self {
            debouncer: Some(debouncer),
            sync_root,
        })
    }

    /// Stops watching immediately.
    pub fn stop(&mut self) {
        if let Some(mut deb) = self.debouncer.take() {
            let _ = deb.watcher().unwatch(&self.sync_root);
        }
    }
}

impl Drop for SyncRootWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::port::{BoxFuture, DehydrationCandidate, RemoteNodeEntry};
    use std::sync::Mutex;
    use tm_core::NodeId;

    #[derive(Default)]
    struct RecordingBackend {
        dirty: Mutex<Vec<String>>,
        dirs: Mutex<Vec<String>>,
    }

    impl CfBackendPort for RecordingBackend {
        fn fetch_range(&self, _id: NodeId, _o: u64, _l: u64) -> BoxFuture<Result<Vec<u8>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn list_children(&self, _p: Option<NodeId>) -> BoxFuture<Result<Vec<RemoteNodeEntry>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn stat_by_path(&self, _r: &str) -> BoxFuture<Result<Option<RemoteNodeEntry>>> {
            Box::pin(async { Ok(None) })
        }
        fn on_local_dirty(&self, r: &str, _s: u64, _m: i64) -> BoxFuture<Result<()>> {
            self.dirty.lock().unwrap().push(r.to_string());
            Box::pin(async { Ok(()) })
        }
        fn on_local_mkdir(&self, r: &str) -> BoxFuture<Result<()>> {
            self.dirs.lock().unwrap().push(r.to_string());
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

    #[test]
    fn normalize_rel_path_handles_windows_prefixes_and_case() {
        assert_eq!(
            normalize_sync_root_rel_path(
                Path::new(r"D:\TeleMount"),
                Path::new(r"\\?\d:\telemount\docs\a.pdf")
            ),
            Some("docs/a.pdf".to_string())
        );
        assert_eq!(
            normalize_sync_root_rel_path(Path::new(r"D:\TeleMount"), Path::new(r"D:\TeleMount")),
            None
        );
        assert_eq!(
            normalize_sync_root_rel_path(
                Path::new(r"D:\TeleMount"),
                Path::new(r"D:\TeleMountData\telemount.db")
            ),
            None
        );
        // Unicode / Vietnamese case-insensitive sync root matching.
        assert_eq!(
            normalize_sync_root_rel_path(
                Path::new(r"D:\ĐámMây"),
                Path::new(r"\\?\d:\đámmây\Tài Liệu\báo cáo.docx")
            ),
            Some("Tài Liệu/báo cáo.docx".to_string())
        );
    }

    #[test]
    fn filter_completed_debounced_paths_drops_any_continuous() {
        let events = vec![
            DebouncedEvent::new(PathBuf::from("big.iso"), DebouncedEventKind::AnyContinuous),
            DebouncedEvent::new(PathBuf::from("done.txt"), DebouncedEventKind::Any),
        ];
        let kept = filter_completed_debounced_paths(events);
        assert_eq!(kept, vec![PathBuf::from("done.txt")]);
    }

    #[tokio::test]
    async fn watcher_recursively_scans_newly_added_directory_dirs_before_files() {
        let base = std::env::temp_dir().join(format!("tm-cfapi-dragdir-{}", NodeId::new()));
        std::fs::create_dir_all(base.join("Photos/2027/Trip")).unwrap();
        std::fs::write(base.join("Photos/cover.jpg"), b"img1").unwrap();
        std::fs::write(base.join("Photos/2027/Trip/beach.jpg"), b"img2").unwrap();
        std::fs::write(base.join("Photos/2027/Trip/ignore.tmp"), b"tmp").unwrap();

        let ignore = IgnoreMatcher::default_trash();
        let echo = EchoSuppressor::new();
        let backend = RecordingBackend::default();

        // Simulate same-volume folder drag: OS emits ONLY the top-level "Photos" directory path.
        process_debounced_paths(&base, &[base.join("Photos")], &ignore, &echo, &backend).await;

        assert_eq!(
            backend.dirs.lock().unwrap().as_slice(),
            &["Photos", "Photos/2027", "Photos/2027/Trip"]
        );
        let mut dirty = backend.dirty.lock().unwrap().clone();
        dirty.sort();
        assert_eq!(dirty, vec!["Photos/2027/Trip/beach.jpg", "Photos/cover.jpg"]);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn watcher_filters_ignored_and_echo_suppressed_paths() {
        let base = std::env::temp_dir().join(format!("tm-cfapi-watch-{}", NodeId::new()));
        std::fs::create_dir_all(base.join("sub")).unwrap();
        let good = base.join("good.txt");
        let tmp = base.join("draft.tmp");
        let echoed = base.join("remote.txt");
        std::fs::write(&good, b"hello").unwrap();
        std::fs::write(&tmp, b"temp").unwrap();
        std::fs::write(&echoed, b"cloud").unwrap();

        let ignore = IgnoreMatcher::default_trash();
        let echo = EchoSuppressor::new();
        let _guard = echo.suppress("remote.txt", Duration::from_secs(5));
        let backend = RecordingBackend::default();

        process_debounced_paths(
            &base,
            &[good, tmp, echoed, base.join("sub")],
            &ignore,
            &echo,
            &backend,
        )
        .await;

        assert_eq!(backend.dirty.lock().unwrap().as_slice(), &["good.txt"]);
        assert_eq!(backend.dirs.lock().unwrap().as_slice(), &["sub"]);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn bounded_rescan_discovers_nested_files_and_respects_cap() {
        let base = std::env::temp_dir().join(format!("tm-cfapi-rescan-{}", NodeId::new()));
        std::fs::create_dir_all(base.join("a/b")).unwrap();
        std::fs::write(base.join("root.txt"), b"1").unwrap();
        std::fs::write(base.join("a/b/nested.txt"), b"2").unwrap();
        std::fs::write(base.join("ignored.tmp"), b"3").unwrap();

        let ignore = IgnoreMatcher::default_trash();
        let echo = EchoSuppressor::new();
        let backend = RecordingBackend::default();

        let count = rescan_sync_root_bounded(&base, &ignore, &echo, &backend, 100).await;
        assert!(count >= 4);
        let mut dirty = backend.dirty.lock().unwrap().clone();
        dirty.sort();
        assert_eq!(dirty, vec!["a/b/nested.txt", "root.txt"]);

        let capped_backend = RecordingBackend::default();
        let capped = rescan_sync_root_bounded(&base, &ignore, &echo, &capped_backend, 2).await;
        assert_eq!(capped, 2);

        let _ = std::fs::remove_dir_all(&base);
    }
}
