//! Windows Cloud Filter API (`CfApi`) integration layer for TeleMount v2.
//!
//! Responsibilities:
//! - Drive & NTFS volume detection (`drives`) plus off-`C:` default path suggestion
//! - Unprivileged per-user `HKCU` Explorer Navigation Pane sidebar pinning (`sidebar`)
//! - Clean `CfBackendPort` trait decoupling `tm-cfapi` from `tm-engine` (`port`)
//! - Compact placeholder identity encoding & FILETIME helpers (`identity`)
//! - Bounded 32 MiB 256 KiB-aligned read-ahead cache with singleflight & 2 MiB prefetch (`readahead`)
//! - Echo suppression guard for remote-sync placeholder updates (`echo`)
//! - LRU auto-dehydration space manager via `GetCompressedFileSizeW` (`lru`)
//! - 500 ms debounced Sync Root dirty watcher (`watcher`)
//! - Safe Win32 Cloud Filter Sync Root & callback wrapper (`sync_root`)

pub mod drives;
pub mod echo;
pub mod identity;
pub mod lru;
pub mod port;
pub mod readahead;
pub mod sidebar;
pub mod sync_root;
pub mod watcher;

pub use drives::{
    DefaultPaths, is_ntfs_fs_name, list_drives, pick_best_drive, query_path_filesystem,
    suggest_default_paths, suggest_default_paths_from, validate_ntfs_path,
};
pub use echo::{DEFAULT_ECHO_GRACE, EchoGuard, EchoSuppressor, normalize_echo_key};
pub use identity::{
    PLACEHOLDER_IDENTITY_LEN, PLACEHOLDER_IDENTITY_MAGIC, PLACEHOLDER_IDENTITY_VERSION,
    PlaceholderIdentity, filetime_from_unix_ms, unix_ms_from_filetime, unix_ms_from_system_time,
};
pub use lru::{
    DehydrateOutcome, LruDehydrationPlan, SpaceManager, physical_size_on_disk,
    plan_lru_dehydration,
};
pub use port::{BoxFuture, CfBackendPort, DehydrationCandidate, RemoteNodeEntry};
pub use readahead::{
    BLOCK_SIZE, CancelToken, DEFAULT_MAX_CACHE_BYTES, DEFAULT_PREFETCH_BYTES, ReadAheadCache,
    ReadAheadStats, align_range_to_blocks, block_index_for_offset, split_block_ranges,
};
pub use sidebar::{
    TELEMOUNT_CLSID, TELEMOUNT_DISPLAY_NAME, TELEMOUNT_SYNC_ROOT_ID, format_provider_guid,
    format_winrt_icon_spec, format_winrt_sync_root_id, is_explorer_sidebar_registered,
    is_sync_root_manager_registered, register_explorer_sidebar, register_sync_root_manager,
    strip_extended_win32_prefix, sync_root_manager_provider_id, sync_root_manager_subkey,
    unregister_explorer_sidebar, unregister_sync_root_manager, winrt_sync_root_id,
};
pub use sync_root::{
    DirtyLocalEntry, SyncRootConfig, SyncRootHandle, TELEMOUNT_PROVIDER_ID, register_sync_root,
    scan_dirty_local_entries_at, unregister_sync_root, unregister_sync_root_for_provider,
};
pub use watcher::{SyncRootWatcher, is_in_sync_placeholder, normalize_sync_root_rel_path};

pub use tm_core::{Result, TmError};
