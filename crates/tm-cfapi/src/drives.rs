//! Drive & NTFS volume probing and off-`C:` default path selection.

use std::path::{Path, PathBuf};

use tm_core::{DriveInfo, Result, TmError};

/// Suggested default directories placed together on the best NTFS volume (preferring non-`C:`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultPaths {
    pub drive: String,
    pub sync_root: PathBuf,
    pub data_dir: PathBuf,
}

/// Returns `true` when `fs_name` denotes an NTFS volume (case-insensitive).
#[inline]
pub fn is_ntfs_fs_name(fs_name: &str) -> bool {
    fs_name.trim().eq_ignore_ascii_case("NTFS")
}

/// Selects the preferred NTFS drive from `drives`:
/// 1. Fixed non-system NTFS drive with the largest free space (e.g. `D:\`, `E:\`).
/// 2. Removable non-system NTFS drive with the largest free space.
/// 3. System NTFS drive (`C:\`) as final fallback.
pub fn pick_best_drive(drives: &[DriveInfo]) -> Option<&DriveInfo> {
    drives
        .iter()
        .filter(|d| d.is_ntfs)
        .max_by_key(|d| {
            let tier = match (d.is_system_drive, d.is_removable) {
                (false, false) => 3u8,
                (false, true) => 2u8,
                (true, _) => 1u8,
            };
            (tier, d.free_bytes)
        })
}

/// Computes recommended `sync_root` and `data_dir` from a list of probed drives.
pub fn suggest_default_paths_from(drives: &[DriveInfo]) -> Result<DefaultPaths> {
    let best = pick_best_drive(drives).ok_or_else(|| {
        TmError::NotNtfs("no NTFS volume found on this system for Cloud Filter Sync Root".into())
    })?;
    let base = PathBuf::from(&best.mount_point);
    Ok(DefaultPaths {
        drive: best.mount_point.clone(),
        sync_root: base.join("TeleMount"),
        data_dir: base.join("TeleMountData"),
    })
}

/// Probes all logical drives on this Windows system and suggests default off-`C:` paths.
pub fn suggest_default_paths() -> Result<DefaultPaths> {
    let drives = list_drives()?;
    suggest_default_paths_from(&drives)
}

/// Validates that `path` resides on an NTFS volume required by Windows `CfApi`.
pub fn validate_ntfs_path(path: &Path) -> Result<()> {
    let raw = path.as_os_str().to_string_lossy();
    if raw.trim().is_empty() {
        return Err(TmError::InvalidPath("path cannot be empty".into()));
    }
    if !path.is_absolute() {
        return Err(TmError::InvalidPath(format!(
            "Sync Root path must be absolute: '{}'",
            path.display()
        )));
    }
    let (volume_root, fs_name) = query_path_filesystem(path)?;
    if !is_ntfs_fs_name(&fs_name) {
        return Err(TmError::NotNtfs(format!(
            "'{volume_root}' uses filesystem '{fs_name}'; Windows Cloud Filter API requires NTFS (choose a local NTFS drive such as D:\\ or E:\\)"
        )));
    }
    Ok(())
}

/// Finds the nearest existing ancestor of `path` (or returns `path` itself if it exists).
pub fn nearest_existing_ancestor(path: &Path) -> Result<PathBuf> {
    let mut current = path.to_path_buf();
    loop {
        if current.exists() {
            return Ok(current);
        }
        if !current.pop() {
            return Err(TmError::InvalidPath(format!(
                "no existing volume or parent directory found for '{}'",
                path.display()
            )));
        }
    }
}

#[cfg(windows)]
fn system_drive_prefix() -> String {
    std::env::var("SystemDrive")
        .unwrap_or_else(|_| "C:".to_string())
        .trim_end_matches('\\')
        .to_ascii_uppercase()
}

#[cfg(windows)]
fn to_wide_null(s: &str) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(windows)]
fn wide_buf_to_string(buf: &[u16]) -> String {
    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    String::from_utf16_lossy(&buf[..end])
}

#[cfg(windows)]
const DRIVE_REMOVABLE_TYPE: u32 = 2;
#[cfg(windows)]
const DRIVE_FIXED_TYPE: u32 = 3;
#[cfg(windows)]
const DRIVE_REMOTE_TYPE: u32 = 4;

/// Returns `true` when a Win32 `GetDriveTypeW` result is a local drive supported by `CfApi`
/// (fixed or removable — rejects `DRIVE_REMOTE` mapped SMB/UNC volumes, optical, unknown, etc.).
#[inline]
pub(crate) fn is_supported_local_drive_type(drive_type: u32) -> bool {
    drive_type == 2 || drive_type == 3
}

/// Enumerates all mounted logical drives with label, filesystem type, capacity, and recommendation flag.
#[cfg(windows)]
pub fn list_drives() -> Result<Vec<DriveInfo>> {
    use windows::Win32::Storage::FileSystem::{
        GetDiskFreeSpaceExW, GetDriveTypeW, GetLogicalDrives, GetVolumeInformationW,
    };
    use windows::core::PCWSTR;

    let mask = unsafe { GetLogicalDrives() };
    if mask == 0 {
        return Err(TmError::Io(std::io::Error::last_os_error()));
    }

    let sys_drive = system_drive_prefix();
    let mut drives = Vec::new();

    for idx in 0..26u8 {
        if (mask & (1u32 << idx)) == 0 {
            continue;
        }
        let letter = (b'A' + idx) as char;
        let mount_point = format!("{letter}:\\");
        let wide_root = to_wide_null(&mount_point);
        let root_pcwstr = PCWSTR::from_raw(wide_root.as_ptr());

        let drive_type = unsafe { GetDriveTypeW(root_pcwstr) };
        if drive_type != DRIVE_FIXED_TYPE
            && drive_type != DRIVE_REMOVABLE_TYPE
            && drive_type != DRIVE_REMOTE_TYPE
        {
            continue;
        }

        let mut label_buf = [0u16; 256];
        let mut fs_buf = [0u16; 64];
        let vol_ok = unsafe {
            GetVolumeInformationW(
                root_pcwstr,
                Some(&mut label_buf),
                None,
                None,
                None,
                Some(&mut fs_buf),
            )
        }
        .is_ok();
        if !vol_ok {
            // Skip unready removable media or inaccessible drives.
            continue;
        }

        let label = wide_buf_to_string(&label_buf);
        let file_system = wide_buf_to_string(&fs_buf);
        let mut total_bytes = 0u64;
        let mut free_bytes = 0u64;
        let _ = unsafe {
            GetDiskFreeSpaceExW(
                root_pcwstr,
                Some(&mut free_bytes),
                Some(&mut total_bytes),
                None,
            )
        };

        let is_ntfs = is_ntfs_fs_name(&file_system) && drive_type != DRIVE_REMOTE_TYPE;
        let is_system_drive = format!("{letter}:").eq_ignore_ascii_case(&sys_drive);
        let is_removable = drive_type == DRIVE_REMOVABLE_TYPE;

        drives.push(DriveInfo {
            mount_point,
            label,
            file_system,
            total_bytes,
            free_bytes,
            is_ntfs,
            is_system_drive,
            is_removable,
            recommended: false,
        });
    }

    if let Some(best_mount) = pick_best_drive(&drives).map(|d| d.mount_point.clone()) {
        for drive in &mut drives {
            drive.recommended = drive.mount_point == best_mount;
        }
    }

    Ok(drives)
}

/// Non-Windows stub returning a configuration error.
#[cfg(not(windows))]
pub fn list_drives() -> Result<Vec<DriveInfo>> {
    Err(TmError::Configuration(
        "drive probing requires Windows".into(),
    ))
}

/// Returns `(volume_root, filesystem_name)` for `path` (falling back to nearest existing ancestor).
///
/// Rejects remote/mapped SMB/UNC volumes (`DRIVE_REMOTE`) and other non-local drive types
/// with [`TmError::NotNtfs`].
#[cfg(windows)]
pub fn query_path_filesystem(path: &Path) -> Result<(String, String)> {
    use windows::Win32::Foundation::{ERROR_FILENAME_EXCED_RANGE, ERROR_INSUFFICIENT_BUFFER};
    use windows::Win32::Storage::FileSystem::{
        GetDriveTypeW, GetVolumeInformationW, GetVolumePathNameW,
    };
    use windows::core::PCWSTR;

    let probe_path = nearest_existing_ancestor(path)?;
    let probe_str = crate::sync_root::to_extended_win32_path_str(&probe_path.to_string_lossy());
    let wide_path = to_wide_null(&probe_str);

    // Dynamically size buffer so >260-char paths never fail GetVolumePathNameW.
    let mut buf_len = wide_path.len().max(260) + 1;
    let mut vol_buf = vec![0u16; buf_len];
    loop {
        match unsafe { GetVolumePathNameW(PCWSTR::from_raw(wide_path.as_ptr()), &mut vol_buf) } {
            Ok(()) => break,
            Err(e) => {
                let code = (e.code().0 as u32) & 0xFFFF;
                if (code == ERROR_INSUFFICIENT_BUFFER.0 || code == ERROR_FILENAME_EXCED_RANGE.0)
                    && buf_len < 32_768
                {
                    buf_len = (buf_len * 2).min(32_768);
                    vol_buf.resize(buf_len, 0);
                    continue;
                }
                return Err(TmError::InvalidPath(format!(
                    "GetVolumePathNameW failed: {e}"
                )));
            }
        }
    }

    let raw_vol = wide_buf_to_string(&vol_buf);
    let volume_root = raw_vol
        .strip_prefix(r"\\?\")
        .unwrap_or(&raw_vol)
        .to_string();
    let wide_vol = to_wide_null(&volume_root);
    let drive_type = unsafe { GetDriveTypeW(PCWSTR::from_raw(wide_vol.as_ptr())) };
    if drive_type == DRIVE_REMOTE_TYPE || !is_supported_local_drive_type(drive_type) {
        return Err(TmError::NotNtfs(format!(
            "'{volume_root}' is not a local fixed/removable drive (drive_type={drive_type}); Windows Cloud Filter API requires a local NTFS volume"
        )));
    }
    let mut fs_buf = [0u16; 64];
    unsafe {
        GetVolumeInformationW(
            PCWSTR::from_raw(wide_vol.as_ptr()),
            None,
            None,
            None,
            None,
            Some(&mut fs_buf),
        )
    }
    .map_err(|e| TmError::InvalidPath(format!("GetVolumeInformationW failed for '{volume_root}': {e}")))?;

    Ok((volume_root, wide_buf_to_string(&fs_buf)))
}

/// Non-Windows stub.
#[cfg(not(windows))]
pub fn query_path_filesystem(_path: &Path) -> Result<(String, String)> {
    Err(TmError::Configuration(
        "filesystem probing requires Windows".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_drive(mount: &str, fs: &str, free: u64, is_sys: bool, is_rem: bool) -> DriveInfo {
        DriveInfo {
            mount_point: mount.into(),
            label: String::new(),
            file_system: fs.into(),
            total_bytes: free.saturating_mul(2),
            free_bytes: free,
            is_ntfs: is_ntfs_fs_name(fs),
            is_system_drive: is_sys,
            is_removable: is_rem,
            recommended: false,
        }
    }

    #[test]
    fn suggest_default_paths_prefers_non_system_ntfs() {
        let drives = vec![
            mk_drive("C:\\", "NTFS", 500_000, true, false),
            mk_drive("D:\\", "NTFS", 100_000, false, false),
            mk_drive("E:\\", "exFAT", 999_999, false, true),
        ];
        let paths = suggest_default_paths_from(&drives).unwrap();
        assert_eq!(paths.drive, "D:\\");
        assert_eq!(paths.sync_root, PathBuf::from(r"D:\TeleMount"));
        assert_eq!(paths.data_dir, PathBuf::from(r"D:\TeleMountData"));
    }

    #[test]
    fn suggest_default_paths_falls_back_to_c_and_rejects_no_ntfs() {
        let only_c = vec![
            mk_drive("C:\\", "NTFS", 250_000, true, false),
            mk_drive("E:\\", "FAT32", 999_999, false, true),
        ];
        let paths = suggest_default_paths_from(&only_c).unwrap();
        assert_eq!(paths.drive, "C:\\");
        assert_eq!(paths.sync_root, PathBuf::from(r"C:\TeleMount"));
        assert_eq!(paths.data_dir, PathBuf::from(r"C:\TeleMountData"));

        let no_ntfs = vec![mk_drive("E:\\", "exFAT", 100_000, false, true)];
        let err = suggest_default_paths_from(&no_ntfs).unwrap_err();
        assert_eq!(err.error_code(), "not_ntfs");
    }

    #[test]
    fn ntfs_validation_checks_relative_and_empty_paths() {
        assert!(validate_ntfs_path(Path::new("")).is_err());
        assert!(validate_ntfs_path(Path::new("relative\\dir")).is_err());
    }

    #[test]
    fn drive_type_rejects_remote_and_non_local_volumes() {
        assert!(is_supported_local_drive_type(2)); // DRIVE_REMOVABLE
        assert!(is_supported_local_drive_type(3)); // DRIVE_FIXED
        assert!(!is_supported_local_drive_type(0)); // DRIVE_UNKNOWN
        assert!(!is_supported_local_drive_type(1)); // DRIVE_NO_ROOT_DIR
        assert!(!is_supported_local_drive_type(4)); // DRIVE_REMOTE
        assert!(!is_supported_local_drive_type(5)); // DRIVE_CDROM
        assert!(!is_supported_local_drive_type(6)); // DRIVE_RAMDISK
    }

    #[cfg(windows)]
    #[test]
    fn live_windows_drive_probe_and_temp_dir_ntfs_check() {
        let drives = list_drives().expect("list_drives");
        assert!(!drives.is_empty());
        let rec_count = drives.iter().filter(|d| d.recommended).count();
        assert!(rec_count <= 1);
        if let Some(d) = drives.iter().find(|d| d.is_system_drive) {
            assert_eq!(d.mount_point, format!("{}\\", system_drive_prefix()));
        }
        // System temp directory on Windows is NTFS; validation should succeed even for a non-existent child path.
        let child = std::env::temp_dir().join("tm-cfapi-nonexistent-subdir-check");
        assert!(validate_ntfs_path(&child).is_ok());

        // Long (>260 chars) nested path should also probe cleanly via dynamically sized GetVolumePathNameW.
        let mut long_path = std::env::temp_dir();
        for i in 0..12 {
            long_path.push(format!("tm-long-segment-{i:02}-abcdefghijklmnopqrstuvwxyz"));
        }
        assert!(long_path.to_string_lossy().len() > 260);
        assert!(validate_ntfs_path(&long_path).is_ok());
    }
}
