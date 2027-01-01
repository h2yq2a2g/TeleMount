//! Unprivileged per-user (`HKCU`) Explorer Navigation Pane sidebar registration.

use std::path::Path;

use tm_core::Result;

/// Stable CLSID for TeleMount v2's Explorer Navigation Pane entry.
pub const TELEMOUNT_CLSID: &str = "{8B9E6D40-2F7A-4C1B-9A3E-7D5F2C1B8E01}";
/// Default label shown in the Windows Explorer sidebar.
pub const TELEMOUNT_DISPLAY_NAME: &str = "TeleMount";

/// Formats the `DefaultIcon` registry value and returns `(value, is_expand_sz)`.
pub(crate) fn format_default_icon_spec(
    icon_path: Option<&Path>,
    exe_path: Option<&Path>,
) -> (String, bool) {
    if let Some(p) = icon_path.or(exe_path) {
        let clean = p.to_string_lossy();
        let clean = clean.trim_matches('"');
        (format!("\"{clean}\",0"), false)
    } else {
        (r"%SystemRoot%\system32\imageres.dll,-1043".to_string(), true)
    }
}

/// Registers TeleMount in the current user's Explorer Navigation Pane without requiring Admin rights.
///
/// Also adds `HideDesktopIcons` entries so the shortcut appears ONLY in the Explorer sidebar
/// and never clutters the Desktop.
#[cfg(windows)]
pub fn register_explorer_sidebar(sync_root: &Path, icon_path: Option<&Path>) -> Result<()> {
    use windows::Win32::System::Registry::{HKEY_CURRENT_USER, REG_EXPAND_SZ, REG_SZ};

    let sync_root_str = sync_root.to_string_lossy();
    let current_exe = std::env::current_exe().ok();
    let (icon_spec, icon_expand) = format_default_icon_spec(icon_path, current_exe.as_deref());
    let icon_reg_type = if icon_expand { REG_EXPAND_SZ } else { REG_SZ };

    let clsid_key = format!(r"Software\Classes\CLSID\{TELEMOUNT_CLSID}");
    reg_set_sz(HKEY_CURRENT_USER, &clsid_key, None, TELEMOUNT_DISPLAY_NAME, REG_SZ)?;
    reg_set_dword(
        HKEY_CURRENT_USER,
        &clsid_key,
        "System.IsPinnedToNameSpaceTree",
        1,
    )?;
    reg_set_dword(HKEY_CURRENT_USER, &clsid_key, "SortOrderIndex", 0x42)?;

    reg_set_sz(
        HKEY_CURRENT_USER,
        &format!(r"{clsid_key}\DefaultIcon"),
        None,
        &icon_spec,
        icon_reg_type,
    )?;
    reg_set_sz(
        HKEY_CURRENT_USER,
        &format!(r"{clsid_key}\InProcServer32"),
        None,
        r"%SystemRoot%\system32\shell32.dll",
        REG_EXPAND_SZ,
    )?;
    reg_set_sz(
        HKEY_CURRENT_USER,
        &format!(r"{clsid_key}\InProcServer32"),
        Some("ThreadingModel"),
        "Apartment",
        REG_SZ,
    )?;
    // Standard Windows filesystem folder delegate CLSID.
    reg_set_sz(
        HKEY_CURRENT_USER,
        &format!(r"{clsid_key}\Instance"),
        Some("CLSID"),
        "{0E5AAE11-A475-4c5b-AB00-C66DE400274E}",
        REG_SZ,
    )?;

    let bag_key = format!(r"{clsid_key}\Instance\InitPropertyBag");
    reg_set_dword(HKEY_CURRENT_USER, &bag_key, "Attributes", 0x11)?;
    reg_set_sz(
        HKEY_CURRENT_USER,
        &bag_key,
        Some("TargetFolderPath"),
        &sync_root_str,
        REG_SZ,
    )?;

    let shell_folder_key = format!(r"{clsid_key}\ShellFolder");
    reg_set_dword(HKEY_CURRENT_USER, &shell_folder_key, "FolderValueFlags", 0x28)?;
    reg_set_dword(
        HKEY_CURRENT_USER,
        &shell_folder_key,
        "Attributes",
        0xF080_004D,
    )?;

    let namespace_key = format!(
        r"Software\Microsoft\Windows\CurrentVersion\Explorer\Desktop\NameSpace\{TELEMOUNT_CLSID}"
    );
    reg_set_sz(
        HKEY_CURRENT_USER,
        &namespace_key,
        None,
        TELEMOUNT_DISPLAY_NAME,
        REG_SZ,
    )?;

    // Hide from Desktop so the entry appears strictly in the Navigation Pane sidebar.
    for view in ["NewStartPanel", "ClassicStartMenu"] {
        let hide_key =
            format!(r"Software\Microsoft\Windows\CurrentVersion\Explorer\HideDesktopIcons\{view}");
        reg_set_dword(HKEY_CURRENT_USER, &hide_key, TELEMOUNT_CLSID, 1)?;
    }

    notify_explorer_shell();
    Ok(())
}

/// Removes TeleMount's per-user Explorer Navigation Pane registration (idempotent).
#[cfg(windows)]
pub fn unregister_explorer_sidebar() -> Result<()> {
    use windows::Win32::System::Registry::HKEY_CURRENT_USER;

    let clsid_key = format!(r"Software\Classes\CLSID\{TELEMOUNT_CLSID}");
    let namespace_key = format!(
        r"Software\Microsoft\Windows\CurrentVersion\Explorer\Desktop\NameSpace\{TELEMOUNT_CLSID}"
    );
    reg_delete_tree(HKEY_CURRENT_USER, &namespace_key)?;
    reg_delete_tree(HKEY_CURRENT_USER, &clsid_key)?;

    for view in ["NewStartPanel", "ClassicStartMenu"] {
        let hide_key =
            format!(r"Software\Microsoft\Windows\CurrentVersion\Explorer\HideDesktopIcons\{view}");
        reg_delete_value(HKEY_CURRENT_USER, &hide_key, TELEMOUNT_CLSID)?;
    }

    notify_explorer_shell();
    Ok(())
}

#[cfg(windows)]
fn notify_explorer_shell() {
    use windows::Win32::UI::Shell::{SHCNE_ASSOCCHANGED, SHCNF_IDLIST, SHChangeNotify};
    unsafe {
        SHChangeNotify(SHCNE_ASSOCCHANGED, SHCNF_IDLIST, None, None);
    }
}

/// Checks whether TeleMount's Navigation Pane CLSID is currently registered under `HKCU`.
#[cfg(windows)]
pub fn is_explorer_sidebar_registered() -> bool {
    use windows::Win32::Foundation::ERROR_SUCCESS;
    use windows::Win32::System::Registry::{HKEY, HKEY_CURRENT_USER, KEY_READ, RegCloseKey, RegOpenKeyExW};
    use windows::core::PCWSTR;

    let subkey = format!(r"Software\Classes\CLSID\{TELEMOUNT_CLSID}");
    let wide = to_wide_null(&subkey);
    let mut hkey = HKEY::default();
    let status = unsafe {
        RegOpenKeyExW(
            HKEY_CURRENT_USER,
            PCWSTR::from_raw(wide.as_ptr()),
            None,
            KEY_READ,
            &mut hkey,
        )
    };
    if status == ERROR_SUCCESS {
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        true
    } else {
        false
    }
}

#[cfg(not(windows))]
pub fn register_explorer_sidebar(_sync_root: &Path, _icon_path: Option<&Path>) -> Result<()> {
    Err(tm_core::TmError::Configuration(
        "Explorer sidebar registration requires Windows".into(),
    ))
}

#[cfg(not(windows))]
pub fn unregister_explorer_sidebar() -> Result<()> {
    Ok(())
}

#[cfg(not(windows))]
pub fn is_explorer_sidebar_registered() -> bool {
    false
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
fn reg_set_sz(
    root: windows::Win32::System::Registry::HKEY,
    subkey: &str,
    name: Option<&str>,
    value: &str,
    value_type: windows::Win32::System::Registry::REG_VALUE_TYPE,
) -> Result<()> {
    use tm_core::TmError;
    use windows::Win32::Foundation::ERROR_SUCCESS;
    use windows::Win32::System::Registry::{
        HKEY, KEY_WRITE, REG_OPTION_NON_VOLATILE, RegCloseKey, RegCreateKeyExW, RegSetValueExW,
    };
    use windows::core::PCWSTR;

    let sub_w = to_wide_null(subkey);
    let mut hkey = HKEY::default();
    let rc = unsafe {
        RegCreateKeyExW(
            root,
            PCWSTR::from_raw(sub_w.as_ptr()),
            None,
            PCWSTR::null(),
            REG_OPTION_NON_VOLATILE,
            KEY_WRITE,
            None,
            &mut hkey,
            None,
        )
    };
    if rc != ERROR_SUCCESS {
        return Err(TmError::PermissionDenied(format!(
            "RegCreateKeyExW('{subkey}') failed: code {}",
            rc.0
        )));
    }

    let val_w = to_wide_null(value);
    let bytes = unsafe {
        std::slice::from_raw_parts(val_w.as_ptr() as *const u8, val_w.len() * size_of::<u16>())
    };
    let name_w = name.map(to_wide_null);
    let name_ptr = match &name_w {
        Some(v) => PCWSTR::from_raw(v.as_ptr()),
        None => PCWSTR::null(),
    };
    let set_rc = unsafe { RegSetValueExW(hkey, name_ptr, None, value_type, Some(bytes)) };
    unsafe {
        let _ = RegCloseKey(hkey);
    }
    if set_rc != ERROR_SUCCESS {
        return Err(TmError::PermissionDenied(format!(
            "RegSetValueExW('{subkey}') failed: code {}",
            set_rc.0
        )));
    }
    Ok(())
}

#[cfg(windows)]
fn reg_set_dword(
    root: windows::Win32::System::Registry::HKEY,
    subkey: &str,
    name: &str,
    value: u32,
) -> Result<()> {
    use tm_core::TmError;
    use windows::Win32::Foundation::ERROR_SUCCESS;
    use windows::Win32::System::Registry::{
        HKEY, KEY_WRITE, REG_DWORD, REG_OPTION_NON_VOLATILE, RegCloseKey, RegCreateKeyExW,
        RegSetValueExW,
    };
    use windows::core::PCWSTR;

    let sub_w = to_wide_null(subkey);
    let mut hkey = HKEY::default();
    let rc = unsafe {
        RegCreateKeyExW(
            root,
            PCWSTR::from_raw(sub_w.as_ptr()),
            None,
            PCWSTR::null(),
            REG_OPTION_NON_VOLATILE,
            KEY_WRITE,
            None,
            &mut hkey,
            None,
        )
    };
    if rc != ERROR_SUCCESS {
        return Err(TmError::PermissionDenied(format!(
            "RegCreateKeyExW('{subkey}') failed: code {}",
            rc.0
        )));
    }

    let name_w = to_wide_null(name);
    let bytes = value.to_le_bytes();
    let set_rc = unsafe {
        RegSetValueExW(
            hkey,
            PCWSTR::from_raw(name_w.as_ptr()),
            None,
            REG_DWORD,
            Some(&bytes),
        )
    };
    unsafe {
        let _ = RegCloseKey(hkey);
    }
    if set_rc != ERROR_SUCCESS {
        return Err(TmError::PermissionDenied(format!(
            "RegSetValueExW('{subkey}\\{name}') failed: code {}",
            set_rc.0
        )));
    }
    Ok(())
}

#[cfg(windows)]
fn reg_delete_tree(root: windows::Win32::System::Registry::HKEY, subkey: &str) -> Result<()> {
    use tm_core::TmError;
    use windows::Win32::Foundation::{ERROR_FILE_NOT_FOUND, ERROR_PATH_NOT_FOUND, ERROR_SUCCESS};
    use windows::Win32::System::Registry::RegDeleteTreeW;
    use windows::core::PCWSTR;

    let sub_w = to_wide_null(subkey);
    let rc = unsafe { RegDeleteTreeW(root, PCWSTR::from_raw(sub_w.as_ptr())) };
    if rc == ERROR_SUCCESS || rc == ERROR_FILE_NOT_FOUND || rc == ERROR_PATH_NOT_FOUND {
        Ok(())
    } else {
        Err(TmError::PermissionDenied(format!(
            "RegDeleteTreeW('{subkey}') failed: code {}",
            rc.0
        )))
    }
}

#[cfg(windows)]
fn reg_delete_value(
    root: windows::Win32::System::Registry::HKEY,
    subkey: &str,
    value_name: &str,
) -> Result<()> {
    use tm_core::TmError;
    use windows::Win32::Foundation::{ERROR_FILE_NOT_FOUND, ERROR_PATH_NOT_FOUND, ERROR_SUCCESS};
    use windows::Win32::System::Registry::{HKEY, KEY_SET_VALUE, RegCloseKey, RegDeleteValueW, RegOpenKeyExW};
    use windows::core::PCWSTR;

    let sub_w = to_wide_null(subkey);
    let mut hkey = HKEY::default();
    let open_rc = unsafe {
        RegOpenKeyExW(
            root,
            PCWSTR::from_raw(sub_w.as_ptr()),
            None,
            KEY_SET_VALUE,
            &mut hkey,
        )
    };
    if open_rc == ERROR_FILE_NOT_FOUND || open_rc == ERROR_PATH_NOT_FOUND {
        return Ok(());
    }
    if open_rc != ERROR_SUCCESS {
        return Err(TmError::PermissionDenied(format!(
            "RegOpenKeyExW('{subkey}') failed: code {}",
            open_rc.0
        )));
    }

    let val_w = to_wide_null(value_name);
    let del_rc = unsafe { RegDeleteValueW(hkey, PCWSTR::from_raw(val_w.as_ptr())) };
    unsafe {
        let _ = RegCloseKey(hkey);
    }
    if del_rc == ERROR_SUCCESS || del_rc == ERROR_FILE_NOT_FOUND {
        Ok(())
    } else {
        Err(TmError::PermissionDenied(format!(
            "RegDeleteValueW('{subkey}\\{value_name}') failed: code {}",
            del_rc.0
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_icon_spec_quotes_paths_and_uses_expand_sz_for_fallback() {
        let (spec, expand) = format_default_icon_spec(
            Some(Path::new(r"C:\Program Files\TeleMount, App\tm.exe")),
            None,
        );
        assert_eq!(spec, r#""C:\Program Files\TeleMount, App\tm.exe",0"#);
        assert!(!expand);

        let (exe_spec, exe_expand) = format_default_icon_spec(
            None,
            Some(Path::new(r"D:\Apps\Tele Mount\tm-app.exe")),
        );
        assert_eq!(exe_spec, r#""D:\Apps\Tele Mount\tm-app.exe",0"#);
        assert!(!exe_expand);

        let (fb, fb_expand) = format_default_icon_spec(None, None);
        assert_eq!(fb, r"%SystemRoot%\system32\imageres.dll,-1043");
        assert!(fb_expand);
    }
}
