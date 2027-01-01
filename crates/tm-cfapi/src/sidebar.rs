//! Unprivileged per-user (`HKCU`) Explorer Navigation Pane sidebar registration.

use std::path::Path;

use tm_core::Result;

/// Stable CLSID for TeleMount v2's Explorer Navigation Pane entry.
pub const TELEMOUNT_CLSID: &str = "{8B9E6D40-2F7A-4C1B-9A3E-7D5F2C1B8E01}";
/// Default label shown in the Windows Explorer sidebar.
pub const TELEMOUNT_DISPLAY_NAME: &str = "TeleMount";
/// Default `HKCU\...\Explorer\SyncRootManager` subkey name for TeleMount's default provider GUID
/// (kept for cleaning up legacy pre-WinRT `HKCU` registrations).
pub const TELEMOUNT_SYNC_ROOT_ID: &str = "TeleMount!{51A2C9D0-4E8B-47B3-9F6A-2D1E0C8B7A02}";

/// Cleans a Cloud Sync provider name for WinRT / registry IDs (trims whitespace and strips `!`).
pub(crate) fn clean_provider_name(provider_name: &str) -> String {
    let cleaned = provider_name.trim().replace('!', "");
    if cleaned.is_empty() {
        TELEMOUNT_DISPLAY_NAME.to_string()
    } else {
        cleaned
    }
}

/// Formats a canonical 3-part WinRT `StorageProviderSyncRootInfo::Id`:
/// `<clean_provider_name>!<user_sid>!Default`.
pub fn format_winrt_sync_root_id(provider_name: &str, user_sid: &str) -> String {
    let clean_name = clean_provider_name(provider_name);
    let clean_sid = user_sid.trim().replace('!', "");
    let sid = if clean_sid.is_empty() {
        "Default"
    } else {
        clean_sid.as_str()
    };
    format!("{clean_name}!{sid}!Default")
}

/// Builds the canonical WinRT `StorageProviderSyncRootManager` sync root ID for the current user:
/// `<clean_provider_name>!<user_sid>!Default` (e.g. `TeleMount!S-1-5-21-...!Default`).
pub fn winrt_sync_root_id(provider_name: &str) -> String {
    #[cfg(windows)]
    let sid = current_user_sid().unwrap_or_else(|| {
        std::env::var("USERNAME").unwrap_or_else(|_| "Default".to_string())
    });
    #[cfg(not(windows))]
    let sid = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "Default".to_string());
    format_winrt_sync_root_id(provider_name, &sid)
}

/// Strips Windows extended-length prefixes (`\\?\UNC\`, `\\?\`) and normalizes separators to `\`
/// so WinRT APIs such as `StorageFolder::GetFolderFromPathAsync` never fail with `0x800700A1`.
pub fn strip_extended_win32_prefix(path: &Path) -> String {
    let raw = path.to_string_lossy();
    let unified = raw.replace('/', "\\");
    let stripped = if unified
        .as_bytes()
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case(br"\\?\unc\"))
    {
        format!(r"\\{}", &unified[8..])
    } else if let Some(rest) = unified.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        unified
    };
    // Trim redundant trailing backslashes except for drive roots like `D:\`.
    let bytes = stripped.as_bytes();
    if bytes.len() == 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && bytes[2] == b'\\' {
        stripped
    } else {
        let trimmed = stripped.trim_end_matches('\\');
        if trimmed.len() == 2
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
            && trimmed.as_bytes()[1] == b':'
        {
            format!(r"{trimmed}\")
        } else {
            trimmed.to_string()
        }
    }
}

/// Formats `IconResource` cleanly for WinRT `StorageProviderSyncRootInfo::SetIconResource`:
/// unquoted `<exe_path>,0` (matching Windows Explorer & OneDrive `SyncRootManager` format),
/// or `%SystemRoot%\system32\imageres.dll,-1043` when no executable/icon path is available.
pub fn format_winrt_icon_spec(icon_path: Option<&Path>, exe_path: Option<&Path>) -> String {
    if let Some(p) = icon_path.or(exe_path) {
        let raw = p.to_string_lossy();
        let unquoted = raw.trim().trim_matches('"');
        let clean = strip_extended_win32_prefix(Path::new(unquoted));
        if !clean.is_empty() {
            return format!("{clean},0");
        }
    }
    r"%SystemRoot%\system32\imageres.dll,-1043".to_string()
}

/// Formats a 16-byte Windows GUID (little-endian Data1/Data2/Data3) as `{XXXXXXXX-XXXX-XXXX-XXXX-XXXXXXXXXXXX}`.
pub fn format_provider_guid(b: [u8; 16]) -> String {
    let d1 = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    let d2 = u16::from_le_bytes([b[4], b[5]]);
    let d3 = u16::from_le_bytes([b[6], b[7]]);
    format!(
        "{{{:08X}-{:04X}-{:04X}-{:02X}{:02X}-{:02X}{:02X}{:02X}{:02X}{:02X}{:02X}}}",
        d1, d2, d3, b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

/// Builds the `HKCU` SyncRootManager subkey path for `provider_key_id`.
pub fn sync_root_manager_subkey(provider_key_id: &str) -> String {
    format!(r"Software\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager\{provider_key_id}")
}

/// Builds the canonical `SyncRootManager` provider key ID (`<ProviderName>!<GUID>`).
pub fn sync_root_manager_provider_id(provider_name: &str, provider_id: [u8; 16]) -> String {
    let clean_name = if provider_name.trim().is_empty() {
        TELEMOUNT_DISPLAY_NAME
    } else {
        provider_name.trim()
    };
    format!("{clean_name}!{}", format_provider_guid(provider_id))
}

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

    // Populate Explorer's SyncRootManager entry alongside the sidebar CLSID so native
    // cloud status icons and "Always keep on this device" / "Free up space" menus appear.
    let _ = register_sync_root_manager(
        TELEMOUNT_SYNC_ROOT_ID,
        TELEMOUNT_DISPLAY_NAME,
        sync_root,
        icon_path,
    );

    notify_explorer_shell();
    Ok(())
}

/// Populates `HKCU\Software\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager\<provider_key_id>`
/// with `DisplayNameResource`, `IconResource`, `NamespaceCLSID`, `Flags`, and `UserSyncRoots` mapping.
#[cfg(windows)]
pub fn register_sync_root_manager(
    provider_key_id: &str,
    display_name: &str,
    sync_root: &Path,
    icon_path: Option<&Path>,
) -> Result<()> {
    use windows::Win32::System::Registry::{HKEY_CURRENT_USER, REG_EXPAND_SZ, REG_SZ};

    let sync_root_str = sync_root.to_string_lossy();
    let current_exe = std::env::current_exe().ok();
    let (icon_spec, icon_expand) = format_default_icon_spec(icon_path, current_exe.as_deref());
    let icon_reg_type = if icon_expand { REG_EXPAND_SZ } else { REG_SZ };

    let base_key = sync_root_manager_subkey(provider_key_id);
    reg_set_sz(
        HKEY_CURRENT_USER,
        &base_key,
        Some("DisplayNameResource"),
        display_name,
        REG_SZ,
    )?;
    reg_set_sz(
        HKEY_CURRENT_USER,
        &base_key,
        Some("IconResource"),
        &icon_spec,
        icon_reg_type,
    )?;
    reg_set_sz(
        HKEY_CURRENT_USER,
        &base_key,
        Some("NamespaceCLSID"),
        TELEMOUNT_CLSID,
        REG_SZ,
    )?;
    // Bit 1 (0x02): AllowPinning / cloud menus; Bit 5 (0x20): InSync / cloud status column.
    reg_set_dword(HKEY_CURRENT_USER, &base_key, "Flags", 0x0000_0022)?;
    reg_set_dword(HKEY_CURRENT_USER, &base_key, "HydrationPolicy", 1)?;
    reg_set_dword(HKEY_CURRENT_USER, &base_key, "PopulationPolicy", 2)?;
    reg_set_dword(HKEY_CURRENT_USER, &base_key, "AllowPinning", 1)?;

    let user_key_name = current_user_sid().unwrap_or_else(|| {
        std::env::var("USERNAME").unwrap_or_else(|_| "Default".to_string())
    });
    let user_roots_key = format!(r"{base_key}\UserSyncRoots");
    reg_set_sz(
        HKEY_CURRENT_USER,
        &user_roots_key,
        Some(&user_key_name),
        &sync_root_str,
        REG_SZ,
    )?;

    notify_explorer_shell();
    Ok(())
}

/// Removes TeleMount's `HKCU\...\Explorer\SyncRootManager\<provider_key_id>` entry (idempotent).
#[cfg(windows)]
pub fn unregister_sync_root_manager(provider_key_id: &str) -> Result<()> {
    use windows::Win32::System::Registry::HKEY_CURRENT_USER;

    let base_key = sync_root_manager_subkey(provider_key_id);
    reg_delete_tree(HKEY_CURRENT_USER, &base_key)?;
    notify_explorer_shell();
    Ok(())
}

/// Returns `true` when `HKCU\...\Explorer\SyncRootManager\<provider_key_id>` exists.
#[cfg(windows)]
pub fn is_sync_root_manager_registered(provider_key_id: &str) -> bool {
    use windows::Win32::Foundation::ERROR_SUCCESS;
    use windows::Win32::System::Registry::{
        HKEY, HKEY_CURRENT_USER, KEY_READ, RegCloseKey, RegOpenKeyExW,
    };
    use windows::core::PCWSTR;

    let subkey = sync_root_manager_subkey(provider_key_id);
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

#[cfg(windows)]
fn current_user_sid() -> Option<String> {
    use windows::Win32::Foundation::{CloseHandle, HANDLE, HLOCAL, LocalFree};
    use windows::Win32::Security::Authorization::ConvertSidToStringSidW;
    use windows::Win32::Security::{GetTokenInformation, TOKEN_QUERY, TOKEN_USER, TokenUser};
    use windows::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};
    use windows::core::PWSTR;

    let mut token = HANDLE::default();
    unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) }.ok()?;

    let mut needed = 0u32;
    let _ = unsafe { GetTokenInformation(token, TokenUser, None, 0, &mut needed) };
    if needed == 0 {
        unsafe {
            let _ = CloseHandle(token);
        }
        return None;
    }

    let mut buf = vec![0u8; needed as usize];
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            Some(buf.as_mut_ptr().cast()),
            needed,
            &mut needed,
        )
    }
    .is_ok();
    unsafe {
        let _ = CloseHandle(token);
    }
    if !ok || buf.len() < size_of::<TOKEN_USER>() {
        return None;
    }

    let token_user = unsafe { &*(buf.as_ptr().cast::<TOKEN_USER>()) };
    let mut sid_pwstr = PWSTR::null();
    if unsafe { ConvertSidToStringSidW(token_user.User.Sid, &mut sid_pwstr) }.is_err() {
        return None;
    }
    let sid_str = unsafe { sid_pwstr.to_string().ok() };
    if !sid_pwstr.is_null() {
        unsafe {
            let _ = LocalFree(Some(HLOCAL(sid_pwstr.0.cast())));
        }
    }
    sid_str
}

/// Removes TeleMount's per-user Explorer Navigation Pane & SyncRootManager registration (idempotent).
#[cfg(windows)]
pub fn unregister_explorer_sidebar() -> Result<()> {
    use windows::Win32::System::Registry::HKEY_CURRENT_USER;

    let clsid_key = format!(r"Software\Classes\CLSID\{TELEMOUNT_CLSID}");
    let namespace_key = format!(
        r"Software\Microsoft\Windows\CurrentVersion\Explorer\Desktop\NameSpace\{TELEMOUNT_CLSID}"
    );
    reg_delete_tree(HKEY_CURRENT_USER, &namespace_key)?;
    reg_delete_tree(HKEY_CURRENT_USER, &clsid_key)?;
    reg_delete_tree(
        HKEY_CURRENT_USER,
        &sync_root_manager_subkey(TELEMOUNT_SYNC_ROOT_ID),
    )?;

    for view in ["NewStartPanel", "ClassicStartMenu"] {
        let hide_key =
            format!(r"Software\Microsoft\Windows\CurrentVersion\Explorer\HideDesktopIcons\{view}");
        reg_delete_value(HKEY_CURRENT_USER, &hide_key, TELEMOUNT_CLSID)?;
    }

    notify_explorer_shell();
    Ok(())
}

#[cfg(windows)]
pub(crate) fn notify_explorer_shell() {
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

#[cfg(not(windows))]
pub fn register_sync_root_manager(
    _provider_key_id: &str,
    _display_name: &str,
    _sync_root: &Path,
    _icon_path: Option<&Path>,
) -> Result<()> {
    Err(tm_core::TmError::Configuration(
        "SyncRootManager registration requires Windows".into(),
    ))
}

#[cfg(not(windows))]
pub fn unregister_sync_root_manager(_provider_key_id: &str) -> Result<()> {
    Ok(())
}

#[cfg(not(windows))]
pub fn is_sync_root_manager_registered(_provider_key_id: &str) -> bool {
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

    #[test]
    fn provider_guid_and_sync_root_manager_key_format_correctly() {
        let id = sync_root_manager_provider_id("TeleMount", crate::TELEMOUNT_PROVIDER_ID);
        assert_eq!(id, TELEMOUNT_SYNC_ROOT_ID);
        assert_eq!(
            sync_root_manager_subkey(&id),
            r"Software\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager\TeleMount!{51A2C9D0-4E8B-47B3-9F6A-2D1E0C8B7A02}"
        );
    }

    #[test]
    fn winrt_sync_root_id_formats_three_part_canonical_id() {
        assert_eq!(
            format_winrt_sync_root_id("TeleMount", "S-1-5-21-100-200-300-1001"),
            "TeleMount!S-1-5-21-100-200-300-1001!Default"
        );
        assert_eq!(
            format_winrt_sync_root_id("  ", "S-1-5-21-1"),
            "TeleMount!S-1-5-21-1!Default"
        );
        assert_eq!(
            format_winrt_sync_root_id("Tele!Mount", "S-1-5-21-1"),
            "TeleMount!S-1-5-21-1!Default"
        );
        assert_eq!(
            format_winrt_sync_root_id("ProbeProvider", ""),
            "ProbeProvider!Default!Default"
        );
        let current = winrt_sync_root_id("TeleMount");
        let parts: Vec<&str> = current.split('!').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], "TeleMount");
        assert!(!parts[1].is_empty());
        assert_eq!(parts[2], "Default");
    }

    #[test]
    fn strip_extended_win32_prefix_normalizes_verbatim_and_unc_paths() {
        assert_eq!(
            strip_extended_win32_prefix(Path::new(r"\\?\D:\AppData\TeleMount")),
            r"D:\AppData\TeleMount"
        );
        assert_eq!(
            strip_extended_win32_prefix(Path::new(r"\\?\D:\AppData\TeleMount\")),
            r"D:\AppData\TeleMount"
        );
        assert_eq!(
            strip_extended_win32_prefix(Path::new(r"\\?\D:\")),
            r"D:\"
        );
        assert_eq!(
            strip_extended_win32_prefix(Path::new(r"\\?\UNC\fileserver\share\TeleMount")),
            r"\\fileserver\share\TeleMount"
        );
        assert_eq!(
            strip_extended_win32_prefix(Path::new(r"\\?\unc\fileserver\share\TeleMount\")),
            r"\\fileserver\share\TeleMount"
        );
        assert_eq!(
            strip_extended_win32_prefix(Path::new("D:/AppData/TeleMount/")),
            r"D:\AppData\TeleMount"
        );
    }

    #[test]
    fn winrt_icon_spec_uses_unquoted_path_and_strips_verbatim_prefix() {
        assert_eq!(
            format_winrt_icon_spec(
                None,
                Some(Path::new(r"C:\Program Files\TeleMount\telemount.exe")),
            ),
            r"C:\Program Files\TeleMount\telemount.exe,0"
        );
        assert_eq!(
            format_winrt_icon_spec(
                Some(Path::new(r#"\\?\C:\Users\Huy\AppData\Local\TeleMount\telemount.exe"#)),
                None,
            ),
            r"C:\Users\Huy\AppData\Local\TeleMount\telemount.exe,0"
        );
        assert_eq!(
            format_winrt_icon_spec(None, None),
            r"%SystemRoot%\system32\imageres.dll,-1043"
        );
    }

    #[cfg(windows)]
    #[test]
    fn sync_root_manager_hkcu_roundtrip_cleans_up() {
        let test_id = format!("TeleMountTest!{}", tm_core::NodeId::new());
        let dummy_root = std::env::temp_dir().join("tm-srm-test");
        register_sync_root_manager(&test_id, "TeleMount Test", &dummy_root, None)
            .expect("register_sync_root_manager");
        assert!(is_sync_root_manager_registered(&test_id));
        assert!(current_user_sid().is_some());
        unregister_sync_root_manager(&test_id).expect("unregister_sync_root_manager");
        assert!(!is_sync_root_manager_registered(&test_id));
        // Second unregister is idempotent.
        unregister_sync_root_manager(&test_id).expect("idempotent unregister");
    }
}
