//! Off-`C:` bootstrap pointer (`%LocalAppData%\TeleMount\bootstrap.json`, always `< 1 KB`).

use std::fs;
use std::path::{Path, PathBuf};

use tm_core::{
    BOOTSTRAP_DIR_NAME, BOOTSTRAP_FILE_NAME, BOOTSTRAP_SCHEMA_VERSION, BootstrapPointer, Result,
    TmError,
};

/// Resolves `%LocalAppData%\TeleMount\bootstrap.json` on Windows (or XDG fallback elsewhere).
pub fn default_bootstrap_path() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(base) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(base)
                .join(BOOTSTRAP_DIR_NAME)
                .join(BOOTSTRAP_FILE_NAME);
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home)
            .join(".local")
            .join("share")
            .join(BOOTSTRAP_DIR_NAME)
            .join(BOOTSTRAP_FILE_NAME);
    }
    std::env::temp_dir()
        .join(BOOTSTRAP_DIR_NAME)
        .join(BOOTSTRAP_FILE_NAME)
}

/// Loads `bootstrap.json` if it exists; returns `Ok(None)` when missing.
pub fn load_bootstrap(path: &Path) -> Result<Option<BootstrapPointer>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)?;
    let ptr: BootstrapPointer = serde_json::from_str(&raw)
        .map_err(|e| TmError::Serialization(format!("invalid bootstrap.json: {e}")))?;
    if ptr.schema_version != BOOTSTRAP_SCHEMA_VERSION {
        return Err(TmError::InvalidFormat(format!(
            "unsupported bootstrap schema version: {}",
            ptr.schema_version
        )));
    }
    Ok(Some(ptr))
}

/// Atomically writes `bootstrap.json` (`< 1 KB` pointer only — never stores keys or DB data on `C:`).
pub fn save_bootstrap(path: &Path, ptr: &BootstrapPointer) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(ptr)
        .map_err(|e| TmError::Serialization(format!("serialize bootstrap.json: {e}")))?;
    if json.len() >= 1024 {
        return Err(TmError::InvalidInput(format!(
            "bootstrap.json unexpectedly large ({} bytes); expected < 1024",
            json.len()
        )));
    }
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, json.as_bytes())?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Returns the current Unix timestamp in milliseconds.
pub fn unix_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
