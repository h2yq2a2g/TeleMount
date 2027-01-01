//! Local folder sync models, `globset`-based `IgnoreMatcher`, and path loop protection.

use std::path::{Component, Path, PathBuf};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use serde::{Deserialize, Serialize};

use crate::error::{Result, TmError};
use crate::ids::{NodeId, SyncPairId};

/// Junk and temporary file patterns filtered out by the single Trash and ignored during sync.
pub const DEFAULT_TRASH_IGNORE_PATTERNS: &[&str] = &[
    "~$*",
    "*.tmp",
    "*.part",
    "*.crdownload",
    "*.partial",
    "*.opdownload",
    "*.download",
    "*.swp",
    "*.swo",
    "*~",
    "Thumbs.db",
    "ehthumbs.db",
    "desktop.ini",
    ".DS_Store",
];

/// Default ignore patterns for Local Folder Sync (includes Trash temp patterns plus OS system folders).
pub const DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS: &[&str] = &[
    "~$*",
    "*.tmp",
    "*.part",
    "*.crdownload",
    "*.partial",
    "*.opdownload",
    "*.download",
    "*.swp",
    "*.swo",
    "*~",
    "*.bak",
    "Thumbs.db",
    "ehthumbs.db",
    "desktop.ini",
    ".DS_Store",
    "$RECYCLE.BIN",
    "$RECYCLE.BIN/**",
    "System Volume Information",
    "System Volume Information/**",
];

/// Sync direction for a local computer folder pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncFolderMode {
    /// Local -> Cloud only; never deletes local files.
    BackupOneWay,
    /// Two-way sync with shared conflict detection and ignore rules.
    Bidirectional,
}

/// Configuration and status snapshot for a Local Folder Sync pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncFolderPair {
    pub pair_id: SyncPairId,
    pub label: String,
    pub local_path: PathBuf,
    pub remote_root_node_id: NodeId,
    pub remote_display_path: String,
    pub mode: SyncFolderMode,
    pub ignore_patterns: Vec<String>,
    pub enabled: bool,
    pub last_scan_at: Option<i64>,
    pub last_error: Option<String>,
}

/// Case-insensitive `globset` matcher shared by Local Folder Sync and Single Trash filtering.
#[derive(Debug, Clone)]
pub struct IgnoreMatcher {
    set: GlobSet,
    patterns: Vec<String>,
}

impl IgnoreMatcher {
    /// Compiles an `IgnoreMatcher` strictly from the supplied patterns.
    ///
    /// Patterns without `/` match both bare filenames (at any depth) and full relative paths.
    pub fn new<I, S>(patterns: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut builder = GlobSetBuilder::new();
        let mut stored = Vec::new();

        for raw in patterns {
            let pat = raw.as_ref().trim();
            if pat.is_empty() || pat.starts_with('#') {
                continue;
            }
            let normalized = pat.replace('\\', "/");
            stored.push(normalized.clone());

            let mut anchored = false;
            let mut body = normalized.as_str();
            if let Some(rest) = body.strip_prefix('/') {
                anchored = true;
                body = rest;
            }
            while let Some(rest) = body.strip_prefix("./") {
                anchored = true;
                body = rest;
            }
            let body = body.trim_end_matches('/');
            if body.is_empty() {
                continue;
            }

            let glob = GlobBuilder::new(body)
                .case_insensitive(true)
                .literal_separator(true)
                .build()
                .map_err(|e| TmError::InvalidInput(format!("invalid ignore glob '{pat}': {e}")))?;
            builder.add(glob);

            // Unanchored patterns (e.g. `*.tmp`, `Thumbs.db`, `node_modules/**`) match at any depth.
            if !anchored && !body.starts_with("**/") {
                let nested = format!("**/{body}");
                let nested_glob = GlobBuilder::new(&nested)
                    .case_insensitive(true)
                    .literal_separator(true)
                    .build()
                    .map_err(|e| {
                        TmError::InvalidInput(format!("invalid ignore glob '{nested}': {e}"))
                    })?;
                builder.add(nested_glob);
            }
        }

        let set = builder
            .build()
            .map_err(|e| TmError::InvalidInput(format!("failed to compile ignore set: {e}")))?;
        Ok(Self {
            set,
            patterns: stored,
        })
    }

    /// Compiles an `IgnoreMatcher` containing `DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS` plus user patterns.
    pub fn with_local_sync_defaults<I, S>(extra: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut combined: Vec<String> = DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        for p in extra {
            combined.push(p.as_ref().to_string());
        }
        Self::new(combined)
    }

    /// Returns the default matcher for Single Trash filtering (skips Office temp files, browser partials, OS junk).
    pub fn default_trash() -> Self {
        Self::new(DEFAULT_TRASH_IGNORE_PATTERNS)
            .expect("DEFAULT_TRASH_IGNORE_PATTERNS must always compile")
    }

    /// Returns the default matcher for Local Folder Sync.
    pub fn default_local_sync() -> Self {
        Self::new(DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS)
            .expect("DEFAULT_LOCAL_SYNC_IGNORE_PATTERNS must always compile")
    }

    /// Returns the normalized patterns compiled into this matcher.
    pub fn patterns(&self) -> &[String] {
        &self.patterns
    }

    /// Returns `true` if the given relative path matches any ignore rule.
    pub fn is_ignored(&self, rel_path: &Path) -> bool {
        let normalized = normalize_rel_path(rel_path);
        self.is_ignored_str(&normalized)
    }

    /// Returns `true` if the given slash- or backslash-delimited relative path matches any ignore rule.
    pub fn is_ignored_str(&self, rel_path: &str) -> bool {
        let normalized = rel_path.replace('\\', "/");
        let mut parts = Vec::new();
        for seg in normalized.split('/') {
            match seg {
                "" | "." => {}
                ".." => {
                    parts.pop();
                }
                other => parts.push(other),
            }
        }
        let trimmed = parts.join("/");
        if trimmed.is_empty() {
            return false;
        }
        if self.set.is_match(&trimmed) {
            return true;
        }
        // Check ancestor directory prefixes so ignoring a directory ignores everything inside it,
        // without causing root-anchored file patterns (e.g. `/foo.txt`) to match `sub/foo.txt`.
        for (idx, ch) in trimmed.char_indices() {
            if ch == '/' && idx > 0 && self.set.is_match(&trimmed[..idx]) {
                return true;
            }
        }
        false
    }
}

fn normalize_rel_path(path: &Path) -> String {
    let mut parts = Vec::new();
    for comp in path.components() {
        match comp {
            Component::Normal(os) => parts.push(os.to_string_lossy().into_owned()),
            Component::CurDir => {}
            Component::ParentDir => {
                parts.pop();
            }
            _ => {}
        }
    }
    parts.join("/")
}

/// Validates a single directory or file entry name for Windows NTFS compatibility.
///
/// Rejects empty names, `.` and `..`, path separators, NUL and control characters (`<= 0x1F`),
/// NTFS-forbidden characters (`<>:"|?*`), trailing dots or spaces, and reserved DOS device
/// names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`-`COM9`, `LPT1`-`LPT9`, with or without extensions).
pub fn validate_windows_entry_name(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(TmError::InvalidPath(format!("invalid entry name: '{name}'")));
    }
    if name.ends_with('.') || name.ends_with(' ') {
        return Err(TmError::InvalidPath(format!(
            "entry name cannot end with a dot or space: '{name}'"
        )));
    }
    for ch in name.chars() {
        if u32::from(ch) <= 0x1F {
            return Err(TmError::InvalidPath(format!(
                "entry name contains forbidden control character: '{name}'"
            )));
        }
        if matches!(ch, '/' | '\\' | '<' | '>' | ':' | '"' | '|' | '?' | '*') {
            return Err(TmError::InvalidPath(format!(
                "entry name contains forbidden character '{ch}': '{name}'"
            )));
        }
    }
    let stem = name.split('.').next().unwrap_or(name).trim_end_matches(' ');
    let upper = stem.to_ascii_uppercase();
    let is_reserved = matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    );
    if is_reserved {
        return Err(TmError::InvalidPath(format!(
            "entry name uses reserved Windows device name: '{name}'"
        )));
    }
    Ok(())
}

/// Returns `true` if `a` equals `b`, is inside `b`, or contains `b` (case-insensitive on Windows paths).
///
/// Used to prevent sync loops when configuring Local Folder Sync against `sync_root` or `data_dir`.
pub fn is_path_overlapping(a: &Path, b: &Path) -> bool {
    let na = normalize_abs_segments(a);
    let nb = normalize_abs_segments(b);
    if na.is_empty() || nb.is_empty() {
        return false;
    }
    na.starts_with(&nb) || nb.starts_with(&na)
}

fn normalize_abs_segments(path: &Path) -> Vec<String> {
    let raw = path.to_string_lossy().replace('\\', "/");
    let is_verbatim = raw.starts_with("//?/");
    let (is_unc, rest) = if is_verbatim {
        let after = &raw[4..];
        if after.len() >= 4 && after[..4].eq_ignore_ascii_case("unc/") {
            (true, &after[4..])
        } else {
            (false, after)
        }
    } else if let Some(after) = raw.strip_prefix("//") {
        (true, after)
    } else {
        (false, raw.as_str())
    };

    let bytes = rest.as_bytes();
    let is_drive = !is_unc && bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':';
    let is_posix_abs = !is_unc && !is_drive && rest.starts_with('/');

    let mut segs: Vec<String> = Vec::new();
    let min_depth = if is_unc {
        2
    } else if is_drive || is_posix_abs {
        if is_posix_abs {
            segs.push("/".to_string());
        }
        1
    } else {
        0
    };

    for raw_seg in rest.split('/') {
        if raw_seg.is_empty() || raw_seg == "." {
            continue;
        }
        if raw_seg == ".." {
            if segs.len() > min_depth {
                segs.pop();
            }
            continue;
        }
        let clean = if is_verbatim || (is_drive && segs.is_empty()) {
            raw_seg
        } else {
            raw_seg.trim_end_matches(['.', ' '])
        };
        if clean.is_empty() {
            continue;
        }
        let lowered = clean.to_lowercase();
        if is_unc && segs.is_empty() {
            segs.push(format!("//{lowered}"));
        } else {
            segs.push(lowered);
        }
    }
    segs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trash_matcher_ignores_temp_and_junk_files() {
        let m = IgnoreMatcher::default_trash();
        assert!(m.is_ignored_str("~$Quarterly.xlsx"));
        assert!(m.is_ignored_str("docs/~$draft.docx"));
        assert!(m.is_ignored_str("nested\\upload.tmp"));
        assert!(m.is_ignored_str("movie.mp4.part"));
        assert!(m.is_ignored_str("installer.crdownload"));
        assert!(m.is_ignored_str("folder/Thumbs.db"));
        assert!(m.is_ignored_str("folder/thumbs.db"));
        assert!(m.is_ignored_str("desktop.ini"));
        assert!(m.is_ignored_str(".DS_Store"));

        assert!(!m.is_ignored_str("docs/Quarterly.xlsx"));
        assert!(!m.is_ignored_str("photos/vacation.jpg"));
        assert!(!m.is_ignored_str("archive/notes.md"));
    }

    #[test]
    fn local_sync_matcher_supports_custom_globs_and_comments() {
        let m = IgnoreMatcher::with_local_sync_defaults([
            "# comment",
            "",
            "node_modules/**",
            "*.iso",
            "/root-only.log",
        ])
        .expect("compile");
        assert!(m.is_ignored(Path::new(r"app\node_modules\pkg\index.js")));
        assert!(m.is_ignored_str("node_modules/react/index.js"));
        assert!(m.is_ignored_str("images/ubuntu.ISO"));
        assert!(m.is_ignored_str("$RECYCLE.BIN/S-1-5/file.txt"));
        assert!(m.is_ignored_str("System Volume Information/WPSettings.dat"));
        assert!(m.is_ignored_str("root-only.log"));
        assert!(!m.is_ignored_str("sub/root-only.log"));
        assert!(!m.is_ignored_str("projects/src/main.rs"));
    }

    #[test]
    fn invalid_glob_returns_error() {
        let err = IgnoreMatcher::new(["[unclosed"]).unwrap_err();
        assert_eq!(err.error_code(), "invalid_input");
    }

    #[test]
    fn loop_protection_detects_nested_and_identical_paths() {
        assert!(is_path_overlapping(
            Path::new(r"D:\TeleMount\Docs"),
            Path::new(r"D:\TeleMount")
        ));
        assert!(is_path_overlapping(
            Path::new(r"d:\telemount"),
            Path::new(r"D:\TeleMount\Sub\Dir")
        ));
        assert!(is_path_overlapping(
            Path::new(r"D:\TeleMountData"),
            Path::new(r"D:\TeleMountData\packs")
        ));
        assert!(!is_path_overlapping(
            Path::new(r"D:\TeleMount"),
            Path::new(r"D:\TeleMountData")
        ));
        assert!(!is_path_overlapping(
            Path::new(r"C:\Users\Huy\Documents"),
            Path::new(r"D:\TeleMount")
        ));
        // ParentDir collapse without popping drive/UNC root.
        assert!(is_path_overlapping(
            Path::new(r"D:\Other\..\TeleMount\Docs"),
            Path::new(r"D:\TeleMount")
        ));
        assert!(is_path_overlapping(
            Path::new(r"D:\..\..\TeleMount"),
            Path::new(r"D:\TeleMount\Sub")
        ));
        // Verbatim UNC vs standard UNC, plus Unicode case folding & trailing dots/spaces.
        assert!(is_path_overlapping(
            Path::new(r"\\?\UNC\Srv\Share\Docs"),
            Path::new(r"\\srv\share\docs\sub")
        ));
        assert!(is_path_overlapping(
            Path::new(r"\\srv\share\a\..\..\b"),
            Path::new(r"\\SRV\SHARE\b\file.txt")
        ));
        assert!(!is_path_overlapping(
            Path::new(r"\\srv\share"),
            Path::new(r"D:\srv\share")
        ));
        assert!(is_path_overlapping(
            Path::new(r"D:\TÀI_LIỆU\Sub"),
            Path::new(r"D:\tài_liệu")
        ));
        assert!(is_path_overlapping(
            Path::new(r"D:\TeleMount. \Docs "),
            Path::new(r"D:\TeleMount\Docs")
        ));
        assert!(!is_path_overlapping(
            Path::new(r"\\?\D:\TeleMount."),
            Path::new(r"D:\TeleMount")
        ));
    }

    #[test]
    fn ignore_matcher_handles_dir_trailing_slash_leading_dotslash_and_parent_dir() {
        let m = IgnoreMatcher::new(["build/", "./foo.log", "node_modules/**"]).expect("compile");
        assert!(m.is_ignored_str("build"));
        assert!(m.is_ignored_str("build/app.js"));
        assert!(m.is_ignored_str("pkg/build/out.o"));
        assert!(m.is_ignored_str("./foo.log"));
        assert!(m.is_ignored_str("foo.log"));
        assert!(!m.is_ignored_str("sub/foo.log"));
        assert!(!m.is_ignored(Path::new(r"node_modules\..\keep.docx")));
        assert!(!m.is_ignored_str("node_modules/../keep.docx"));
        assert!(m.is_ignored(Path::new(r"a\..\node_modules\pkg.js")));
    }

    #[test]
    fn validate_windows_entry_name_rejects_invalid_and_reserved_names() {
        for bad in [
            "",
            ".",
            "..",
            "a/b",
            r"a\b",
            "bad\0name",
            "bad\x01name",
            "bad\x1fname",
            "a<b",
            "a>b",
            "a:b",
            "a\"b",
            "a|b",
            "a?b",
            "a*b",
            "trailing.",
            "trailing ",
            "CON",
            "con.txt",
            "PRN.tar.gz",
            "aux",
            "NUL",
            "COM1",
            "com9.log",
            "LPT1",
            "lpt9.bin",
            "nul .txt",
        ] {
            assert!(
                validate_windows_entry_name(bad).is_err(),
                "expected '{bad:?}' to be rejected"
            );
        }
        for good in [
            "Report.pdf",
            ".env",
            ".gitignore",
            "CONSOL.txt",
            "COM10.txt",
            "LPT0.txt",
            "Tài liệu tiếng Việt.docx",
            "a..b",
            " spaced leading.txt",
        ] {
            assert!(
                validate_windows_entry_name(good).is_ok(),
                "expected '{good:?}' to be accepted"
            );
        }
    }
}
