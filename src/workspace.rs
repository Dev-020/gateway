//! Directory rules shared by the config loader and the policy engine (plan §4.5, "canonicalisation
//! rules"; brief #004 decision 9).
//!
//! - Both sides of a comparison are canonicalised with `std::fs::canonicalize` (so a junction or
//!   symlink is followed to its real target) and normalised: a `\\?\C:\` prefix becomes `C:\`.
//! - Comparisons are component-wise and ASCII case-insensitive, as Windows file systems are.
//! - Rejected before touching the file system: relative paths (including `C:foo` and `\foo`), any
//!   `..` component, device paths (`\\.\`, `\\?\GLOBALROOT`, any other `\\?\` form that isn't a
//!   drive path), UNC paths, and any `:` after the drive letter (alternate data streams).
//! - A path that doesn't exist is resolved by canonicalising an existing ancestor and appending
//!   the rest, as the caller's [`Existence`] allows.

use std::path::{Component, Path, PathBuf, Prefix};

/// How much of a path must already exist for [`resolve`] to accept it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Existence {
    /// The path itself must exist (a read, a search, a delete, a workspace directory).
    MustExist,
    /// The path may be new, but its parent directory must exist (an edit that creates a file).
    ParentMustExist,
    /// Any ancestor may be the nearest existing one (a data folder that `serve` creates later).
    AnyAncestor,
}

/// Why a path was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    #[error("path is empty")]
    Empty,
    #[error("path is relative: '{0}'")]
    Relative(String),
    #[error("path contains '..': '{0}'")]
    ParentComponent(String),
    #[error("device paths are not allowed: '{0}'")]
    Device(String),
    #[error("UNC paths are not allowed: '{0}'")]
    Unc(String),
    #[error("':' after the drive is not allowed (alternate data stream): '{0}'")]
    AlternateStream(String),
    #[error("path does not exist: '{0}'")]
    Missing(String),
    #[error("parent directory does not exist: '{0}'")]
    MissingParent(String),
    #[error("path component ends with '.' or space: '{0}'")]
    TrailingDotOrSpace(String),
    #[error("cannot canonicalise '{path}': {message}")]
    Canonicalize { path: String, message: String },
}

/// Check a path's text against the rules that need no file system access.
pub fn check_syntax(raw: &str) -> Result<(), PathError> {
    if raw.trim().is_empty() {
        return Err(PathError::Empty);
    }
    let unified = raw.replace('/', "\\");

    if unified.starts_with("\\\\") {
        // `\\?\C:\…` is a verbatim drive path (what canonicalize returns); every other `\\` form
        // is a device path (`\\.\`, `\\?\GLOBALROOT`, `\\?\Volume{…}`) or UNC.
        if let Some(rest) = unified.strip_prefix("\\\\?\\") {
            if rest.len() >= 3 && is_drive_root(rest) {
                return check_after_drive(raw, &rest[2..]);
            }
            if rest.len() >= 4 && rest[..4].eq_ignore_ascii_case("UNC\\") {
                return Err(PathError::Unc(raw.to_string()));
            }
            return Err(PathError::Device(raw.to_string()));
        }
        if unified.starts_with("\\\\.\\") {
            return Err(PathError::Device(raw.to_string()));
        }
        return Err(PathError::Unc(raw.to_string()));
    }

    if cfg!(windows) {
        if unified.len() >= 3 && is_drive_root(&unified) {
            return check_after_drive(raw, &unified[2..]);
        }
        return Err(PathError::Relative(raw.to_string()));
    }

    if !raw.starts_with('/') {
        return Err(PathError::Relative(raw.to_string()));
    }
    check_components(raw, &unified)
}

/// `X:\` (a drive letter, a colon and a separator) at the start of `s`.
fn is_drive_root(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && b[2] == b'\\'
}

fn check_after_drive(raw: &str, after_drive: &str) -> Result<(), PathError> {
    if after_drive.contains(':') {
        return Err(PathError::AlternateStream(raw.to_string()));
    }
    check_components(raw, after_drive)
}

fn check_components(raw: &str, unified: &str) -> Result<(), PathError> {
    for c in unified.split('\\') {
        if c == ".." {
            return Err(PathError::ParentComponent(raw.to_string()));
        }
        if cfg!(windows) && c != "." && c != ".." && (c.ends_with('.') || c.ends_with(' ')) {
            return Err(PathError::TrailingDotOrSpace(raw.to_string()));
        }
    }
    Ok(())
}

/// Strip a verbatim `\\?\` prefix from a drive path, so `\\?\C:\x` becomes `C:\x`. A verbatim UNC
/// or device result is refused: canonicalising a mapped network drive yields `\\?\UNC\…`.
pub fn normalize(path: &Path) -> Result<PathBuf, PathError> {
    let mut components = path.components();
    match components.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::VerbatimDisk(letter) | Prefix::Disk(letter) => {
                let mut out = PathBuf::from(format!("{}:\\", char::from(letter)));
                for c in components {
                    match c {
                        Component::RootDir | Component::CurDir => {}
                        Component::ParentDir => {
                            return Err(PathError::ParentComponent(path.display().to_string()));
                        }
                        other => out.push(other.as_os_str()),
                    }
                }
                Ok(out)
            }
            Prefix::UNC(..) | Prefix::VerbatimUNC(..) => Err(PathError::Unc(path.display().to_string())),
            Prefix::Verbatim(_) | Prefix::DeviceNS(_) => Err(PathError::Device(path.display().to_string())),
        },
        _ => Ok(path.to_path_buf()),
    }
}

fn canonical(path: &Path) -> Result<PathBuf, std::io::Error> {
    std::fs::canonicalize(path)
}

fn canon_error(path: &Path, err: &std::io::Error) -> PathError {
    PathError::Canonicalize {
        path: path.display().to_string(),
        message: err.to_string(),
    }
}

/// Check, canonicalise and normalise a path. See [`Existence`] for paths that don't exist yet.
pub fn resolve(raw: &str, existence: Existence) -> Result<PathBuf, PathError> {
    check_syntax(raw)?;
    let path = PathBuf::from(raw.replace('/', std::path::MAIN_SEPARATOR_STR));

    match canonical(&path) {
        Ok(c) => return normalize(&c),
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(canon_error(&path, &e)),
        Err(_) => {}
    }

    match existence {
        Existence::MustExist => Err(PathError::Missing(raw.to_string())),
        Existence::ParentMustExist => {
            let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
                return Err(PathError::MissingParent(raw.to_string()));
            };
            match canonical(parent) {
                Ok(c) => Ok(normalize(&c)?.join(name)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    Err(PathError::MissingParent(raw.to_string()))
                }
                Err(e) => Err(canon_error(parent, &e)),
            }
        }
        Existence::AnyAncestor => {
            let mut rest: Vec<std::ffi::OsString> = Vec::new();
            let mut current = path.as_path();
            loop {
                let Some(name) = current.file_name() else {
                    return Err(PathError::Missing(raw.to_string()));
                };
                rest.push(name.to_os_string());
                let Some(parent) = current.parent() else {
                    return Err(PathError::Missing(raw.to_string()));
                };
                match canonical(parent) {
                    Ok(c) => {
                        let mut out = normalize(&c)?;
                        for part in rest.iter().rev() {
                            out.push(part);
                        }
                        return Ok(out);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => current = parent,
                    Err(e) => return Err(canon_error(parent, &e)),
                }
            }
        }
    }
}

/// Resolve a path given as a `Path` (the config loader's and `serve`'s entry point).
pub fn resolve_path(path: &Path, existence: Existence) -> Result<PathBuf, PathError> {
    resolve(&path.to_string_lossy(), existence)
}

/// The comparable form of a resolved path: its normal components, ASCII-lowercased.
fn key_components(path: &Path) -> Vec<String> {
    path.components()
        .filter_map(|c| match c {
            Component::Prefix(p) => Some(p.as_os_str().to_string_lossy().to_ascii_lowercase()),
            Component::Normal(n) => Some(n.to_string_lossy().to_ascii_lowercase()),
            Component::RootDir | Component::CurDir | Component::ParentDir => None,
        })
        .collect()
}

/// Whether `path` is `dir` or lies under it. Both must already be resolved by [`resolve`].
pub fn is_inside(path: &Path, dir: &Path) -> bool {
    let p = key_components(path);
    let d = key_components(dir);
    p.len() >= d.len() && p[..d.len()] == d[..]
}

/// Whether either path contains the other. Both must already be resolved by [`resolve`].
pub fn overlaps(a: &Path, b: &Path) -> bool {
    is_inside(a, b) || is_inside(b, a)
}

/// The components of `path` below `dir`, if `path` is inside it (both resolved).
pub fn relative_components(path: &Path, dir: &Path) -> Option<Vec<String>> {
    if !is_inside(path, dir) {
        return None;
    }
    let skip = key_components(dir).len();
    Some(
        path.components()
            .filter_map(|c| match c {
                Component::Prefix(p) => Some(p.as_os_str().to_string_lossy().into_owned()),
                Component::Normal(n) => Some(n.to_string_lossy().into_owned()),
                _ => None,
            })
            .skip(skip)
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn syntax_rules() {
        assert!(check_syntax("C:\\x\\y").is_ok());
        assert!(check_syntax("C:/x/y").is_ok());
        assert!(check_syntax("\\\\?\\C:\\x").is_ok());
        assert!(matches!(check_syntax("x\\y"), Err(PathError::Relative(_))));
        assert!(matches!(check_syntax("C:x"), Err(PathError::Relative(_))));
        assert!(matches!(check_syntax("\\x"), Err(PathError::Relative(_))));
        assert!(matches!(
            check_syntax("C:\\x\\..\\y"),
            Err(PathError::ParentComponent(_))
        ));
        assert!(matches!(
            check_syntax("\\\\.\\PhysicalDrive0"),
            Err(PathError::Device(_))
        ));
        assert!(matches!(
            check_syntax("\\\\?\\GLOBALROOT\\Device\\X"),
            Err(PathError::Device(_))
        ));
        assert!(matches!(
            check_syntax("\\\\srv\\share\\x"),
            Err(PathError::Unc(_))
        ));
        assert!(matches!(check_syntax("//srv/share/x"), Err(PathError::Unc(_))));
        assert!(matches!(
            check_syntax("\\\\?\\UNC\\srv\\share"),
            Err(PathError::Unc(_))
        ));
        assert!(matches!(
            check_syntax("C:\\x\\f.txt:$DATA"),
            Err(PathError::AlternateStream(_))
        ));
        assert!(matches!(check_syntax(""), Err(PathError::Empty)));
    }

    #[cfg(windows)]
    #[test]
    fn inside_is_case_insensitive_and_component_wise() {
        assert!(is_inside(Path::new("C:\\A\\b\\c"), Path::new("c:\\a\\B")));
        assert!(is_inside(Path::new("C:\\a"), Path::new("C:\\a")));
        assert!(!is_inside(Path::new("C:\\ab"), Path::new("C:\\a")));
        assert!(!is_inside(Path::new("C:\\a"), Path::new("C:\\a\\b")));
        assert!(overlaps(Path::new("C:\\a"), Path::new("C:\\a\\b")));
        assert!(!overlaps(Path::new("C:\\a"), Path::new("D:\\a")));
    }
}
