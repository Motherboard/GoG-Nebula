use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use md5::{Digest, Md5};

use crate::error::NebulaError;
use crate::manifest::{hex_encode, sanitize_depot_path};

/// What [`available_space`] says about a folder in a test.
#[cfg(test)]
static FREE_SPACE: std::sync::Mutex<std::collections::BTreeMap<std::path::PathBuf, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(super) fn set_free_space(dir: &Path, bytes: u64) {
    FREE_SPACE.lock().unwrap().insert(dir.to_path_buf(), bytes);
}

/// Free bytes on the disk of this folder, which need not exist yet.
pub fn available_space(target_dir: &Path) -> Result<u64, NebulaError> {
    #[cfg(test)]
    if let Some(bytes) = FREE_SPACE.lock().unwrap().get(target_dir) {
        return Ok(*bytes);
    }
    let abs_target = std::path::absolute(target_dir)?;
    let mut probe = abs_target.as_path();
    while !probe.exists() {
        match probe.parent() {
            Some(p) if !p.as_os_str().is_empty() => probe = p,
            _ => {
                probe = Path::new("/");
                break;
            }
        }
    }

    let c_path = CString::new(probe.as_os_str().as_bytes())
        .map_err(|_| NebulaError::Config("target path contains interior NUL byte".into()))?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return Err(NebulaError::Io(std::io::Error::last_os_error()));
    }
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

/// Opens a file of the game to write it, also if it is read-only: a player can have
/// protected it.
pub(super) fn open_to_write(path: &Path, options: &OpenOptions) -> std::io::Result<File> {
    options.open(path).or_else(|e| {
        let read_only = fs::metadata(path)
            .ok()
            .filter(|_| e.kind() == std::io::ErrorKind::PermissionDenied);
        let Some(meta) = read_only else {
            return Err(e);
        };
        let mode = meta.permissions().mode() | 0o200;
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
        options.open(path)
    })
}

pub fn check_available_space(target_dir: &Path, required_bytes: u64) -> Result<(), NebulaError> {
    let available = available_space(target_dir)?;
    if available < required_bytes {
        return Err(NebulaError::InsufficientSpace {
            required: required_bytes,
            available,
        });
    }
    Ok(())
}

/// Ensure every already-existing ancestor of `rel_dir` under `install_dir` resolves (after
/// following symlinks) to a location inside `canon_root`, the canonicalized install directory.
/// Components that do not exist yet are fine: they are created as real directories beneath a
/// verified location. This blocks writes that traverse a symlink created earlier (by the same
/// archive/depot or by a previous install) which points outside the install directory.
pub(super) fn ensure_existing_ancestors_within(
    canon_root: &Path,
    install_dir: &Path,
    rel_dir: &Path,
) -> Result<(), NebulaError> {
    let mut cur = install_dir.to_path_buf();
    for comp in rel_dir.components() {
        cur.push(comp);
        match fs::symlink_metadata(&cur) {
            Ok(_) => {
                let resolved = fs::canonicalize(&cur).map_err(|_| {
                    NebulaError::Protocol(format!(
                        "path component {} is a dangling symlink",
                        cur.display()
                    ))
                })?;
                if !resolved.starts_with(canon_root) {
                    return Err(NebulaError::Protocol(format!(
                        "path component {} resolves outside the install directory",
                        cur.display()
                    )));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            Err(e) => return Err(NebulaError::Io(e)),
        }
    }
    Ok(())
}

/// Create the parent directory of `rel_path` under `install_dir` after verifying that no existing
/// ancestor escapes the install directory, and return its canonical path.
pub(super) fn prepare_contained_parent(
    canon_root: &Path,
    install_dir: &Path,
    rel_path: &Path,
) -> Result<PathBuf, NebulaError> {
    let rel_parent = rel_path.parent().unwrap_or_else(|| Path::new(""));
    ensure_existing_ancestors_within(canon_root, install_dir, rel_parent)?;
    let parent = install_dir.join(rel_parent);
    fs::create_dir_all(&parent)?;
    let canon_parent = fs::canonicalize(&parent)?;
    if !canon_parent.starts_with(canon_root) {
        return Err(NebulaError::Protocol(format!(
            "destination directory {} resolves outside the install directory",
            parent.display()
        )));
    }
    Ok(canon_parent)
}

/// Validate a relative symlink target against the link's *canonical* parent directory.
///
/// `..` components are only accepted as a leading prefix: once a normal component has been seen,
/// a later `..` would be resolved physically through whatever that component points to, which a
/// lexical depth count cannot model (e.g. `a/..` where `a` is itself a symlink).
pub(super) fn validate_relative_symlink_target(
    canon_root: &Path,
    canon_parent: &Path,
    target: &str,
) -> Result<(), NebulaError> {
    if target.is_empty() || target.contains('\0') {
        return Err(NebulaError::Protocol(
            "symlink target is empty or contains null byte".into(),
        ));
    }
    let target_path = Path::new(target);
    if target_path.is_absolute() {
        return Err(NebulaError::Protocol(format!(
            "symlink target must be relative: {target}"
        )));
    }
    let rel_parent = canon_parent.strip_prefix(canon_root).map_err(|_| {
        NebulaError::Protocol("symlink destination escapes install directory".into())
    })?;
    let mut depth: usize = rel_parent
        .components()
        .filter(|c| matches!(c, Component::Normal(_)))
        .count();
    let mut seen_normal = false;
    for comp in target_path.components() {
        match comp {
            Component::CurDir => {}
            Component::Normal(_) => {
                seen_normal = true;
                depth += 1;
            }
            Component::ParentDir => {
                if seen_normal {
                    return Err(NebulaError::Protocol(format!(
                        "symlink target may only use '..' as a leading prefix: {target}"
                    )));
                }
                if depth == 0 {
                    return Err(NebulaError::Protocol(format!(
                        "symlink target escapes install directory: {target}"
                    )));
                }
                depth -= 1;
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(NebulaError::Protocol(format!(
                    "symlink target must be relative: {target}"
                )));
            }
        }
    }
    Ok(())
}

/// Call it through `FileChange::remove_obsolete`, so that the caller has decided
/// whether the game has to be marked.
pub(super) fn remove_obsolete_files(
    install_dir: &Path,
    prev_files: &[String],
    new_files: &[String],
) -> usize {
    let new_set: HashSet<&str> = new_files.iter().map(String::as_str).collect();
    let by_lowercase: HashMap<_, _> = new_files.iter().map(|p| (p.to_lowercase(), p)).collect();
    let mut files_removed = 0usize;
    for old_rel in prev_files {
        if new_set.contains(old_rel.as_str()) {
            continue;
        }
        let Ok(clean) = sanitize_depot_path(old_rel) else {
            continue;
        };
        let abs = install_dir.join(&clean);
        let Ok(meta) = fs::symlink_metadata(&abs) else {
            continue;
        };
        let respelled = by_lowercase.get(&old_rel.to_lowercase());
        // Both spellings can lead to one file, through a linked folder or on a disk
        // that ignores case.
        let is_kept = respelled
            .and_then(|new_rel| fs::symlink_metadata(install_dir.join(new_rel)).ok())
            .is_some_and(|kept| (kept.dev(), kept.ino()) == (meta.dev(), meta.ino()));
        if is_kept || !(meta.is_file() || meta.file_type().is_symlink()) {
            continue;
        }
        if fs::remove_file(&abs).is_ok() {
            files_removed += 1;
            if respelled.is_some() {
                // An empty folder with the old spelling could hide the one in use.
                for folder in clean.ancestors().skip(1).filter(|f| *f != Path::new("")) {
                    if fs::remove_dir(install_dir.join(folder)).is_err() {
                        break;
                    }
                }
            }
        }
    }
    files_removed
}

pub(super) fn hash_file_md5(
    path: &Path,
    cancel_flag: Option<&AtomicBool>,
) -> Result<String, NebulaError> {
    let mut file = File::open(path)?;
    let mut hasher = Md5::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        if cancel_flag.is_some_and(|c| c.load(Ordering::Relaxed)) {
            return Err(NebulaError::Cancelled);
        }
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_encode(&hasher.finalize()))
}

/// How much larger the file at `path` gets. A link counts as no file.
pub(super) fn growth_of(path: &Path, new_size: u64) -> u64 {
    let now = fs::symlink_metadata(path)
        .ok()
        .filter(|meta| meta.is_file());
    new_size.saturating_sub(now.map_or(0, |meta| meta.len()))
}
