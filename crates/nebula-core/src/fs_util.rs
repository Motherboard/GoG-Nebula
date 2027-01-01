use std::collections::hash_map::RandomState;
use std::fs::{self, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
#[cfg(unix)]
use std::time::{Duration, Instant};

static ATOMIC_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
static PROCESS_NONCE: OnceLock<u64> = OnceLock::new();
const MAX_TMP_CREATE_ATTEMPTS: usize = 16;

fn process_nonce() -> u64 {
    *PROCESS_NONCE.get_or_init(|| {
        let mut h = RandomState::new().build_hasher();
        h.write_u32(std::process::id());
        h.finish()
    })
}

fn temp_file_path(parent: &Path, file_name: &str, seq: u64) -> PathBuf {
    parent.join(format!(
        ".{file_name}.tmp.{}.{:016x}.{seq}",
        std::process::id(),
        process_nonce()
    ))
}

fn create_unique_temp_file(
    parent: &Path,
    file_name: &str,
    #[cfg_attr(not(unix), allow(unused_variables))] private: bool,
    counter: &AtomicU64,
) -> io::Result<(fs::File, PathBuf)> {
    for _ in 0..MAX_TMP_CREATE_ATTEMPTS {
        let seq = counter.fetch_add(1, Ordering::Relaxed);
        let tmp_path = temp_file_path(parent, file_name, seq);
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if private {
            opts.mode(0o600);
        }
        match opts.open(&tmp_path) {
            Ok(file) => {
                #[cfg(unix)]
                if private {
                    if let Err(e) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
                        drop(file);
                        let _ = fs::remove_file(&tmp_path);
                        return Err(e);
                    }
                }
                return Ok((file, tmp_path));
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("could not allocate a unique temporary file for {file_name}"),
    ))
}

fn ensure_parent_dir(path: &Path, private: bool) -> io::Result<&Path> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "path has no parent directory")
        })?;
    if !parent.exists() {
        if private {
            #[cfg(unix)]
            {
                fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(parent)?;
            }
            #[cfg(not(unix))]
            {
                fs::create_dir_all(parent)?;
            }
        } else {
            fs::create_dir_all(parent)?;
        }
    }
    Ok(parent)
}

#[cfg(unix)]
fn sync_parent_dir(parent: &Path) -> io::Result<()> {
    let dir = fs::File::open(parent)?;
    match dir.sync_all() {
        Ok(()) => Ok(()),
        // Some filesystems (e.g. certain FUSE or network mounts) do not support fsync on directories.
        Err(e)
            if e.kind() == io::ErrorKind::Unsupported
                || matches!(
                    e.raw_os_error(),
                    Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)
                ) =>
        {
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn write_file_atomic_with_counter(
    path: &Path,
    bytes: &[u8],
    default_name: &str,
    private: bool,
    counter: &AtomicU64,
) -> io::Result<()> {
    let parent = ensure_parent_dir(path, private)?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(default_name);
    let (mut file, tmp_path) = create_unique_temp_file(parent, file_name, private, counter)?;

    let write_res = (|| -> io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return write_res;
    }
    #[cfg(unix)]
    sync_parent_dir(parent)?;
    Ok(())
}

/// Atomically writes `bytes` to `path` via a unique sibling temporary file,
/// fsyncing both the temporary file before rename and the parent directory
/// after rename.
pub fn write_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_file_atomic_with_counter(path, bytes, "file", false, &ATOMIC_TMP_COUNTER)
}

/// Atomically writes sensitive `bytes` (such as auth tokens) to `path` with
/// `0o700` parent creation and `0o600` file permissions via `create_new`,
/// fsyncing the file before rename and the parent directory after rename.
pub fn write_file_atomic_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_file_atomic_with_counter(path, bytes, "file", true, &ATOMIC_TMP_COUNTER)
}

/// Waits until everything written to the disk that holds `dir` is really on it.
/// One call for many files is faster than syncing each of them.
#[cfg(target_os = "linux")]
pub(crate) fn sync_disk_of(dir: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let dir = fs::File::open(dir)?;
    // SAFETY: `dir` holds a valid open descriptor during the call.
    if unsafe { libc::syncfs(dir.as_raw_fd()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn sync_disk_of(_dir: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) struct SiblingFileLock {
    _file: fs::File,
}

#[cfg(unix)]
impl Drop for SiblingFileLock {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        // SAFETY: `_file` holds a valid open descriptor until after `drop` returns.
        unsafe {
            libc::flock(self._file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

#[cfg(unix)]
pub(crate) enum LockWaitError {
    MissingParent,
    Timeout { lock_file: String },
    Aborted,
    Io(io::Error),
}

/// Acquires an exclusive advisory `flock` on a sibling lock file next to
/// `target_path` (`.<file_name>.<suffix>`) using non-blocking retries up to
/// `timeout`. The lock file is never unlinked so concurrent threads and
/// processes always synchronize on the same inode even while `target_path` is
/// atomically renamed or deleted.
#[cfg(unix)]
pub(crate) fn acquire_sibling_file_lock(
    target_path: &Path,
    default_name: &str,
    suffix: &str,
    timeout: Duration,
    poll_interval: Duration,
    abort_flag: Option<&AtomicBool>,
    create_parent: bool,
) -> Result<SiblingFileLock, LockWaitError> {
    use std::os::fd::AsRawFd;

    let parent = target_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or(LockWaitError::MissingParent)?;
    if create_parent {
        fs::create_dir_all(parent).map_err(LockWaitError::Io)?;
    }
    let file_name = target_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(default_name);
    let lock_file = format!(".{file_name}.{suffix}");
    let lock_path = parent.join(&lock_file);

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(LockWaitError::Io)?;
    let _ = file.set_permissions(fs::Permissions::from_mode(0o600));

    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: `file` is a valid open descriptor for the duration of the call.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(SiblingFileLock { _file: file });
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == io::ErrorKind::WouldBlock {
            if abort_flag.is_some_and(|f| f.load(Ordering::SeqCst)) {
                return Err(LockWaitError::Aborted);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(LockWaitError::Timeout { lock_file });
            }
            std::thread::sleep(poll_interval.min(deadline.saturating_duration_since(now)));
            continue;
        }
        return Err(LockWaitError::Io(err));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::unique_test_dir;

    #[test]
    fn test_write_file_atomic_private_recovers_from_stale_temp_file_collision() {
        let dir = unique_test_dir("fs_util_eexist");
        let target = dir.join("auth.json");
        let counter = AtomicU64::new(0);
        // Pre-create seq 0 deterministically with a test-local counter so
        // parallel tests cannot advance past the collision.
        let stale_tmp = temp_file_path(&dir, "auth.json", 0);
        fs::write(&stale_tmp, b"stale").unwrap();

        write_file_atomic_with_counter(&target, br#"{"ok":true}"#, "auth.json", true, &counter)
            .expect("atomic private write must recover from a pre-existing temp file");
        assert_eq!(
            counter.load(Ordering::Relaxed),
            2,
            "write must have collided on seq 0 and succeeded on seq 1"
        );
        assert_eq!(fs::read(&target).unwrap(), br#"{"ok":true}"#);
        assert!(
            stale_tmp.exists(),
            "recovery must pick a fresh temp name rather than deleting an unrelated file"
        );
        #[cfg(unix)]
        {
            let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Exhausting all MAX_TMP_CREATE_ATTEMPTS collisions returns AlreadyExists
        // without removing any pre-existing files.
        let exhaust_counter = AtomicU64::new(100);
        for seq in 100..(100 + MAX_TMP_CREATE_ATTEMPTS as u64) {
            fs::write(temp_file_path(&dir, "auth.json", seq), b"busy").unwrap();
        }
        let err = write_file_atomic_with_counter(
            &target,
            br#"{"ok":false}"#,
            "auth.json",
            true,
            &exhaust_counter,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(
            exhaust_counter.load(Ordering::Relaxed),
            100 + MAX_TMP_CREATE_ATTEMPTS as u64
        );
        assert_eq!(
            fs::read(&target).unwrap(),
            br#"{"ok":true}"#,
            "exhausted temp allocation must leave the existing target untouched"
        );
        for seq in 100..(100 + MAX_TMP_CREATE_ATTEMPTS as u64) {
            assert!(
                temp_file_path(&dir, "auth.json", seq).exists(),
                "exhausted temp allocation must not remove pre-existing files"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
