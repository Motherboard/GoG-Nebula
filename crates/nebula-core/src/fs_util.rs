use std::fs::{self, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(unix)]
use std::time::{Duration, Instant};

static ATOMIC_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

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
        // Some filesystems (e.g. certain network/virtual mounts) reject fsync on directories.
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => Ok(()),
        Err(e) => Err(e),
    }
}

fn write_file_atomic_inner(
    path: &Path,
    bytes: &[u8],
    default_name: &str,
    private: bool,
) -> io::Result<()> {
    let parent = ensure_parent_dir(path, private)?;
    let seq = ATOMIC_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(default_name);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> io::Result<()> {
        {
            let mut file = if private {
                let mut opts = OpenOptions::new();
                opts.write(true).create_new(true);
                #[cfg(unix)]
                opts.mode(0o600);
                let file = opts.open(&tmp_path)?;
                #[cfg(unix)]
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
                file
            } else {
                fs::File::create(&tmp_path)?
            };
            file.write_all(bytes)?;
            file.sync_all()?;
        }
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

/// Atomically writes `bytes` to `path` via a sibling temporary file, fsyncing
/// the temporary file before renaming it into place.
pub fn write_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_file_atomic_inner(path, bytes, "file", false)
}

/// Atomically writes sensitive `bytes` (such as auth tokens) to `path` with
/// `0o700` parent creation and `0o600` file permissions via `create_new`.
pub fn write_file_atomic_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_file_atomic_inner(path, bytes, "file", true)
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
