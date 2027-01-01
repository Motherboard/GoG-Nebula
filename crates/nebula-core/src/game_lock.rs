//! Keeps two programs from working on the same game at once, such as updating it
//! in the window while it runs from a shortcut.

use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use tracing::warn;

use crate::error::NebulaError;
#[cfg(unix)]
use crate::fs_util::{acquire_sibling_file_lock, LockWaitError, SiblingFileLock};

/// Held while a game is installed, updated, verified or played. The system
/// releases it if the program dies.
pub(crate) struct GameLock {
    /// Missing if the folder cannot be locked, for example because it is
    /// read-only. That must not keep anyone from playing.
    #[cfg(unix)]
    _file: Option<SiblingFileLock>,
}

impl GameLock {
    /// Fails at once if the game is in use. The lock file `.nebula.lock` stays in
    /// the game's folder.
    #[cfg(unix)]
    pub(crate) fn acquire(install_dir: &Path, name: &str) -> Result<Self, NebulaError> {
        let locked = acquire_sibling_file_lock(
            &install_dir.join("nebula"),
            "nebula",
            "lock",
            Duration::ZERO,
            Duration::ZERO,
            None,
            false,
        );
        let problem = match locked {
            Ok(file) => return Ok(Self { _file: Some(file) }),
            Err(LockWaitError::Timeout { .. }) => {
                return Err(NebulaError::GameBusy {
                    name: name.to_string(),
                })
            }
            Err(LockWaitError::Io(e)) => e.to_string(),
            Err(LockWaitError::MissingParent | LockWaitError::Aborted) => {
                "no folder to lock".to_string()
            }
        };
        warn!("could not lock the folder of {name}: {problem}");
        Ok(Self { _file: None })
    }

    #[cfg(not(unix))]
    pub(crate) fn acquire(_install_dir: &Path, _name: &str) -> Result<Self, NebulaError> {
        Ok(Self {})
    }

    pub(crate) async fn acquire_async(
        install_dir: PathBuf,
        name: String,
    ) -> Result<Self, NebulaError> {
        tokio::task::spawn_blocking(move || Self::acquire(&install_dir, &name))
            .await
            .map_err(|e| NebulaError::Download(format!("game lock task failed: {e}")))?
    }
}

/// Fails with [`NebulaError::GameBusy`] if the game in this folder is in use now.
pub fn ensure_game_is_free(install_dir: &Path, name: &str) -> Result<(), NebulaError> {
    GameLock::acquire(install_dir, name).map(drop)
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::test_support::unique_test_dir;

    fn is_busy(dir: &Path) -> bool {
        match ensure_game_is_free(dir, "Stub Game") {
            Ok(()) => false,
            Err(NebulaError::GameBusy { name }) => {
                assert_eq!(name, "Stub Game");
                true
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline, "timed out: {what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn test_second_lock_is_refused_until_the_first_is_dropped() {
        let dir = unique_test_dir("game_lock_second");
        let first = GameLock::acquire(&dir, "Stub Game").unwrap();
        assert!(is_busy(&dir));
        drop(first);
        assert!(!is_busy(&dir));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_lock_of_a_killed_program_is_free() {
        let dir = unique_test_dir("game_lock_killed");
        let mut other = Command::new("flock")
            .arg(dir.join(".nebula.lock"))
            .args(["sleep", "60"])
            .stdout(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        wait_until("the other program holds the lock", || is_busy(&dir));

        // SAFETY: the group is the one that was just started above.
        unsafe { libc::kill(-(other.id() as i32), libc::SIGKILL) };
        other.wait().unwrap();
        wait_until("the lock is free again", || !is_busy(&dir));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_folder_that_cannot_be_locked_does_not_stop_the_game() {
        let dir = unique_test_dir("game_lock_unwritable");
        std::fs::create_dir(dir.join(".nebula.lock")).unwrap();
        assert!(!is_busy(&dir));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
