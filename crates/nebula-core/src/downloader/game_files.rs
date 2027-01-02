//! Keeps a game safe while its files change, also if the program dies. In order:
//!
//! 1. Lock the game ([`GameFiles::lock`]), so that nobody plays or changes it.
//! 2. Get everything that can still fail, such as the download links.
//! 3. Mark the game as unfinished ([`GameFiles::begin_change`]), so that it is not
//!    started with missing or mixed files. A change that cannot break a game that
//!    works needs no mark ([`GameFiles::begin_unmarked_change`]).
//! 4. Change the files. What writes them needs the [`FileChange`] from step 3.
//! 5. Record the version, wait until everything is on the disk, remove the mark and
//!    delete the downloaded pieces ([`FileChange::finish`]).
//!
//! If step 4 or 5 fails, the mark stays until a later update, installation or
//! Verify gets to the end.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tracing::warn;

use crate::error::NebulaError;
use crate::fs_util::sync_disk_of;
use crate::game_lock::GameLock;
use crate::manifest::{
    save_install_record_atomic, update_goggame_info_build_id, InstallRecord, InstallSource,
};
use crate::update_marker::{clear_update_unfinished, mark_update_unfinished, update_is_unfinished};

use super::fs_safety::remove_obsolete_files;
use super::staging::Staging;

/// The folder of a game that is locked as long as this or a copy of it exists.
#[derive(Clone)]
pub(super) struct GameFiles {
    dir: PathBuf,
    _lock: Arc<GameLock>,
}

/// Permission to change the files of a game. To get one, the caller has to decide
/// whether the game can still be played if the change is cut off.
#[must_use = "the game can stay marked until it is finished"]
pub(super) struct FileChange {
    files: GameFiles,
}

impl GameFiles {
    /// Fails at once if the game is in use.
    pub(super) async fn lock(dir: PathBuf, name: &str) -> Result<Self, NebulaError> {
        let name = name.to_string();
        tokio::task::spawn_blocking(move || {
            let _lock = Arc::new(GameLock::acquire(&dir, &name)?);
            Ok(Self { dir, _lock })
        })
        .await
        .map_err(|e| NebulaError::Download(format!("game lock task failed: {e}")))?
    }

    pub(super) fn dir(&self) -> &Path {
        &self.dir
    }

    /// Whether an earlier change was cut off.
    pub(super) fn is_unfinished(&self) -> bool {
        update_is_unfinished(&self.dir)
    }

    /// Call this as late as possible: from here on the game cannot be played until
    /// [`FileChange::finish`] has succeeded.
    pub(super) fn begin_change(&self) -> Result<FileChange, NebulaError> {
        mark_update_unfinished(&self.dir)?;
        Ok(self.begin_unmarked_change())
    }

    pub(super) async fn begin_change_async(&self) -> Result<FileChange, NebulaError> {
        let files = self.clone();
        tokio::task::spawn_blocking(move || files.begin_change())
            .await
            .map_err(|e| NebulaError::Download(format!("update marker task failed: {e}")))?
    }

    /// Only for changes that cannot break a game that works, like a repair that writes
    /// nothing but missing and damaged parts.
    pub(super) fn begin_unmarked_change(&self) -> FileChange {
        FileChange {
            files: self.clone(),
        }
    }
}

/// What an installation replaces. `None` if the record is broken or of another game,
/// whose files are not obsolete.
pub(super) fn record_of_product(
    before: Result<Option<InstallRecord>, NebulaError>,
    product_id: &str,
) -> Option<InstallRecord> {
    let record = before.ok().flatten();
    record.filter(|record| record.product_id == product_id)
}

fn save_record(dir: &Path, record: &InstallRecord) -> Result<(), NebulaError> {
    save_install_record_atomic(dir, record)?;
    if record.source == InstallSource::Gen2 {
        // Nebula reads the record first, so the game is complete without this.
        let gog_id = &record.product_id;
        if let Err(e) = update_goggame_info_build_id(dir, gog_id, &record.build_id) {
            warn!("could not update the build in goggame-{gog_id}.info: {e}");
        }
    }
    Ok(())
}

impl FileChange {
    pub(super) fn dir(&self) -> &Path {
        self.files.dir()
    }

    /// Deletes the files that only the version before had. Returns how many.
    pub(super) async fn remove_obsolete(
        &self,
        before: Option<InstallRecord>,
        now: &[String],
    ) -> Result<usize, NebulaError> {
        let Some(before) = before else {
            return Ok(0);
        };
        let (files, now) = (self.files.clone(), now.to_vec());
        tokio::task::spawn_blocking(move || remove_obsolete_files(files.dir(), &before.files, &now))
            .await
            .map_err(|e| NebulaError::Download(format!("obsolete cleanup task failed: {e}")))
    }

    /// Call this once the files belong to one version. `record` describes it, unless
    /// it is the one that is already recorded. The game stays locked as long as the
    /// result exists.
    pub(super) async fn finish(
        self,
        record: Option<&InstallRecord>,
    ) -> Result<GameFiles, NebulaError> {
        let record = record.cloned();
        tokio::task::spawn_blocking(move || {
            let dir = self.dir();
            if let Some(record) = &record {
                save_record(dir, record)?;
            }
            if self.files.is_unfinished() {
                // Else a power cut could leave old content in files without the mark.
                sync_disk_of(dir)?;
                clear_update_unfinished(dir)?;
            }
            if let Err(e) = Staging::new(dir).clear() {
                warn!("could not delete the downloaded update: {e}");
            }
            Ok(self.files)
        })
        .await
        .map_err(|e| NebulaError::Download(format!("update cleanup task failed: {e}")))?
    }

    /// For tests of single steps in a folder that is not a whole game.
    #[cfg(test)]
    pub(super) async fn of_test_dir(dir: &Path) -> Self {
        let files = GameFiles::lock(dir.to_path_buf(), "Test Folder").await;
        files.unwrap().begin_unmarked_change()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::config::GameOs;
    use crate::downloader::test_support::{make_chunk, unique_test_dir};
    use crate::game_lock::ensure_game_is_free;
    use crate::manifest::{load_install_record, INSTALL_RECORD_FILE};

    fn record() -> InstallRecord {
        InstallRecord {
            product_id: "100".into(),
            build_id: "2".into(),
            version_name: "2.0".into(),
            os: GameOs::Windows,
            language: "en-US".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec![],
            file_md5s: BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn test_a_game_is_finished_only_when_its_version_is_recorded() {
        let dir = unique_test_dir("game_files_finish");
        let files = GameFiles::lock(dir.clone(), "Stub Game").await.unwrap();
        let staging = Staging::new(&dir);
        let (chunk, packed) = make_chunk(b"content");
        staging.store(&chunk, &packed).unwrap();
        let change = files.begin_change_async().await.unwrap();
        // A folder in its place keeps the record from being written.
        std::fs::create_dir(dir.join(INSTALL_RECORD_FILE)).unwrap();

        assert!(change.finish(Some(&record())).await.is_err());
        assert!(files.is_unfinished());
        assert!(staging.has(&chunk));

        std::fs::remove_dir(dir.join(INSTALL_RECORD_FILE)).unwrap();
        let change = files.begin_change().unwrap();
        change.finish(Some(&record())).await.unwrap();
        assert!(!files.is_unfinished());
        assert!(!staging.has(&chunk));
        let recorded = load_install_record(&dir).unwrap().unwrap();
        assert_eq!(recorded.build_id, "2");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_a_game_stays_locked_while_its_files_change() {
        let dir = unique_test_dir("game_files_lock");
        let files = GameFiles::lock(dir.clone(), "Stub Game").await.unwrap();
        let change = files.begin_unmarked_change();
        assert!(!files.is_unfinished());

        drop(files);
        assert!(ensure_game_is_free(&dir, "Stub Game").is_err());
        let files = change.finish(None).await.unwrap();
        assert!(ensure_game_is_free(&dir, "Stub Game").is_err());
        drop(files);
        ensure_game_is_free(&dir, "Stub Game").unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
