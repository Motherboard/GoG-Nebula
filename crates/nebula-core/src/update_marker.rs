//! Remembers that something began to change a game's files, so that a game is not
//! started while they are incomplete.

use std::path::Path;

use crate::error::NebulaError;
use crate::fs_util::write_file_atomic;

const UNFINISHED_UPDATE_FILE: &str = ".nebula-update-unfinished";

/// Whether an update of this game began to change its files and did not end.
pub fn update_is_unfinished(install_dir: &Path) -> bool {
    install_dir.join(UNFINISHED_UPDATE_FILE).exists()
}

/// Call this before an update changes the first file. It is on disk when this
/// returns, so it also survives a power cut.
pub(crate) fn mark_update_unfinished(install_dir: &Path) -> Result<(), NebulaError> {
    write_file_atomic(&install_dir.join(UNFINISHED_UPDATE_FILE), b"")?;
    Ok(())
}

/// Call this once all files and the install record belong to one version again.
pub(crate) fn clear_update_unfinished(install_dir: &Path) -> Result<(), NebulaError> {
    match std::fs::remove_file(install_dir.join(UNFINISHED_UPDATE_FILE)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

pub(crate) async fn mark_update_unfinished_async(install_dir: &Path) -> Result<(), NebulaError> {
    let dir = install_dir.to_path_buf();
    tokio::task::spawn_blocking(move || mark_update_unfinished(&dir))
        .await
        .map_err(|e| NebulaError::Download(format!("update marker task failed: {e}")))?
}
