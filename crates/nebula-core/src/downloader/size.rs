//! How large an update is, from GOG's file lists and the sizes of the installed
//! files, so that it can be said before anything is read or downloaded.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::manifest::{kept_info_file, DepotChunk, DepotManifestEnvelope};

use super::depot::{merge_depots, small_files_container, unify_path_case, FileSpec};
use super::fs_safety::{available_space, growth_of};
use super::mojosetup::downloaded_size;
use super::staging::{chunk_name, Staging};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpdateSize {
    /// Compressed, as it is downloaded.
    pub download: u64,
    /// How much larger the installed files get. Files that shrink do not count.
    /// For Linux installers it is the room to unpack them, which takes at least
    /// their own size.
    pub growth: u64,
    /// Linux installers must be downloaded first.
    pub can_update_in_place: bool,
    /// Whether all of `download` is already there.
    pub is_downloaded: bool,
}

/// Which ways to update a game the free disk space allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Room {
    /// The update can be downloaded first, and cancelled until then.
    Enough,
    /// The game's files can only be changed directly.
    OnlyInPlace { available: u64 },
    /// `required` is what downloading first needs.
    TooLittle { required: u64, available: u64 },
}

/// `staged`: bytes on disk from this update or an earlier one, which all make room in
/// the end. Once the update is downloaded, updating in place is not offered, because it
/// would download it all again.
pub fn room_for(size: &UpdateSize, staged: u64, available: u64) -> Room {
    let download_first = size.download.saturating_add(size.growth);
    let without_staged = available.saturating_add(staged);
    if without_staged >= download_first {
        Room::Enough
    } else if size.can_update_in_place && !size.is_downloaded && without_staged >= size.growth {
        Room::OnlyInPlace { available }
    } else {
        Room::TooLittle {
            required: download_first - staged,
            available,
        }
    }
}

/// The same for a game on disk.
pub fn room_for_update(install_dir: &Path, size: &UpdateSize) -> Result<Room, NebulaError> {
    // The two ways to update keep their downloads apart.
    let staged = if size.can_update_in_place {
        Staging::new(install_dir).size()
    } else {
        downloaded_size(install_dir)
    };
    let available = available_space(install_dir)?;
    Ok(room_for(size, staged, available))
}

/// Counts what the updater downloads if the files that are there are as `old` says: a
/// chunk is reused only at its own place in its own file.
pub(super) fn update_size(
    install_dir: &Path,
    gog_id: &str,
    os: GameOs,
    old: &mut [(String, DepotManifestEnvelope)],
    new: &mut [(String, DepotManifestEnvelope)],
) -> Result<UpdateSize, NebulaError> {
    unify_path_case(install_dir, os, old)?;
    unify_path_case(install_dir, os, new)?;
    let kept = kept_info_file(install_dir, gog_id);
    let old = merge_depots(old)?.files;
    let new_files = merge_depots(new)?.files;

    let mut size = UpdateSize {
        download: 0,
        growth: 0,
        can_update_in_place: true,
        is_downloaded: true,
    };
    let staging = Staging::new(install_dir);
    let mut counted = HashSet::new();
    let mut count = |chunk: &DepotChunk| {
        if counted.insert(chunk_name(chunk)) {
            size.download = size.download.saturating_add(chunk.compressed_size);
            size.is_downloaded &= staging.seems_to_have(chunk);
        }
    };
    let mut small_files_changed = BTreeSet::new();
    for (path, file) in &new_files {
        if kept.as_ref() == Some(path) {
            continue;
        }
        let on_disk = install_dir.join(path);
        // The updater reuses only what is in a file at this path.
        let is_there = on_disk.symlink_metadata().is_ok_and(|meta| meta.is_file());
        let before = old.get(path).filter(|_| is_there);
        let growth = growth_of(&on_disk, file.size());
        size.growth = size.growth.saturating_add(growth);
        if before.is_some_and(|before| same_content(before, file)) {
            continue;
        }
        if file.sfc_ref.is_some() {
            small_files_changed.insert(file.depot);
            continue;
        }
        let chunks_before: HashSet<_> = before.into_iter().flat_map(chunks_at).collect();
        for (place, chunk) in chunks_at(file).zip(&file.chunks) {
            if !chunks_before.contains(&place) {
                count(chunk);
            }
        }
    }
    for depot in small_files_changed {
        for chunk in small_files_container(&new[depot].1)? {
            count(chunk);
        }
    }
    Ok(size)
}

fn same_content(old: &FileSpec, new: &FileSpec) -> bool {
    match (&old.md5, &new.md5) {
        (Some(old), Some(new)) => old.eq_ignore_ascii_case(new),
        _ => false,
    }
}

/// Each chunk's offset, size and MD5.
fn chunks_at(file: &FileSpec) -> impl Iterator<Item = (u64, u64, String)> + '_ {
    file.chunks.iter().scan(0, |offset, chunk| {
        let at = *offset;
        *offset += chunk.size;
        Some((at, chunk.size, chunk.md5.to_ascii_lowercase()))
    })
}
