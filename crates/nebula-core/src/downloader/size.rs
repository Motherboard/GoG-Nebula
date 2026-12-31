//! How large an update is, from GOG's file lists and the sizes of the installed
//! files, so that it can be said before anything is read or downloaded.

use std::collections::HashSet;
use std::path::Path;

use crate::error::NebulaError;
use crate::manifest::{kept_info_file, DepotChunk, DepotManifestEnvelope, SmallFilesContainer};

use super::depot::{merge_depots, FileSpec};
use super::fs_safety::{available_space, growth_of};
use super::staging::{chunk_name, Staging};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UpdateSize {
    /// Compressed, as it is downloaded.
    pub download: u64,
    /// How much larger the installed files get. Files that shrink do not count.
    /// 0 for Linux installers, where it is not known.
    pub growth: u64,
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

/// `staged`: bytes that are already downloaded. Once that is everything, updating in
/// place is not offered, because it would download it all again.
pub fn room_for(size: &UpdateSize, staged: u64, available: u64, can_update_in_place: bool) -> Room {
    let download_first = size.download.saturating_add(size.growth);
    let without_staged = available.saturating_add(staged);
    if without_staged >= download_first {
        Room::Enough
    } else if can_update_in_place && staged < size.download && without_staged >= size.growth {
        Room::OnlyInPlace { available }
    } else {
        Room::TooLittle {
            required: download_first - staged,
            available,
        }
    }
}

/// The same for a game on disk. Linux installers cannot be updated in place.
pub fn room_for_update(
    install_dir: &Path,
    size: &UpdateSize,
    can_update_in_place: bool,
) -> Result<Room, NebulaError> {
    let staged = Staging::new(install_dir).size();
    let available = available_space(install_dir)?;
    Ok(room_for(size, staged, available, can_update_in_place))
}

/// Counts what the updater downloads if the files are as `old` says: a chunk is
/// reused only at its own place in its own file.
pub(super) fn update_size(
    install_dir: &Path,
    gog_id: &str,
    old: &[(String, DepotManifestEnvelope)],
    new: &[(String, DepotManifestEnvelope)],
    new_small_files: Option<&SmallFilesContainer>,
) -> Result<UpdateSize, NebulaError> {
    let kept = kept_info_file(install_dir, gog_id);
    let old = merge_depots(old)?.files;
    let new = merge_depots(new)?.files;

    let mut size = UpdateSize::default();
    let mut counted = HashSet::new();
    let mut count = |chunk: &DepotChunk| match counted.insert(chunk_name(chunk)) {
        true => chunk.compressed_size,
        false => 0,
    };
    let mut small_files_changed = false;
    for (path, file) in &new {
        if kept.as_ref() == Some(path) {
            continue;
        }
        let before = old.get(path);
        let growth = growth_of(&install_dir.join(path), file.size());
        size.growth = size.growth.saturating_add(growth);
        if before.is_some_and(|before| same_content(before, file)) {
            continue;
        }
        if file.sfc_ref.is_some() {
            small_files_changed = true;
            continue;
        }
        let chunks_before: HashSet<_> = before.into_iter().flat_map(chunks_at).collect();
        for (place, chunk) in chunks_at(file).zip(&file.chunks) {
            if !chunks_before.contains(&place) {
                size.download = size.download.saturating_add(count(chunk));
            }
        }
    }
    if let Some(container) = new_small_files.filter(|_| small_files_changed) {
        for chunk in &container.chunks {
            size.download = size.download.saturating_add(count(chunk));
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
