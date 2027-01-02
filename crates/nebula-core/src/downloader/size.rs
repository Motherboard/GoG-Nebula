//! How large an update is, from GOG's file lists and the sizes of the installed
//! files, so that it can be said before anything is read or downloaded.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::manifest::{kept_info_file, DepotChunk, DepotManifestEnvelope};

use super::depot::{merge_depots, small_files_container, unify_path_case, FileSpec};
use super::fs_safety::{available_space, growth_of};
use super::mojosetup::downloaded_size;
use super::patch::Patches;
use super::staging::{chunk_name, Staging};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpdateSize {
    /// Compressed, as it is downloaded.
    pub download: u64,
    /// How much larger the installed files get. Files that shrink do not count.
    /// For Linux installers it is the room to unpack them, which takes at least
    /// their own size.
    pub growth: u64,
    /// Room for the largest patched file beside the old one.
    pub patching: u64,
    /// Linux installers must be downloaded first.
    pub can_update_in_place: bool,
    /// Whether all of `download` is already there.
    pub is_downloaded: bool,
}

impl UpdateSize {
    /// What installing takes once everything is downloaded.
    pub(super) fn room_to_install(self) -> u64 {
        self.growth.saturating_add(self.patching)
    }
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
    let download_first = size.download.saturating_add(size.room_to_install());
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

/// A patch for a file, and what it takes.
pub(super) struct PatchCost<'a> {
    pub(super) chunks: &'a [DepotChunk],
    /// What is downloaded without the patch.
    pub(super) instead_of: Vec<&'a DepotChunk>,
    /// Room for the new file beside the old one.
    pub(super) beside: u64,
}

/// The `beside` up to which there is room for patched files. Without room for the
/// update even then it is 0, because an update in place uses no patches. But if
/// everything is already downloaded, the update waits for room to install it.
pub(super) fn room_beside<'a>(
    install_dir: &Path,
    other_chunks: impl Iterator<Item = &'a DepotChunk> + Clone,
    mut patches: Vec<PatchCost<'a>>,
    growth: u64,
) -> Result<u64, NebulaError> {
    if patches.is_empty() {
        return Ok(0);
    }
    let staging = Staging::new(install_dir);
    let room = available_space(install_dir)?.saturating_add(staging.size());
    let chunks = patches.iter().flat_map(|patch| patch.chunks);
    let mut all_chunks = other_chunks.clone().chain(chunks);
    let is_downloaded = all_chunks.all(|chunk| staging.seems_to_have(chunk));
    let largest = patches.iter().map(|patch| patch.beside).max();
    let mut downloads = Downloads::default();
    other_chunks.for_each(|chunk| downloads.add(chunk));
    for patch in &patches {
        patch.chunks.iter().for_each(|chunk| downloads.add(chunk));
    }
    // Giving up the largest file first makes the most room.
    patches.sort_by_key(|patch| patch.beside);
    while let Some(next) = patches.pop() {
        let needed = downloads.size.saturating_add(growth);
        if needed.saturating_add(next.beside) <= room {
            return Ok(next.beside);
        }
        next.chunks.iter().for_each(|c| downloads.remove(c));
        next.instead_of.iter().for_each(|c| downloads.add(c));
    }
    Ok(largest.filter(|_| is_downloaded).unwrap_or(0))
}

/// Counts equal chunks once, as they are downloaded once.
#[derive(Default)]
struct Downloads {
    uses: HashMap<String, usize>,
    size: u64,
}

impl Downloads {
    fn add(&mut self, chunk: &DepotChunk) {
        let uses = self.uses.entry(chunk_name(chunk)).or_default();
        if *uses == 0 {
            self.size = self.size.saturating_add(chunk.compressed_size);
        }
        *uses += 1;
    }

    fn remove(&mut self, chunk: &DepotChunk) {
        if let Some(uses) = self.uses.get_mut(&chunk_name(chunk)) {
            *uses -= 1;
            if *uses == 0 {
                self.size = self.size.saturating_sub(chunk.compressed_size);
            }
        }
    }
}

/// Counts what the updater downloads if the files that are there are as `old` says: a
/// chunk is reused only at its own place in its own file.
pub(super) fn update_size(
    install_dir: &Path,
    gog_id: &str,
    os: GameOs,
    old: &mut [(String, DepotManifestEnvelope)],
    new: &mut [(String, DepotManifestEnvelope)],
    patches: &Patches,
) -> Result<UpdateSize, NebulaError> {
    unify_path_case(install_dir, os, old)?;
    unify_path_case(install_dir, os, new)?;
    let kept = kept_info_file(install_dir, gog_id);
    let old = merge_depots(old)?.files;
    let new_files = merge_depots(new)?.files;

    let mut size = UpdateSize {
        download: 0,
        growth: 0,
        patching: 0,
        can_update_in_place: true,
        is_downloaded: true,
    };
    let mut chunks = Vec::new();
    let mut patched = Vec::new();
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
        let changed = chunks_at(file).zip(&file.chunks);
        let changed = changed.filter(|(place, _)| !chunks_before.contains(place));
        let changed: Vec<_> = changed.map(|(_, chunk)| chunk).collect();
        let patch = before.and_then(|before| {
            let (source, target) = (before.md5.as_ref()?, file.md5.as_ref()?);
            let instead_of = changed.iter().copied();
            patches.choose(source, target, instead_of, install_dir, &on_disk)
        });
        match patch {
            Some(patch) => patched.push(PatchCost {
                chunks: &patch.chunks,
                instead_of: changed,
                beside: file.size() - growth,
            }),
            None => chunks.extend(changed),
        }
    }
    for depot in small_files_changed {
        chunks.extend(small_files_container(&new[depot].1)?);
    }

    let costs = patched.iter().map(|patch| PatchCost {
        instead_of: patch.instead_of.clone(),
        ..*patch
    });
    let other_chunks = chunks.iter().copied();
    size.patching = room_beside(install_dir, other_chunks, costs.collect(), size.growth)?;
    for patch in patched {
        if patch.beside <= size.patching {
            chunks.extend(patch.chunks);
        } else {
            chunks.extend(patch.instead_of);
        }
    }
    let staging = Staging::new(install_dir);
    let mut counted = HashSet::new();
    for chunk in chunks {
        if counted.insert(chunk_name(chunk)) {
            size.download = size.download.saturating_add(chunk.compressed_size);
            size.is_downloaded &= staging.seems_to_have(chunk);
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
