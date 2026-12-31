//! How large an update is, from GOG's file lists and the sizes of the installed
//! files, so that it can be said before anything is read or downloaded.

use std::collections::HashSet;
use std::fs;
use std::path::Path;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::{AppConfig, GameOs};
use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{
    read_local_build_info, BuildItem, DepotChunk, DepotManifestEnvelope, LocalBuildInfo,
    SmallFilesContainer,
};

use super::delta::{merge_depots, FileSpec};
use super::fs_safety::available_space;
use super::gen2::{fetch_build_and_depots, kept_info_file};
use super::ops::fetch_builds;
use super::staging::{chunk_name, Staging};
use super::{mojosetup, product_ids_for_local};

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

/// `staged`: bytes that are already downloaded.
pub fn room_for(size: &UpdateSize, staged: u64, available: u64) -> Room {
    let download_first = size.download.saturating_add(size.growth);
    let without_staged = available.saturating_add(staged);
    if without_staged >= download_first {
        Room::Enough
    } else if without_staged >= size.growth {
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
    Ok(
        match room_for(size, staged, available_space(install_dir)?) {
            Room::OnlyInPlace { available } if !can_update_in_place => Room::TooLittle {
                required: size
                    .download
                    .saturating_add(size.growth)
                    .saturating_sub(staged),
                available,
            },
            room => room,
        },
    )
}

type Depots = Vec<(String, DepotManifestEnvelope)>;

/// About how large an update is: files that were changed since the installation
/// add to it. `None` if GOG does not say.
pub async fn estimate_update_size(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: Option<&AuthTokens>,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> Result<Option<UpdateSize>, NebulaError> {
    let game = config.get_game(slug)?;
    let (Some(gog_id), Some(install_dir)) = (game.gog_id.as_deref(), game.resolve_install_dir())
    else {
        return Ok(None);
    };
    let is_owned = gog_id.parse().is_ok_and(|id| owned_ids.contains(&id));
    let Some(local) = read_local_build_info(&install_dir, gog_id)?.filter(|_| is_owned) else {
        return Ok(None);
    };
    let lang = local.language.as_deref().unwrap_or("en-US");
    let include_dlcs = local.include_dlcs.unwrap_or(true);

    let builds = fetch_builds(library_client, gog_id, game.os).await?;
    let Some(latest) = LibraryClient::select_latest_public_build(&builds) else {
        let Some(tokens) = tokens.filter(|_| game.os == GameOs::Linux) else {
            return Ok(None);
        };
        let download = mojosetup::download_size(
            library_client,
            gog_id,
            owned_ids,
            lang,
            include_dlcs,
            tokens,
            auth_refresher,
        )
        .await?;
        return Ok(download.map(|download| UpdateSize {
            download,
            growth: 0,
        }));
    };

    let (installed, (new_build, new, _)) = tokio::try_join!(
        installed_depots(library_client, gog_id, &builds, &local, owned_ids),
        fetch_build_and_depots(library_client, &latest.link, owned_ids, lang, include_dlcs),
    )?;
    let Some(installed) = installed else {
        return Ok(None);
    };
    let gog_id = gog_id.to_string();
    tokio::task::spawn_blocking(move || {
        let container = new_build.small_files_container.as_ref();
        update_size(&install_dir, &gog_id, &installed, &new, container).map(Some)
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update size task failed: {e}")))?
}

/// What the installed build consists of. `None` if GOG no longer lists it.
pub(super) async fn installed_depots(
    library_client: &LibraryClient,
    gog_id: &str,
    builds: &[BuildItem],
    local: &LocalBuildInfo,
    owned_ids: &HashSet<u64>,
) -> Result<Option<Depots>, NebulaError> {
    let Some(build) = builds
        .iter()
        .find(|b| b.build_id == local.build_id && b.generation == 2)
    else {
        return Ok(None);
    };
    let (_, depots, _) = fetch_build_and_depots(
        library_client,
        &build.link,
        &product_ids_for_local(gog_id, local, owned_ids),
        local.language.as_deref().unwrap_or("en-US"),
        local.include_dlcs.unwrap_or(true),
    )
    .await?;
    Ok(Some(depots))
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

/// How much larger the file at `path` gets. A link counts as no file.
pub(super) fn growth_of(path: &Path, new_size: u64) -> u64 {
    let now = fs::symlink_metadata(path)
        .ok()
        .filter(|meta| meta.is_file());
    new_size.saturating_sub(now.map_or(0, |meta| meta.len()))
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
