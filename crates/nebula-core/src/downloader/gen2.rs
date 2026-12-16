use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};

use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{select_depots, DepotManifestEnvelope};

use super::delta::DeltaPlan;

pub(super) async fn fetch_selected_depots(
    library_client: &LibraryClient,
    build_manifest: &crate::manifest::BuildManifest,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Result<(Vec<(String, DepotManifestEnvelope)>, Vec<String>), NebulaError> {
    let selected = select_depots(build_manifest, owned_ids, language, include_dlcs);
    let mut depots = Vec::with_capacity(selected.len() + 1);
    let mut installed_dlcs = BTreeSet::new();

    for dref in selected {
        if dref.product_id != build_manifest.base_product_id {
            installed_dlcs.insert(dref.product_id.clone());
        }
        let env = library_client.fetch_depot_manifest(&dref.manifest).await?;
        depots.push((dref.product_id.clone(), env));
    }

    if let Some(ref offline) = build_manifest.offline_depot {
        let pid = offline
            .product_id
            .clone()
            .unwrap_or_else(|| build_manifest.base_product_id.clone());
        if let Ok(env) = library_client.fetch_depot_manifest(&offline.manifest).await {
            depots.push((pid, env));
        }
    }

    Ok((depots, installed_dlcs.into_iter().collect()))
}

/// Prevent `offlineDepot` from overwriting an existing customized `goggame-<id>.info`
/// (e.g., custom `playTasks` launching `bin/bg3_dx11.exe` directly) during update/verify,
/// while keeping it in `tracked_relative_paths` so obsolete-file cleanup never removes it.
pub(super) fn preserve_existing_goggame_info(
    install_dir: &Path,
    gog_id: &str,
    plan: &mut DeltaPlan,
) {
    let info_rel = PathBuf::from(format!("goggame-{gog_id}.info"));
    if !install_dir.join(&info_rel).is_file() {
        return;
    }
    let mut skipped_comp_bytes = 0u64;
    plan.chunks_to_download.retain(|c| {
        if c.rel_path == info_rel {
            skipped_comp_bytes = skipped_comp_bytes.saturating_add(c.chunk.compressed_size);
            false
        } else {
            true
        }
    });
    plan.bytes_to_download = plan.bytes_to_download.saturating_sub(skipped_comp_bytes);
    plan.sfc_files_needed.retain(|sf| sf.rel_path != info_rel);
    plan.files.retain(|f| f.rel_path != info_rel);
}
