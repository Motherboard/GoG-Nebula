use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::sync::watch;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::{AppConfig, GameConfig, GameOs};
use crate::error::NebulaError;
use crate::library::{installer_matches_local, installer_version_key, LibraryCache, LibraryClient};
use crate::manifest::{
    detect_primary_executable_for_os, load_install_record, read_local_build_info,
    sanitize_depot_path, save_install_record_atomic, update_goggame_info_build_id, InstallRecord,
    InstallSource,
};

use super::delta::{execute_delta_plan, plan_delta_async};
use super::fs_safety::check_available_space;
use super::gen2::{fetch_selected_depots, preserve_existing_goggame_info};
use super::mojosetup::{
    collect_mojosetup_installers, download_and_extract_mojosetup_installer,
    verify_mojosetup_files_async,
};
use super::secure_link::make_secure_link_cache;
use super::{
    emit_phase, ConcurrencyMode, DownloadOptions, DownloadPhase, DownloadProgress, InstallSummary,
    UpdateOptions,
};

/// Launch customizations of an existing config entry to carry over on (re)install: `env` is
/// always kept, `args` only when the entry already belongs to the same GOG product.
fn existing_launch_overrides(
    config: &AppConfig,
    slug: &str,
    product_id: &str,
) -> (BTreeMap<String, String>, Vec<String>) {
    match config.games.get(slug) {
        Some(g) => {
            let same_product = g.gog_id.as_deref() == Some(product_id);
            (
                g.env.clone(),
                if same_product {
                    g.args.clone()
                } else {
                    Vec::new()
                },
            )
        }
        None => (BTreeMap::new(), Vec::new()),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn install_game<F: Future<Output = ()>>(
    config: &mut AppConfig,
    config_path: &Path,
    library_client: &LibraryClient,
    cache: &LibraryCache,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    id_or_slug: &str,
    dir_override: Option<&Path>,
    options: DownloadOptions,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let owned = cache
        .resolve_game(id_or_slug)
        .ok_or_else(|| NebulaError::GameNotFound(id_or_slug.to_string()))?;
    let product_id = owned.id.to_string();

    emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
    let builds = match library_client.fetch_builds(&product_id, options.os).await {
        Ok(b) => b,
        Err(_) if options.os == GameOs::Linux => Vec::new(),
        Err(e) => return Err(e),
    };
    let latest_opt = LibraryClient::select_latest_public_build(&builds);

    if latest_opt.is_none() && options.os == GameOs::Linux {
        let mut live_tokens = tokens.clone();
        let owned_ids = cache.owned_id_set();
        let (base_installer, dlc_installers, installed_dlcs) = collect_mojosetup_installers(
            library_client,
            &product_id,
            &owned_ids,
            &options.lang,
            options.include_dlcs,
            &mut live_tokens,
            auth_refresher,
        )
        .await?;

        let install_dir = config.resolve_install_container(&owned.slug, dir_override);
        let (mut bytes_downloaded, mut bytes_reused, mut extracted) =
            download_and_extract_mojosetup_installer(
                library_client,
                &base_installer,
                &install_dir,
                &mut live_tokens,
                auth_refresher,
                &progress_tx,
                &mut cancel,
            )
            .await?;

        for dlc in &dlc_installers {
            let (dl, reused, dlc_ext) = download_and_extract_mojosetup_installer(
                library_client,
                dlc,
                &install_dir,
                &mut live_tokens,
                auth_refresher,
                &progress_tx,
                &mut cancel,
            )
            .await?;
            bytes_downloaded = bytes_downloaded.saturating_add(dl);
            bytes_reused = bytes_reused.saturating_add(reused);
            extracted.tracked_files.extend(dlc_ext.tracked_files);
            extracted.file_md5s.extend(dlc_ext.file_md5s);
        }
        extracted.tracked_files = extracted
            .tracked_files
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        emit_phase(&progress_tx, DownloadPhase::Finalizing);
        let (build_key, version_name) = installer_version_key(&base_installer);
        let record = InstallRecord {
            product_id: product_id.clone(),
            build_id: build_key.clone(),
            version_name: version_name.clone(),
            os: GameOs::Linux,
            language: options.lang.clone(),
            source: InstallSource::MojoSetup,
            installer_id: Some(base_installer.id.clone()),
            include_dlcs: options.include_dlcs,
            installed_dlcs,
            files: extracted.tracked_files.clone(),
            file_md5s: extracted.file_md5s,
        };
        save_install_record_atomic(&install_dir, &record)?;

        let rel_paths: Vec<PathBuf> = extracted.tracked_files.iter().map(PathBuf::from).collect();
        let empty_flags: Vec<String> = Vec::new();
        let file_refs: Vec<(&PathBuf, &[String])> = rel_paths
            .iter()
            .map(|p| (p, empty_flags.as_slice()))
            .collect();
        let (exe, working_dir) =
            detect_primary_executable_for_os(&install_dir, &product_id, GameOs::Linux, &file_refs)
                .or_else(|| {
                    rel_paths
                        .first()
                        .map(|p| (install_dir.join(p), Some(install_dir.clone())))
                })
                .ok_or_else(|| {
                    NebulaError::Download(format!(
                        "MojoSetup installer for `{}` contained no extractable files",
                        owned.title
                    ))
                })?;

        let (existing_env, existing_args) =
            existing_launch_overrides(config, &owned.slug, &product_id);
        config.add_game(
            owned.slug.clone(),
            GameConfig {
                name: owned.title.clone(),
                gog_id: Some(product_id),
                os: GameOs::Linux,
                exe: exe.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(install_dir.clone()),
                working_dir,
                args: existing_args,
                env: existing_env,
            },
        );
        config.save_atomic(config_path)?;
        emit_phase(&progress_tx, DownloadPhase::Completed);

        return Ok(InstallSummary {
            slug: owned.slug.clone(),
            name: owned.title.clone(),
            build_id: build_key,
            version_name,
            install_dir,
            exe,
            bytes_downloaded,
            bytes_reused,
            files_removed: 0,
        });
    }

    let latest = latest_opt.ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "no public Gen 2 {} build found for `{}` ({product_id})",
            options.os.as_gog_os(),
            owned.title
        ))
    })?;

    let build_manifest = library_client.fetch_build_manifest(&latest.link).await?;
    let owned_ids = cache.owned_id_set();
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        &owned_ids,
        &options.lang,
        options.include_dlcs,
    )
    .await?;

    let container = config.resolve_install_container(&owned.slug, dir_override);
    let (install_dir, prefix) = match options.os {
        GameOs::Windows => {
            let folder_name = sanitize_depot_path(&build_manifest.install_directory)
                .unwrap_or_else(|_| PathBuf::from(&owned.slug));
            (
                container.join("drive_c").join("Games").join(folder_name),
                container.clone(),
            )
        }
        GameOs::Linux => (container.clone(), PathBuf::new()),
    };

    emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
    let plan = plan_delta_async(&install_dir, depots, &mut cancel).await?;
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    if options.os == GameOs::Windows {
        fs::create_dir_all(&container)?;
    }

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        options.concurrency,
        progress_tx.clone(),
        cancel,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::Finalizing);
    let record = InstallRecord {
        product_id: product_id.clone(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        os: options.os,
        language: options.lang.clone(),
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: options.include_dlcs,
        installed_dlcs,
        files: plan.tracked_relative_paths.clone(),
        file_md5s: BTreeMap::new(),
    };
    save_install_record_atomic(&install_dir, &record)?;
    let _ = update_goggame_info_build_id(&install_dir, &product_id, &latest.build_id)?;

    let depot_file_refs: Vec<(&PathBuf, &[String])> = plan
        .files
        .iter()
        .map(|f| (&f.rel_path, f.flags.as_slice()))
        .collect();
    let (exe, working_dir) =
        detect_primary_executable_for_os(&install_dir, &product_id, options.os, &depot_file_refs)
            .or_else(|| {
                plan.files
                    .first()
                    .map(|f| (install_dir.join(&f.rel_path), None))
            })
            .ok_or_else(|| {
                NebulaError::Download(format!(
                    "installed build {} contained no files",
                    latest.build_id
                ))
            })?;

    let (existing_env, existing_args) = existing_launch_overrides(config, &owned.slug, &product_id);
    config.add_game(
        owned.slug.clone(),
        GameConfig {
            name: owned.title.clone(),
            gog_id: Some(product_id),
            os: options.os,
            exe: exe.clone(),
            prefix,
            install_dir: Some(install_dir.clone()),
            working_dir,
            args: existing_args,
            env: existing_env,
        },
    );
    config.save_atomic(config_path)?;
    emit_phase(&progress_tx, DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: owned.slug.clone(),
        name: owned.title.clone(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        install_dir,
        exe,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed: 0,
    })
}

fn unresolved_install_dir_error(slug: &str, game: &GameConfig) -> NebulaError {
    NebulaError::Config(format!(
        "could not find the install directory for `{slug}`: no nebula-install.json, gameinfo or goggame-*.info within {} levels of {} — set `install_dir` in config.toml or re-run `gog-nebula add --slug {slug} --dir <game folder>`",
        crate::config::INSTALL_DIR_SEARCH_DEPTH,
        game.exe.display()
    ))
}

fn ensure_product_owned(
    slug: &str,
    gog_id: &str,
    owned_ids: &HashSet<u64>,
    context: &str,
) -> Result<(), NebulaError> {
    let product_id = gog_id.trim().parse::<u64>().map_err(|_| {
        NebulaError::Config(format!(
            "game `{slug}` has an invalid gog_id `{gog_id}` (expected a numeric GOG product ID)"
        ))
    })?;
    if !owned_ids.contains(&product_id) {
        return Err(NebulaError::Config(format!(
            "game `{slug}` (product {gog_id}) is not owned by the current GOG account ({context}) — run `gog-nebula library --refresh` if you recently purchased it"
        )));
    }
    Ok(())
}

/// Whether a prior install record already matches the requested language/DLC selection.
fn same_install_prefs(
    prior: &InstallRecord,
    lang: &str,
    include_dlcs: bool,
    installed_dlcs: &[String],
) -> bool {
    prior.language.eq_ignore_ascii_case(lang)
        && prior.include_dlcs == include_dlcs
        && prior.installed_dlcs.iter().collect::<BTreeSet<_>>()
            == installed_dlcs.iter().collect::<BTreeSet<_>>()
}

#[allow(clippy::too_many_arguments)]
pub async fn update_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    options: UpdateOptions,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let game = config.get_game(slug)?;
    let gog_id = game
        .gog_id
        .as_deref()
        .ok_or_else(|| NebulaError::Config(format!("game `{slug}` has no `gog_id` configured")))?;
    let install_dir = game
        .resolve_install_dir()
        .ok_or_else(|| unresolved_install_dir_error(slug, game))?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }
    ensure_product_owned(slug, gog_id, owned_ids, "cannot update")?;

    let prior_record = load_install_record(&install_dir)?;
    let local_info = read_local_build_info(&install_dir, gog_id)?;
    let effective_lang = options
        .lang
        .or_else(|| local_info.as_ref().and_then(|l| l.language.clone()))
        .unwrap_or_else(|| "en-US".to_string());
    let effective_include_dlcs = options
        .include_dlcs
        .or_else(|| local_info.as_ref().and_then(|l| l.include_dlcs))
        .unwrap_or(true);

    emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
    let builds = match library_client.fetch_builds(gog_id, game.os).await {
        Ok(b) => b,
        Err(_) if game.os == GameOs::Linux => Vec::new(),
        Err(e) => return Err(e),
    };
    let latest_opt = LibraryClient::select_latest_public_build(&builds);

    if latest_opt.is_none() && game.os == GameOs::Linux {
        let mut live_tokens = tokens.clone();
        let (base_installer, dlc_installers, installed_dlcs) = collect_mojosetup_installers(
            library_client,
            gog_id,
            owned_ids,
            &effective_lang,
            effective_include_dlcs,
            &mut live_tokens,
            auth_refresher,
        )
        .await?;
        let (build_key, version_name) = installer_version_key(&base_installer);

        let same_version = local_info
            .as_ref()
            .is_some_and(|l| installer_matches_local(l, &build_key));
        let same_prefs = prior_record.as_ref().is_some_and(|p| {
            same_install_prefs(p, &effective_lang, effective_include_dlcs, &installed_dlcs)
        });
        if same_version && same_prefs {
            emit_phase(&progress_tx, DownloadPhase::Completed);
            return Ok(InstallSummary {
                slug: slug.to_string(),
                name: game.name.clone(),
                build_id: build_key,
                version_name,
                install_dir,
                exe: game.exe.clone(),
                bytes_downloaded: 0,
                bytes_reused: 0,
                files_removed: 0,
            });
        }

        let (mut bytes_downloaded, mut bytes_reused, mut extracted) =
            download_and_extract_mojosetup_installer(
                library_client,
                &base_installer,
                &install_dir,
                &mut live_tokens,
                auth_refresher,
                &progress_tx,
                &mut cancel,
            )
            .await?;

        for dlc in &dlc_installers {
            let (dl, reused, dlc_ext) = download_and_extract_mojosetup_installer(
                library_client,
                dlc,
                &install_dir,
                &mut live_tokens,
                auth_refresher,
                &progress_tx,
                &mut cancel,
            )
            .await?;
            bytes_downloaded = bytes_downloaded.saturating_add(dl);
            bytes_reused = bytes_reused.saturating_add(reused);
            extracted.tracked_files.extend(dlc_ext.tracked_files);
            extracted.file_md5s.extend(dlc_ext.file_md5s);
        }
        extracted.tracked_files = extracted
            .tracked_files
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        emit_phase(&progress_tx, DownloadPhase::Finalizing);
        let mut files_removed = 0usize;
        if let Some(prev) = prior_record {
            let new_set: HashSet<&str> =
                extracted.tracked_files.iter().map(String::as_str).collect();
            for old_rel in prev.files {
                if !new_set.contains(old_rel.as_str()) {
                    if let Ok(clean) = sanitize_depot_path(&old_rel) {
                        let abs = install_dir.join(clean);
                        if fs::symlink_metadata(&abs)
                            .map(|m| m.is_file() || m.file_type().is_symlink())
                            .unwrap_or(false)
                            && fs::remove_file(&abs).is_ok()
                        {
                            files_removed += 1;
                        }
                    }
                }
            }
        }

        let record = InstallRecord {
            product_id: gog_id.to_string(),
            build_id: build_key.clone(),
            version_name: version_name.clone(),
            os: GameOs::Linux,
            language: effective_lang,
            source: InstallSource::MojoSetup,
            installer_id: Some(base_installer.id.clone()),
            include_dlcs: effective_include_dlcs,
            installed_dlcs,
            files: extracted.tracked_files,
            file_md5s: extracted.file_md5s,
        };
        save_install_record_atomic(&install_dir, &record)?;
        emit_phase(&progress_tx, DownloadPhase::Completed);

        return Ok(InstallSummary {
            slug: slug.to_string(),
            name: game.name.clone(),
            build_id: build_key,
            version_name,
            install_dir,
            exe: game.exe.clone(),
            bytes_downloaded,
            bytes_reused,
            files_removed,
        });
    }

    let latest = latest_opt.ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "no public Gen 2 {} build found for `{slug}` ({gog_id})",
            game.os.as_gog_os()
        ))
    })?;

    let build_manifest = library_client.fetch_build_manifest(&latest.link).await?;
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        owned_ids,
        &effective_lang,
        effective_include_dlcs,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
    let mut plan = plan_delta_async(&install_dir, depots, &mut cancel).await?;
    preserve_existing_goggame_info(&install_dir, gog_id, &mut plan);
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        options.concurrency,
        progress_tx.clone(),
        cancel,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::Finalizing);
    let mut files_removed = 0usize;
    if let Some(prev) = prior_record {
        let new_set: HashSet<&str> = plan
            .tracked_relative_paths
            .iter()
            .map(String::as_str)
            .collect();
        for old_rel in prev.files {
            if !new_set.contains(old_rel.as_str()) {
                if let Ok(clean) = sanitize_depot_path(&old_rel) {
                    let abs = install_dir.join(clean);
                    if fs::symlink_metadata(&abs)
                        .map(|m| m.is_file() || m.file_type().is_symlink())
                        .unwrap_or(false)
                        && fs::remove_file(&abs).is_ok()
                    {
                        files_removed += 1;
                    }
                }
            }
        }
    }

    let record = InstallRecord {
        product_id: gog_id.to_string(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        os: game.os,
        language: effective_lang,
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: effective_include_dlcs,
        installed_dlcs,
        files: plan.tracked_relative_paths.clone(),
        file_md5s: BTreeMap::new(),
    };
    save_install_record_atomic(&install_dir, &record)?;
    let _ = update_goggame_info_build_id(&install_dir, gog_id, &latest.build_id)?;
    emit_phase(&progress_tx, DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: slug.to_string(),
        name: game.name.clone(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        install_dir,
        exe: game.exe.clone(),
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    concurrency: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let game = config.get_game(slug)?;
    let gog_id = game
        .gog_id
        .as_deref()
        .ok_or_else(|| NebulaError::Config(format!("game `{slug}` has no `gog_id` configured")))?;
    let install_dir = game
        .resolve_install_dir()
        .ok_or_else(|| unresolved_install_dir_error(slug, game))?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }

    let prior_record = load_install_record(&install_dir)?;
    let local = read_local_build_info(&install_dir, gog_id)?.ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "cannot detect installed build_id for `{slug}` — run `gog-nebula update {slug}`"
        ))
    })?;

    if local.source == InstallSource::MojoSetup {
        emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
        let mut hashes_checked = false;
        if let Some(ref rec) = prior_record {
            hashes_checked = !rec.file_md5s.is_empty();
            let (intact, verified_bytes) =
                verify_mojosetup_files_async(&install_dir, rec, &mut cancel).await?;
            if intact {
                emit_phase(&progress_tx, DownloadPhase::Completed);
                return Ok(InstallSummary {
                    slug: slug.to_string(),
                    name: game.name.clone(),
                    build_id: rec.build_id.clone(),
                    version_name: rec.version_name.clone(),
                    install_dir,
                    exe: game.exe.clone(),
                    bytes_downloaded: 0,
                    bytes_reused: verified_bytes,
                    files_removed: 0,
                });
            }
        }

        // Corruption/missing file detected (or no stored file_md5s): re-download & re-extract installer to repair
        let context = if hashes_checked {
            "local verification found missing/corrupt files that cannot be repaired without ownership"
        } else {
            "no Nebula install record with file hashes exists, so verifying requires re-downloading the installer"
        };
        ensure_product_owned(slug, gog_id, owned_ids, context)?;
        emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
        let mut live_tokens = tokens.clone();
        let lang = local
            .language
            .clone()
            .unwrap_or_else(|| "en-US".to_string());
        let include_dlcs = local.include_dlcs.unwrap_or(true);
        let verify_ids = match (include_dlcs, local.installed_dlcs.clone()) {
            (false, _) => {
                let mut set = HashSet::new();
                if let Ok(base_id) = gog_id.parse::<u64>() {
                    set.insert(base_id);
                }
                set
            }
            (true, Some(dlcs)) => {
                let mut set = HashSet::new();
                if let Ok(base_id) = gog_id.parse::<u64>() {
                    set.insert(base_id);
                }
                for dlc in &dlcs {
                    if let Ok(id) = dlc.parse::<u64>() {
                        set.insert(id);
                    }
                }
                set
            }
            (true, None) => owned_ids.clone(),
        };

        let (base_installer, dlc_installers, installed_dlcs) = collect_mojosetup_installers(
            library_client,
            gog_id,
            &verify_ids,
            &lang,
            include_dlcs,
            &mut live_tokens,
            auth_refresher,
        )
        .await?;

        // Repair only from the installer of the version that is actually installed: GOG serves
        // just the latest Gen 1 installer, and extracting it here would silently upgrade the
        // game without update's obsolete-file cleanup.
        let (build_key, version_name) = installer_version_key(&base_installer);
        if !installer_matches_local(&local, &build_key) {
            let installed = local.version_name.as_deref().unwrap_or(&local.build_id);
            return Err(NebulaError::BuildNotFound(format!(
                "installed version {installed} of `{slug}` is no longer offered by GOG (latest installer: {version_name}) — run `gog-nebula update {slug}` to upgrade and repair"
            )));
        }

        let (mut bytes_downloaded, mut bytes_reused, mut extracted) =
            download_and_extract_mojosetup_installer(
                library_client,
                &base_installer,
                &install_dir,
                &mut live_tokens,
                auth_refresher,
                &progress_tx,
                &mut cancel,
            )
            .await?;

        for dlc in &dlc_installers {
            let (dl, reused, dlc_ext) = download_and_extract_mojosetup_installer(
                library_client,
                dlc,
                &install_dir,
                &mut live_tokens,
                auth_refresher,
                &progress_tx,
                &mut cancel,
            )
            .await?;
            bytes_downloaded = bytes_downloaded.saturating_add(dl);
            bytes_reused = bytes_reused.saturating_add(reused);
            extracted.tracked_files.extend(dlc_ext.tracked_files);
            extracted.file_md5s.extend(dlc_ext.file_md5s);
        }
        extracted.tracked_files = extracted
            .tracked_files
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        emit_phase(&progress_tx, DownloadPhase::Finalizing);
        let record = InstallRecord {
            product_id: gog_id.to_string(),
            build_id: build_key.clone(),
            version_name: version_name.clone(),
            os: GameOs::Linux,
            language: lang,
            source: InstallSource::MojoSetup,
            installer_id: Some(base_installer.id.clone()),
            include_dlcs,
            installed_dlcs,
            files: extracted.tracked_files,
            file_md5s: extracted.file_md5s,
        };
        save_install_record_atomic(&install_dir, &record)?;
        emit_phase(&progress_tx, DownloadPhase::Completed);

        return Ok(InstallSummary {
            slug: slug.to_string(),
            name: game.name.clone(),
            build_id: build_key,
            version_name,
            install_dir,
            exe: game.exe.clone(),
            bytes_downloaded,
            bytes_reused,
            files_removed: 0,
        });
    }

    emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
    let builds = library_client.fetch_builds(gog_id, game.os).await?;
    let target_build = builds
        .iter()
        .find(|b| b.build_id == local.build_id && b.generation == 2)
        .ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "installed build {} for `{slug}` is no longer available on GOG — run `gog-nebula update {slug}` to upgrade",
                local.build_id
            ))
        })?;

    let build_manifest = library_client
        .fetch_build_manifest(&target_build.link)
        .await?;
    let lang = local.language.unwrap_or_else(|| "en-US".to_string());
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    let verify_ids = match (include_dlcs, local.installed_dlcs) {
        (false, _) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            set
        }
        (true, Some(dlcs)) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            for dlc in &dlcs {
                if let Ok(id) = dlc.parse::<u64>() {
                    set.insert(id);
                }
            }
            set
        }
        (true, None) => owned_ids.clone(),
    };

    let (depots, _) = fetch_selected_depots(
        library_client,
        &build_manifest,
        &verify_ids,
        &lang,
        include_dlcs,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
    let mut plan = plan_delta_async(&install_dir, depots, &mut cancel).await?;
    preserve_existing_goggame_info(&install_dir, gog_id, &mut plan);
    if !plan.chunks_to_download.is_empty() || !plan.sfc_files_needed.is_empty() {
        ensure_product_owned(
            slug,
            gog_id,
            owned_ids,
            "local verification found missing/corrupt files that cannot be repaired without ownership",
        )?;
    }
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        concurrency,
        progress_tx.clone(),
        cancel,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: slug.to_string(),
        name: game.name.clone(),
        build_id: target_build.build_id.clone(),
        version_name: target_build.version_name.clone(),
        install_dir,
        exe: game.exe.clone(),
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ownership_check_rejects_non_numeric_gog_id() {
        let owned: HashSet<u64> = [1u64].into_iter().collect();
        assert!(ensure_product_owned("g", "1", &owned, "ctx").is_ok());
        assert!(ensure_product_owned("g", "2", &owned, "ctx").is_err());
        assert!(
            matches!(
                ensure_product_owned("g", "not-a-number", &owned, "ctx"),
                Err(NebulaError::Config(_))
            ),
            "a non-numeric gog_id must be rejected, not treated as owned"
        );
    }

    #[test]
    fn test_same_install_prefs_ignores_dlc_order() {
        let prior = InstallRecord {
            product_id: "1".into(),
            build_id: "1.0".into(),
            version_name: "1.0".into(),
            os: GameOs::Linux,
            language: "en-US".into(),
            source: InstallSource::MojoSetup,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec!["20".into(), "10".into()],
            files: vec![],
            file_md5s: BTreeMap::new(),
        };
        assert!(same_install_prefs(
            &prior,
            "en-US",
            true,
            &["10".into(), "20".into()]
        ));
        assert!(!same_install_prefs(&prior, "en-US", true, &["10".into()]));
        assert!(!same_install_prefs(
            &prior,
            "fr-FR",
            true,
            &["10".into(), "20".into()]
        ));
    }
}
