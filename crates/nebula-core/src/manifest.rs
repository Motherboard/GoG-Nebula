use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use flate2::read::ZlibDecoder;
use md5::{Digest, Md5};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::fs_util::write_file_atomic;
use crate::path_case::PathSpelling;

pub const INSTALL_RECORD_FILE: &str = "nebula-install.json";

#[derive(Debug, Clone, Deserialize)]
pub struct BuildsResponse {
    #[serde(default)]
    pub items: Vec<BuildItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuildItem {
    pub build_id: String,
    pub product_id: String,
    pub os: String,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub version_name: String,
    #[serde(default)]
    pub public: bool,
    #[serde(default)]
    pub date_published: String,
    pub generation: u32,
    pub link: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildManifest {
    pub version: u32,
    pub base_product_id: String,
    #[serde(default)]
    pub build_id: Option<String>,
    #[serde(default)]
    pub install_directory: String,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub products: Vec<ManifestProduct>,
    /// Without the build's `offlineDepot`: in the 188 Windows builds we looked at, it
    /// only held a project file, and GOG returned 404 for each one we tried.
    #[serde(default)]
    pub depots: Vec<DepotRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestProduct {
    pub name: String,
    pub product_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DepotRef {
    pub manifest: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub compressed_size: u64,
    pub product_id: String,
    #[serde(default)]
    pub languages: Vec<String>,
    #[serde(default)]
    pub os_bitness: Vec<String>,
}

/// The patches from one build to another.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PatchManifest {
    pub(crate) algorithm: String,
    pub(crate) base_product_id: String,
    #[serde(default)]
    pub(crate) depots: Vec<DepotRef>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PatchListEnvelope {
    pub(crate) depot: PatchList,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PatchList {
    #[serde(default)]
    pub(crate) items: Vec<PatchItem>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub(crate) enum PatchItem {
    DepotDiff {
        md5_source: String,
        md5_target: String,
        chunks: Vec<DepotChunk>,
    },
    #[serde(other)]
    Other,
}

/// Holds the content of all files of a depot that have an `sfcRef`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmallFilesContainer {
    #[serde(default)]
    pub chunks: Vec<DepotChunk>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DepotManifestEnvelope {
    #[serde(default)]
    pub version: u32,
    pub depot: DepotBody,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DepotBody {
    #[serde(default)]
    pub items: Vec<DepotItem>,
    #[serde(default)]
    pub small_files_container: Option<SmallFilesContainer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum DepotItem {
    #[serde(rename = "DepotFile", rename_all = "camelCase")]
    DepotFile {
        path: String,
        #[serde(default)]
        chunks: Vec<DepotChunk>,
        #[serde(default)]
        flags: Vec<String>,
        #[serde(default)]
        md5: Option<String>,
        #[serde(default)]
        sha256: Option<String>,
        #[serde(default)]
        sfc_ref: Option<SfcRef>,
    },
    #[serde(rename = "DepotDirectory")]
    DepotDirectory { path: String },
    /// A symbolic link (used by Gen 2 Linux depots, e.g. `libfoo.so -> libfoo.so.1`).
    #[serde(rename = "DepotLink")]
    DepotLink { path: String, target: String },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DepotChunk {
    pub md5: String,
    pub size: u64,
    pub compressed_md5: String,
    pub compressed_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SfcRef {
    pub offset: u64,
    pub size: u64,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallSource {
    #[default]
    Gen2,
    MojoSetup,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallRecord {
    pub product_id: String,
    pub build_id: String,
    pub version_name: String,
    pub os: GameOs,
    pub language: String,
    #[serde(default)]
    pub source: InstallSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installer_id: Option<String>,
    #[serde(default = "default_true")]
    pub include_dlcs: bool,
    #[serde(default)]
    pub installed_dlcs: Vec<String>,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub file_md5s: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalBuildInfo {
    pub build_id: String,
    pub version_name: Option<String>,
    pub source: InstallSource,
    pub language: Option<String>,
    pub include_dlcs: Option<bool>,
    pub installed_dlcs: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedGameInfo {
    pub title: String,
    pub version: Option<String>,
    pub build: Option<String>,
    pub language: Option<String>,
    pub product_id: Option<String>,
}

pub fn read_gameinfo(install_dir: &Path) -> Option<ParsedGameInfo> {
    let raw = std::fs::read_to_string(install_dir.join("gameinfo")).ok()?;
    let lines: Vec<&str> = raw.lines().map(str::trim).collect();
    let title = lines
        .first()
        .copied()
        .filter(|s| !s.is_empty())?
        .to_string();
    let version = lines
        .get(1)
        .copied()
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let build = lines
        .get(2)
        .copied()
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let is_numeric = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    // Older 4-line files have no language line: title, version, build, product id
    let language = lines
        .get(3)
        .copied()
        .filter(|s| !s.is_empty() && !is_numeric(s))
        .map(ToString::to_string);
    let product_id = lines
        .iter()
        .skip(3)
        .copied()
        .find(|line| !line.is_empty() && line.bytes().all(|b| b.is_ascii_digit()))
        .map(ToString::to_string);

    Some(ParsedGameInfo {
        title,
        version,
        build,
        language,
        product_id,
    })
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn md5_hex(bytes: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(bytes);
    hex_encode(&hasher.finalize())
}

pub fn decompress_zlib_json<T: DeserializeOwned>(compressed: &[u8]) -> Result<T, NebulaError> {
    if compressed.first() == Some(&b'{') || compressed.first() == Some(&b'[') {
        return Ok(serde_json::from_slice(compressed)?);
    }
    let mut decoder = ZlibDecoder::new(compressed);
    let mut raw = Vec::new();
    decoder
        .read_to_end(&mut raw)
        .map_err(|e| NebulaError::Download(format!("failed to zlib-decompress manifest: {e}")))?;
    Ok(serde_json::from_slice(&raw)?)
}

pub fn sanitize_depot_path(raw: &str) -> Result<PathBuf, NebulaError> {
    if raw.contains('\0') {
        return Err(NebulaError::Protocol(
            "depot path contains null byte".into(),
        ));
    }
    let normalized = raw.replace('\\', "/");
    if normalized.starts_with('/') {
        return Err(NebulaError::Protocol(format!(
            "depot path must be relative: {raw}"
        )));
    }

    let mut clean = PathBuf::new();
    for comp in Path::new(&normalized).components() {
        match comp {
            Component::CurDir => {}
            Component::Normal(part) => {
                let s = part.to_string_lossy();
                if s.contains(':') {
                    return Err(NebulaError::Protocol(format!(
                        "depot path contains invalid drive/colon prefix: {raw}"
                    )));
                }
                clean.push(part);
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(NebulaError::Protocol(format!(
                    "depot path escapes install directory: {raw}"
                )));
            }
        }
    }

    if clean.as_os_str().is_empty() {
        return Err(NebulaError::Protocol("depot path is empty".into()));
    }
    Ok(clean)
}

/// `folder` is the one below `/content-system/v2` that holds this kind of list.
pub(crate) fn list_url(
    base_cdn: &str,
    folder: &str,
    manifest_hash: &str,
) -> Result<String, NebulaError> {
    if manifest_hash.len() < 4 || !manifest_hash.is_ascii() {
        return Err(NebulaError::Download(format!(
            "invalid manifest hash: {manifest_hash}"
        )));
    }
    let base = base_cdn.trim_end_matches('/');
    Ok(format!(
        "{base}/content-system/v2/{folder}/{}/{}/{}",
        &manifest_hash[0..2],
        &manifest_hash[2..4],
        manifest_hash
    ))
}

fn write_json_atomic(path: &Path, content: &str) -> Result<(), NebulaError> {
    if path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .is_none()
    {
        return Err(NebulaError::Config(
            "target JSON path has no parent directory".into(),
        ));
    }
    write_file_atomic(path, content.as_bytes())?;
    Ok(())
}

pub fn load_install_record(install_dir: &Path) -> Result<Option<InstallRecord>, NebulaError> {
    let path = install_dir.join(INSTALL_RECORD_FILE);
    match std::fs::read_to_string(&path) {
        Ok(raw) => Ok(Some(serde_json::from_str(&raw)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(NebulaError::Io(e)),
    }
}

pub fn save_install_record_atomic(
    install_dir: &Path,
    record: &InstallRecord,
) -> Result<(), NebulaError> {
    let path = install_dir.join(INSTALL_RECORD_FILE);
    let serialized = serde_json::to_string_pretty(record)?;
    write_json_atomic(&path, &serialized)
}

pub fn read_local_build_info(
    install_dir: &Path,
    gog_id: &str,
) -> Result<Option<LocalBuildInfo>, NebulaError> {
    if let Some(record) = load_install_record(install_dir)? {
        return Ok(Some(LocalBuildInfo {
            build_id: record.build_id,
            version_name: Some(record.version_name).filter(|s| !s.is_empty()),
            source: record.source,
            language: Some(record.language),
            include_dlcs: Some(record.include_dlcs),
            installed_dlcs: Some(record.installed_dlcs),
        }));
    }

    let info_path = install_dir.join(format!("goggame-{gog_id}.info"));
    match std::fs::read_to_string(&info_path) {
        Ok(raw) => {
            let val: serde_json::Value = serde_json::from_str(&raw)?;
            if let Some(build_id) = val.get("buildId").and_then(|v| v.as_str()) {
                let language = val
                    .get("languages")
                    .and_then(|v| v.as_array())
                    .and_then(|arr| arr.first())
                    .and_then(|v| v.as_str())
                    .map(String::from);

                return Ok(Some(LocalBuildInfo {
                    build_id: build_id.to_string(),
                    version_name: None,
                    source: InstallSource::Gen2,
                    language,
                    include_dlcs: None,
                    installed_dlcs: None,
                }));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(NebulaError::Io(e)),
    }

    if let Some(gi) = read_gameinfo(install_dir) {
        let build_id = gi.build.clone().or_else(|| gi.version.clone());
        if let Some(build_id) = build_id {
            return Ok(Some(LocalBuildInfo {
                build_id,
                version_name: gi.version,
                source: InstallSource::MojoSetup,
                language: gi.language,
                include_dlcs: None,
                installed_dlcs: None,
            }));
        }
    }

    Ok(None)
}

/// The client ID that the game installed in `install_dir` signs in with.
pub fn read_local_client_id(install_dir: &Path, gog_id: &str) -> Option<String> {
    let file = format!("goggame-{gog_id}.info");
    // Linux games keep their files one folder down.
    [
        install_dir.join(&file),
        install_dir.join("game").join(&file),
    ]
    .iter()
    .find_map(|path| {
        let raw = std::fs::read_to_string(path).ok()?;
        let info: serde_json::Value = serde_json::from_str(&raw).ok()?;
        let client_id = info["clientId"].as_str().filter(|id| !id.is_empty());
        client_id.map(str::to_string)
    })
}

/// The `goggame-<id>.info` that updates leave as it is, if there is one.
pub(crate) fn kept_info_file(install_dir: &Path, gog_id: &str) -> Option<PathBuf> {
    let info = PathBuf::from(format!("goggame-{gog_id}.info"));
    install_dir.join(&info).is_file().then_some(info)
}

pub fn update_goggame_info_build_id(
    install_dir: &Path,
    gog_id: &str,
    new_build_id: &str,
) -> Result<bool, NebulaError> {
    let info_path = install_dir.join(format!("goggame-{gog_id}.info"));
    let raw = match std::fs::read_to_string(&info_path) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(NebulaError::Io(e)),
    };
    let mut val: serde_json::Value = serde_json::from_str(&raw)?;
    if let Some(obj) = val.as_object_mut() {
        obj.insert(
            "buildId".to_string(),
            serde_json::Value::String(new_build_id.to_string()),
        );
    }
    let serialized = serde_json::to_string_pretty(&val)?;
    write_json_atomic(&info_path, &serialized)?;
    Ok(true)
}

/// The full code of a language that GOG may also label with a short one: `en` and
/// `en-US` are the same language, but `es-ES` and `es-MX` are not.
pub(crate) fn full_language_code(label: &str) -> String {
    let code = label.trim().to_ascii_lowercase().replace('_', "-");
    let full = match code.as_str() {
        "en" => "en-us",
        "br" => "pt-br",
        "cn" | "zh" => "zh-hans",
        "cs" | "cz" => "cs-cz",
        "da" => "da-dk",
        "el" | "gk" => "el-gr",
        "ja" | "jp" => "ja-jp",
        "ko" => "ko-kr",
        "no" => "nb-no",
        "sv" => "sv-se",
        "uk" => "uk-ua",
        // Most others repeat the language as the country, like `de-DE`.
        short if short.len() == 2 => return format!("{short}-{short}"),
        _ => return code,
    };
    full.to_string()
}

/// An error when the game itself has parts for some languages, but none for this one.
/// What is left without them is not a working game.
pub fn ensure_language_offered(
    manifest: &BuildManifest,
    language: &str,
) -> Result<(), NebulaError> {
    let offered: BTreeSet<&str> = manifest
        .depots
        .iter()
        .filter(|depot| depot.product_id == manifest.base_product_id)
        .flat_map(|depot| &depot.languages)
        .map(String::as_str)
        .filter(|label| *label != "*")
        .collect();
    let wanted = full_language_code(language);
    if offered.is_empty() || offered.iter().any(|l| full_language_code(l) == wanted) {
        return Ok(());
    }
    let offered = offered.into_iter().collect::<Vec<_>>().join(", ");
    Err(NebulaError::Download(format!(
        "the game is not available in {language}, only in: {offered}"
    )))
}

/// Those to install, of a build or of its patches.
pub fn select_depots<'a>(
    depots: &'a [DepotRef],
    base_product_id: &str,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Vec<&'a DepotRef> {
    let wanted = full_language_code(language);
    let lang_matches = |depot: &DepotRef| -> bool {
        depot.languages.is_empty()
            || depot
                .languages
                .iter()
                .any(|l| l == "*" || full_language_code(l) == wanted)
    };

    let product_allowed = |product_id: &str| -> bool {
        if product_id == base_product_id {
            return true;
        }
        if !include_dlcs {
            return false;
        }
        product_id
            .parse::<u64>()
            .map(|id| owned_ids.contains(&id))
            .unwrap_or(false)
    };

    let mut has_64bit: HashMap<&str, bool> = HashMap::new();
    for depot in depots {
        if product_allowed(&depot.product_id)
            && lang_matches(depot)
            && depot.os_bitness.iter().any(|b| b == "64")
        {
            has_64bit.insert(depot.product_id.as_str(), true);
        }
    }

    depots
        .iter()
        .filter(|depot| {
            if !product_allowed(&depot.product_id) || !lang_matches(depot) {
                return false;
            }
            if has_64bit
                .get(depot.product_id.as_str())
                .copied()
                .unwrap_or(false)
            {
                depot.os_bitness.is_empty() || depot.os_bitness.iter().any(|b| b == "64")
            } else {
                true
            }
        })
        .collect()
}

pub fn detect_primary_executable_for_os(
    install_dir: &Path,
    gog_id: &str,
    os: GameOs,
    depot_files: &[(&PathBuf, &[String])],
) -> Option<(PathBuf, Option<PathBuf>)> {
    if os == GameOs::Linux {
        let start_sh = install_dir.join("start.sh");
        if start_sh.is_file() {
            return Some((start_sh, Some(install_dir.to_path_buf())));
        }
    }
    detect_primary_executable(install_dir, gog_id, depot_files)
}

pub fn detect_primary_executable(
    install_dir: &Path,
    gog_id: &str,
    depot_files: &[(&PathBuf, &[String])],
) -> Option<(PathBuf, Option<PathBuf>)> {
    // 1. Prefer primary FileTask from goggame-<gog_id>.info if present
    let info_path = install_dir.join(format!("goggame-{gog_id}.info"));
    if let Ok(raw) = std::fs::read_to_string(&info_path) {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) {
            if let Some(tasks) = val.get("playTasks").and_then(|v| v.as_array()) {
                let chosen = tasks
                    .iter()
                    .find(|t| {
                        t.get("type").and_then(|v| v.as_str()) == Some("FileTask")
                            && t.get("isPrimary").and_then(|v| v.as_bool()) == Some(true)
                    })
                    .or_else(|| {
                        tasks.iter().find(|t| {
                            t.get("type").and_then(|v| v.as_str()) == Some("FileTask")
                                && t.get("category").and_then(|v| v.as_str()) == Some("game")
                        })
                    });
                if let Some(task) = chosen {
                    if let Some(raw_path) = task.get("path").and_then(|v| v.as_str()) {
                        if let Ok(rel) = sanitize_depot_path(raw_path) {
                            let on_disk = |rel: PathBuf| {
                                install_dir.join(PathSpelling::new(install_dir).resolve(&rel))
                            };
                            let wd = task
                                .get("workingDir")
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.is_empty())
                                .and_then(|w| sanitize_depot_path(w).ok())
                                .map(on_disk);
                            return Some((on_disk(rel), wd));
                        }
                    }
                }
            }
        }
    }

    // 2. Fallback: first depot file with "executable" flag (skipping unins*.exe)
    let is_uninstaller = |p: &Path| -> bool {
        p.file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.to_ascii_lowercase().starts_with("unins"))
            .unwrap_or(false)
    };
    if let Some((rel, _)) = depot_files
        .iter()
        .find(|(p, flags)| !is_uninstaller(p) && flags.iter().any(|f| f == "executable"))
    {
        return Some((install_dir.join(rel), None));
    }

    // 3. Fallback: first .exe or .sh
    if let Some((rel, _)) = depot_files.iter().find(|(p, _)| {
        !is_uninstaller(p)
            && p.extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case("exe") || e.eq_ignore_ascii_case("sh"))
                .unwrap_or(false)
    }) {
        return Some((install_dir.join(rel), None));
    }

    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedGogInstall {
    pub gog_id: Option<String>,
    pub name: Option<String>,
    pub install_dir: PathBuf,
    pub os: Option<GameOs>,
    pub primary_exe: Option<PathBuf>,
    pub working_dir: Option<PathBuf>,
}

struct ParsedGogInfo {
    game_id: String,
    root_game_id: Option<String>,
    name: Option<String>,
}

/// A GOG product id: digits only. Metadata without one isn't GOG metadata.
fn is_gog_id(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// The base game's id and name from the `goggame-<id>.info` files in `dir`
/// (the game whose `rootGameId` is its own `gameId`, else the root a DLC names).
fn gog_id_from_info_files(dir: &Path) -> Option<(String, Option<String>)> {
    let mut info_files: Vec<(String, PathBuf)> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let file_name = entry.file_name();
            let name_str = file_name.to_str()?;
            let id = name_str.strip_prefix("goggame-")?.strip_suffix(".info")?;
            is_gog_id(id).then(|| (id.to_string(), entry.path()))
        })
        .collect();
    info_files.sort_by(|a, b| a.0.cmp(&b.0));

    let parsed: Vec<ParsedGogInfo> = info_files
        .iter()
        .filter_map(|(id, path)| parse_goggame_info_file(path, id))
        .collect();
    if let Some(root) = parsed
        .iter()
        .find(|p| p.root_game_id.as_deref() == Some(p.game_id.as_str()))
    {
        Some((root.game_id.clone(), root.name.clone()))
    } else if let Some(with_root) = parsed.iter().find(|p| p.root_game_id.is_some()) {
        let root_id = with_root.root_game_id.clone().unwrap();
        let root_name = parsed
            .iter()
            .find(|p| p.game_id == root_id)
            .and_then(|p| p.name.clone());
        Some((root_id, root_name))
    } else {
        parsed.first().map(|p| (p.game_id.clone(), p.name.clone()))
    }
}

fn parse_goggame_info_file(path: &Path, fallback_id: &str) -> Option<ParsedGogInfo> {
    let raw = std::fs::read_to_string(path).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let obj = val.as_object()?;
    let game_id = obj
        .get("gameId")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| is_gog_id(s))
        .or_else(|| Some(fallback_id).filter(|s| is_gog_id(s)))?
        .to_string();
    let root_game_id = obj
        .get("rootGameId")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| is_gog_id(s))
        .map(ToString::to_string);
    let name = obj
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    Some(ParsedGogInfo {
        game_id,
        root_game_id,
        name,
    })
}

fn detect_existing_primary_exe(
    install_dir: &Path,
    gog_id: &str,
    os: Option<GameOs>,
) -> (Option<PathBuf>, Option<PathBuf>) {
    let found = match os {
        Some(target_os) => detect_primary_executable_for_os(install_dir, gog_id, target_os, &[]),
        None => detect_primary_executable(install_dir, gog_id, &[]),
    };
    match found {
        Some((exe, wd)) => (exe.is_file().then_some(exe), wd.filter(|p| p.is_dir())),
        None => (None, None),
    }
}

pub(crate) fn detect_gog_install_in_dir(dir: &Path) -> Option<DetectedGogInstall> {
    let abs_dir = if dir.is_relative() {
        std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf())
    } else {
        dir.to_path_buf()
    };
    if !abs_dir.is_dir() {
        return None;
    }

    // 1. Prefer nebula-install.json if present (has authoritative product_id and os)
    if let Ok(Some(record)) = load_install_record(&abs_dir) {
        let gog_id = record.product_id.trim().to_string();
        if is_gog_id(&gog_id) {
            let info_path = abs_dir.join(format!("goggame-{gog_id}.info"));
            let name = parse_goggame_info_file(&info_path, &gog_id)
                .and_then(|i| i.name)
                .or_else(|| read_gameinfo(&abs_dir).map(|g| g.title));
            let (primary_exe, working_dir) =
                detect_existing_primary_exe(&abs_dir, &gog_id, Some(record.os));
            return Some(DetectedGogInstall {
                gog_id: Some(gog_id),
                name,
                install_dir: abs_dir,
                os: Some(record.os),
                primary_exe,
                working_dir,
            });
        }
    }

    // 2. Scan goggame-<digits>.info files (prefer base game where rootGameId == gameId)
    if let Some((gog_id, name)) = gog_id_from_info_files(&abs_dir) {
        let (primary_exe, working_dir) = detect_existing_primary_exe(&abs_dir, &gog_id, None);
        return Some(DetectedGogInstall {
            gog_id: Some(gog_id),
            name,
            install_dir: abs_dir,
            os: None,
            primary_exe,
            working_dir,
        });
    }

    // 3. Fallback: GOG Linux MojoSetup plain-text `gameinfo` file. Without a
    // product id line (old installers) the id is in game/goggame-<id>.info; with
    // neither it isn't GOG metadata.
    if let Some((gi, gog_id)) = read_gameinfo(&abs_dir).and_then(|gi| {
        let id = gi
            .product_id
            .clone()
            .or_else(|| gog_id_from_info_files(&abs_dir.join("game")).map(|(id, _)| id))?;
        Some((gi, id))
    }) {
        let start_sh = abs_dir.join("start.sh");
        let (primary_exe, working_dir) = if start_sh.is_file() {
            (Some(start_sh), Some(abs_dir.clone()))
        } else {
            (None, None)
        };
        return Some(DetectedGogInstall {
            gog_id: Some(gog_id),
            name: Some(gi.title),
            install_dir: abs_dir,
            os: Some(GameOs::Linux),
            primary_exe,
            working_dir,
        });
    }

    None
}

pub(crate) fn detect_gog_install_from_exe(exe: &Path) -> Option<DetectedGogInstall> {
    let abs_exe = if exe.is_relative() {
        std::path::absolute(exe).unwrap_or_else(|_| exe.to_path_buf())
    } else {
        exe.to_path_buf()
    };
    let mut cur = abs_exe.parent()?;
    for _ in 0..crate::config::INSTALL_DIR_SEARCH_DEPTH {
        if cur.parent().is_none() {
            break;
        }
        if let Some(name) = cur.file_name().and_then(|n| n.to_str()) {
            let stop = name.eq_ignore_ascii_case("drive_c")
                || name.eq_ignore_ascii_case("pfx")
                || name.eq_ignore_ascii_case("program files")
                || name.eq_ignore_ascii_case("program files (x86)")
                || name.eq_ignore_ascii_case("gog galaxy")
                || name.eq_ignore_ascii_case("gog games")
                || name.eq_ignore_ascii_case("games");
            if stop {
                break;
            }
        }
        if let Some(found) = detect_gog_install_in_dir(cur) {
            return Some(found);
        }
        cur = match cur.parent() {
            Some(parent) => parent,
            None => break,
        };
    }
    None
}

/// GOG games only: the GOG install a game being added belongs to. With a folder,
/// the GOG metadata must be in that folder; without one, it must be next to `exe`.
/// Otherwise the game is refused with `NebulaError::NotAGogGame`, naming the path
/// checked. With both, an executable without GOG metadata (e.g. a wrapper script)
/// is fine, but one with metadata must belong to the same game as the folder, or
/// the game is refused with `NebulaError::DifferentGame`.
fn require_gog_install(
    dir: Option<&Path>,
    exe: Option<&Path>,
) -> Result<DetectedGogInstall, NebulaError> {
    let (path, found) = match (dir, exe) {
        (Some(dir), _) => (dir, detect_gog_install_in_dir(dir)),
        (None, Some(exe)) => (exe, detect_gog_install_from_exe(exe)),
        (None, None) => return Err(NebulaError::NoGamePath),
    };
    let found = found.ok_or_else(|| NebulaError::NotAGogGame {
        path: path.to_path_buf(),
    })?;
    if let (Some(dir), Some(exe)) = (dir, exe) {
        let exe_game = detect_gog_install_from_exe(exe);
        if exe_game.is_some_and(|g| g.gog_id != found.gog_id) {
            return Err(NebulaError::DifferentGame {
                exe: exe.to_path_buf(),
                dir: dir.to_path_buf(),
            });
        }
    }
    Ok(found)
}

/// Owned games only: `install`'s game (its base game id, which detection
/// resolves from DLC metadata) must be in the signed-in account's library, read
/// from `auth.json` and `library_cache.json` in `config_dir` (no network). Refuses
/// with `LibraryNotSynced` when signed out or the cache is missing or belongs to
/// another (or an unknown) account, and with `NotOwned` otherwise.
fn require_owned(config_dir: &Path, install: &DetectedGogInstall) -> Result<(), NebulaError> {
    let user_id = crate::auth::load_tokens(&crate::config::auth_file_path(config_dir))
        .map_err(|_| NebulaError::LibraryNotSynced)?
        .user_id;
    let cache = crate::library::load_library_cache(&crate::config::library_cache_path(config_dir))
        .ok()
        .flatten()
        .filter(|c| c.user_id.as_deref() == Some(user_id.as_str()))
        .ok_or(NebulaError::LibraryNotSynced)?;
    let owned = install
        .gog_id
        .as_deref()
        .and_then(|id| id.parse::<u64>().ok())
        .is_some_and(|id| cache.owned_id_set().contains(&id));
    if owned {
        return Ok(());
    }
    Err(NebulaError::NotOwned {
        // Never the GOG ID (not shown to users): the folder when unnamed.
        name: install
            .name
            .clone()
            .unwrap_or_else(|| install.install_dir.display().to_string()),
    })
}

/// The check the GUI's Add Existing and the CLI's `add` run before saving: a GOG
/// game (`require_gog_install`) owned by the signed-in account (`require_owned`).
pub fn require_addable_gog_game(
    config_dir: &Path,
    dir: Option<&Path>,
    exe: Option<&Path>,
) -> Result<DetectedGogInstall, NebulaError> {
    let install = require_gog_install(dir, exe)?;
    require_owned(config_dir, &install)?;
    Ok(install)
}

pub fn detect_wine_prefix(path: &Path) -> Option<PathBuf> {
    let abs = if path.is_relative() {
        std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
    } else {
        path.to_path_buf()
    };
    for anc in abs.ancestors() {
        if anc
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.eq_ignore_ascii_case("drive_c"))
            .unwrap_or(false)
        {
            return anc.parent().filter(|p| p.is_dir()).map(Path::to_path_buf);
        }
    }
    None
}

pub fn slugify_game_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut last_dash = true;
    for ch in name.chars() {
        if ch == '\'' || ch == '\u{2019}' {
            continue;
        }
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::unique_test_dir;
    use flate2::write::ZlibEncoder;
    use flate2::Compression;
    use std::io::Write;

    fn zlib_bytes(raw: &[u8]) -> Vec<u8> {
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
        enc.write_all(raw).unwrap();
        enc.finish().unwrap()
    }

    #[test]
    fn test_sanitize_depot_path_normalizes_and_rejects_traversal() {
        assert_eq!(
            sanitize_depot_path(r"bin\bg3_dx11.exe").unwrap(),
            PathBuf::from("bin/bg3_dx11.exe")
        );
        assert_eq!(
            sanitize_depot_path("./Data/Gustav.pak").unwrap(),
            PathBuf::from("Data/Gustav.pak")
        );
        assert!(sanitize_depot_path("").is_err());
        assert!(sanitize_depot_path("../evil.exe").is_err());
        assert!(sanitize_depot_path("bin/../../evil").is_err());
        assert!(sanitize_depot_path("/etc/passwd").is_err());
        assert!(sanitize_depot_path(r"C:\Windows\cmd.exe").is_err());
    }

    #[test]
    fn test_parse_zlib_build_and_depot_manifests_and_select_depots() {
        let build_json = br#"{
            "version": 2,
            "baseProductId": "1456460669",
            "buildId": "60271740596998219",
            "installDirectory": "Baldurs Gate 3",
            "products": [
                {"name": "BG3", "productId": "1456460669"},
                {"name": "Owned DLC", "productId": "1157299235"},
                {"name": "Unowned DLC", "productId": "999999"}
            ],
            "depots": [
                {"manifest": "aaaa1111", "size": 100, "compressedSize": 50, "productId": "1456460669", "languages": ["en-US", "fr-FR"], "osBitness": ["64"]},
                {"manifest": "aaaa3232", "size": 90, "compressedSize": 45, "productId": "1456460669", "languages": ["en-US"], "osBitness": ["32"]},
                {"manifest": "bbbb2222", "size": 20, "compressedSize": 10, "productId": "1456460669", "languages": ["fr-FR"], "osBitness": ["64"]},
                {"manifest": "cccc3333", "size": 30, "compressedSize": 15, "productId": "1157299235", "languages": ["*"], "osBitness": ["64"]},
                {"manifest": "dddd4444", "size": 40, "compressedSize": 20, "productId": "999999", "languages": ["en-US"], "osBitness": ["64"]}
            ]
        }"#;
        let build: BuildManifest = decompress_zlib_json(&zlib_bytes(build_json)).unwrap();
        assert_eq!(build.base_product_id, "1456460669");

        let mut owned = HashSet::new();
        owned.insert(1456460669);
        owned.insert(1157299235);

        let selected = select_depots(&build.depots, &build.base_product_id, &owned, "en-US", true);
        let hashes: Vec<&str> = selected.iter().map(|d| d.manifest.as_str()).collect();
        assert_eq!(hashes, vec!["aaaa1111", "cccc3333"]);

        let base_only = select_depots(
            &build.depots,
            &build.base_product_id,
            &owned,
            "en-US",
            false,
        );
        let base_hashes: Vec<&str> = base_only.iter().map(|d| d.manifest.as_str()).collect();
        assert_eq!(base_hashes, vec!["aaaa1111"]);

        let depot_json = br#"{
            "version": 2,
            "depot": {
                "items": [
                    {"type": "DepotDirectory", "path": "bin"},
                    {"type": "DepotFile", "path": "bin\\bg3_dx11.exe", "flags": ["executable"], "chunks": [{"md5": "abc", "size": 10, "compressedMd5": "def", "compressedSize": 5}]},
                    {"type": "DepotFile", "path": "tiny.txt", "md5": "123", "sfcRef": {"offset": 0, "size": 4}}
                ]
            }
        }"#;
        let dep: DepotManifestEnvelope = decompress_zlib_json(&zlib_bytes(depot_json)).unwrap();
        assert_eq!(dep.depot.items.len(), 3);
    }

    #[test]
    fn test_short_and_full_language_codes_select_the_same_depots() {
        let selects = |wanted: &str, label: &str| {
            let build = serde_json::json!({
                "version": 2, "baseProductId": "1",
                "depots": [{"manifest": "aa", "productId": "1", "languages": [label]}],
            });
            let build: BuildManifest = serde_json::from_value(build).unwrap();
            !select_depots(
                &build.depots,
                &build.base_product_id,
                &HashSet::new(),
                wanted,
                false,
            )
            .is_empty()
        };
        for (short, full) in [
            ("en", "en-US"),
            ("de", "de-DE"),
            ("es", "es-ES"),
            ("pt", "pt-PT"),
            ("br", "pt-BR"),
            ("cs", "cs-CZ"),
            ("cz", "cs-CZ"),
            ("ja", "ja-JP"),
            ("jp", "ja-JP"),
            ("zh", "zh-Hans"),
            ("cn", "zh-Hans"),
            ("da", "da-DK"),
            ("el", "el-GR"),
            ("gk", "el-GR"),
            ("ko", "ko-KR"),
            ("no", "nb-NO"),
            ("sv", "sv-SE"),
            ("uk", "uk-UA"),
            ("ar", "ar"),
            ("en-us", "en_US"),
        ] {
            assert!(selects(full, short), "{full} should select {short}");
            assert!(selects(short, full), "{short} should select {full}");
        }
        for (wanted, label) in [
            ("en-US", "de"),
            ("es", "es-MX"),
            ("es-MX", "es"),
            ("pt-BR", "pt"),
            ("zh-Hans", "zh-Hant"),
        ] {
            assert!(!selects(wanted, label), "{wanted} selected {label}");
        }
    }

    #[test]
    fn test_language_of_a_dlc_does_not_count_for_the_game() {
        let build = serde_json::json!({
            "version": 2, "baseProductId": "1",
            "depots": [
                {"manifest": "aa", "productId": "1", "languages": ["fr-FR"]},
                {"manifest": "bb", "productId": "2", "languages": ["en-US"]},
            ],
        });
        let build: BuildManifest = serde_json::from_value(build).unwrap();

        let refused = ensure_language_offered(&build, "en-US").unwrap_err();

        let expected = "the game is not available in en-US, only in: fr-FR";
        assert!(refused.to_string().ends_with(expected), "{refused}");
    }

    #[test]
    fn test_local_build_info_and_goggame_info_update_preserves_play_tasks() {
        let dir = unique_test_dir("local_build");
        let info_path = dir.join("goggame-1456460669.info");
        std::fs::write(
            &info_path,
            r#"{
                "buildId": "60271740596998219",
                "gameId": "1456460669",
                "languages": ["en-US"],
                "playTasks": [
                    {"category": "game", "isPrimary": true, "path": "bin/bg3_dx11.exe", "workingDir": "bin", "type": "FileTask"}
                ]
            }"#,
        )
        .unwrap();

        let info = read_local_build_info(&dir, "1456460669").unwrap().unwrap();
        assert_eq!(info.build_id, "60271740596998219");
        assert_eq!(info.language.as_deref(), Some("en-US"));

        assert!(update_goggame_info_build_id(&dir, "1456460669", "60300000000000000").unwrap());
        let updated: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&info_path).unwrap()).unwrap();
        assert_eq!(updated["buildId"], "60300000000000000");
        assert_eq!(updated["playTasks"][0]["path"], "bin/bg3_dx11.exe");

        // nebula-install.json takes precedence over goggame-*.info
        save_install_record_atomic(
            &dir,
            &InstallRecord {
                product_id: "1456460669".into(),
                build_id: "603999".into(),
                version_name: "Patch9".into(),
                os: GameOs::Windows,
                language: "en-US".into(),
                source: InstallSource::Gen2,
                installer_id: None,
                include_dlcs: true,
                installed_dlcs: vec!["1157299235".into()],
                files: vec!["bin/bg3_dx11.exe".into()],
                file_md5s: BTreeMap::new(),
            },
        )
        .unwrap();
        let preferred = read_local_build_info(&dir, "1456460669").unwrap().unwrap();
        assert_eq!(preferred.build_id, "603999");
        assert_eq!(preferred.installed_dlcs, Some(vec!["1157299235".into()]));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_read_local_client_id() {
        let dir = unique_test_dir("client_id");
        let client_id = || read_local_client_id(&dir, "9");
        assert_eq!(client_id(), None);
        std::fs::create_dir_all(dir.join("game")).unwrap();
        // Linux games keep it one folder down.
        let write = |path: &str, json: &str| std::fs::write(dir.join(path), json).unwrap();
        write("game/goggame-9.info", r#"{"clientId":"linux"}"#);
        assert_eq!(client_id().as_deref(), Some("linux"));
        for unusable in ["not json", "{}", r#"{"clientId":""}"#] {
            write("goggame-9.info", unusable);
            assert_eq!(client_id().as_deref(), Some("linux"), "{unusable}");
        }
        write("goggame-9.info", r#"{"clientId":"555"}"#);
        assert_eq!(client_id().as_deref(), Some("555"));
        assert_eq!(read_local_client_id(&dir, "10"), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_gog_metadata_needs_a_numeric_gog_id() {
        let root = unique_test_dir("numeric_gog_id");
        let not_gog = |dir: &Path| {
            let err = require_gog_install(Some(dir), None).unwrap_err();
            assert!(
                matches!(err, NebulaError::NotAGogGame { ref path } if path == dir),
                "{}: {err:?}",
                dir.display()
            );
        };

        // A non-GOG folder with a `gameinfo` that has no product id line.
        let plain = root.join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        std::fs::write(plain.join("gameinfo"), "Some Game\n1.0\n").unwrap();
        not_gog(&plain);

        // A nebula-install.json with a non-numeric product id.
        let record = root.join("record");
        std::fs::create_dir_all(&record).unwrap();
        std::fs::write(
            record.join(INSTALL_RECORD_FILE),
            r#"{"product_id":"abc","build_id":"1","version_name":"1","os":"linux","language":"en-US"}"#,
        )
        .unwrap();
        not_gog(&record);

        // goggame-<digits>.info with non-numeric ids inside: the file name's id.
        let info = root.join("info");
        std::fs::create_dir_all(&info).unwrap();
        std::fs::write(
            info.join("goggame-1207658924.info"),
            r#"{"gameId":"abc","rootGameId":"def","name":"Unreal Gold"}"#,
        )
        .unwrap();
        let found = require_gog_install(Some(&info), None).unwrap();
        assert_eq!(found.gog_id.as_deref(), Some("1207658924"));

        // Old MojoSetup layout: id-less gameinfo and start.sh at the top, the
        // id in game/goggame-<id>.info.
        let mojo = root.join("mojo");
        std::fs::create_dir_all(mojo.join("game")).unwrap();
        std::fs::write(mojo.join("gameinfo"), "Old Game\n1.0\n42\nen-US\n").unwrap();
        std::fs::write(mojo.join("start.sh"), "#!/bin/sh\n").unwrap();
        std::fs::write(
            mojo.join("game/goggame-1207666373.info"),
            r#"{"gameId":"1207666373","rootGameId":"1207666373","name":"Old Game"}"#,
        )
        .unwrap();
        let found = require_gog_install(Some(&mojo), None).unwrap();
        assert_eq!(found.gog_id.as_deref(), Some("1207666373"));
        assert_eq!(found.install_dir, mojo);
        assert_eq!(found.primary_exe, Some(mojo.join("start.sh")));
        let by_exe = require_gog_install(None, Some(&mojo.join("start.sh"))).unwrap();
        assert_eq!(by_exe.gog_id.as_deref(), Some("1207666373"));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_require_gog_install_accepts_only_games_with_gog_metadata() {
        let root = unique_test_dir("require_gog");
        let game = root.join("game");
        std::fs::create_dir_all(&game).unwrap();
        std::fs::write(
            game.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Unreal Gold"}"#,
        )
        .unwrap();
        let game_exe = game.join("unreal.exe");
        std::fs::write(&game_exe, b"stub").unwrap();
        let other = root.join("other");
        std::fs::create_dir_all(&other).unwrap();
        let wrapper = other.join("unreal.sh");
        std::fs::write(&wrapper, b"#!/bin/sh\n").unwrap();

        // Metadata in the folder, or next to the executable.
        let by_dir = require_gog_install(Some(&game), None).unwrap();
        assert_eq!(by_dir.gog_id.as_deref(), Some("1207658924"));
        let by_exe = require_gog_install(None, Some(&game_exe)).unwrap();
        assert_eq!(by_exe.name.as_deref(), Some("Unreal Gold"));
        // A GOG folder with a wrapper script outside it is still a GOG game.
        let with_wrapper = require_gog_install(Some(&game), Some(&wrapper)).unwrap();
        assert_eq!(with_wrapper.gog_id.as_deref(), Some("1207658924"));

        // No metadata: refused, naming the folder (or the executable).
        let err = require_gog_install(Some(&other), Some(&wrapper)).unwrap_err();
        assert!(
            matches!(err, NebulaError::NotAGogGame { ref path } if path == &other),
            "{err:?}"
        );
        assert!(err
            .to_string()
            .starts_with("This isn't a GOG game: no GOG metadata found"));
        let err = require_gog_install(None, Some(&wrapper)).unwrap_err();
        assert!(matches!(err, NebulaError::NotAGogGame { ref path } if path == &wrapper));
        // A given folder must hold the metadata itself: a GOG executable doesn't
        // vouch for an unrelated folder (it would be saved as the install dir).
        let err = require_gog_install(Some(&other), Some(&game_exe)).unwrap_err();
        assert!(matches!(err, NebulaError::NotAGogGame { ref path } if path == &other));

        // An executable with GOG metadata of another game doesn't go with this
        // folder (it would launch that game under this one's identity).
        let game_b = root.join("game_b");
        std::fs::create_dir_all(&game_b).unwrap();
        std::fs::write(
            game_b.join("goggame-1456460669.info"),
            r#"{"gameId":"1456460669","rootGameId":"1456460669","name":"Baldur's Gate 3"}"#,
        )
        .unwrap();
        let exe_b = game_b.join("bg3.exe");
        std::fs::write(&exe_b, b"stub").unwrap();
        let err = require_gog_install(Some(&game), Some(&exe_b)).unwrap_err();
        assert!(
            matches!(err, NebulaError::DifferentGame { ref exe, ref dir } if exe == &exe_b && dir == &game),
            "{err:?}"
        );
        assert!(!err.to_string().contains("1456460669"), "{err}");
        assert!(!err.to_string().contains("1207658924"), "{err}");
        // An executable inside the folder is the same game.
        assert!(require_gog_install(Some(&game), Some(&game_exe)).is_ok());

        // Neither a folder nor an executable (GUI Save with both fields empty).
        let err = require_gog_install(None, None).unwrap_err();
        assert_eq!(err.to_string(), "Choose the game's folder or executable.");

        let _ = std::fs::remove_dir_all(&root);
    }

    fn write_auth(config_dir: &Path, user_id: &str) {
        std::fs::write(
            crate::config::auth_file_path(config_dir),
            format!(
                r#"{{"user_id":"{user_id}","username":"u","access_token":"a","refresh_token":"r","expires_at":0}}"#
            ),
        )
        .unwrap();
    }

    fn write_library(config_dir: &Path, user_id: Option<&str>, owned: &[u64]) {
        let cache = crate::library::LibraryCache {
            synced_at: 1,
            user_id: user_id.map(str::to_string),
            games: Vec::new(),
            owned_ids: owned.to_vec(),
        };
        crate::library::save_library_cache_atomic(
            &crate::config::library_cache_path(config_dir),
            &cache,
        )
        .unwrap();
    }

    #[test]
    fn test_require_addable_gog_game_needs_a_signed_in_account_that_owns_the_game() {
        let root = unique_test_dir("require_owned");
        let cfg = root.join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        let game = root.join("unreal");
        std::fs::create_dir_all(&game).unwrap();
        std::fs::write(
            game.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Unreal Gold"}"#,
        )
        .unwrap();
        let not_gog = root.join("indie");
        std::fs::create_dir_all(&not_gog).unwrap();
        let not_synced = |r: Result<DetectedGogInstall, NebulaError>| {
            matches!(r, Err(NebulaError::LibraryNotSynced))
        };

        // GOG metadata is checked first, even when signed out.
        assert!(matches!(
            require_addable_gog_game(&cfg, Some(&not_gog), None),
            Err(NebulaError::NotAGogGame { .. })
        ));
        // Not signed in.
        assert!(not_synced(require_addable_gog_game(
            &cfg,
            Some(&game),
            None
        )));
        // Signed in, no library cache.
        write_auth(&cfg, "111");
        assert!(not_synced(require_addable_gog_game(
            &cfg,
            Some(&game),
            None
        )));
        // A cache of another account, or of an unknown one.
        write_library(&cfg, Some("222"), &[1207658924]);
        assert!(not_synced(require_addable_gog_game(
            &cfg,
            Some(&game),
            None
        )));
        write_library(&cfg, None, &[1207658924]);
        assert!(not_synced(require_addable_gog_game(
            &cfg,
            Some(&game),
            None
        )));
        // This account's cache, game not owned.
        write_library(&cfg, Some("111"), &[1456460669]);
        let err = require_addable_gog_game(&cfg, Some(&game), None).unwrap_err();
        assert!(
            matches!(err, NebulaError::NotOwned { ref name } if name == "Unreal Gold"),
            "{err:?}"
        );
        assert_eq!(err.to_string(), "Unreal Gold isn't in your GOG library");
        // Owned.
        write_library(&cfg, Some("111"), &[1456460669, 1207658924]);
        let ok = require_addable_gog_game(&cfg, Some(&game), None).unwrap();
        assert_eq!(ok.gog_id.as_deref(), Some("1207658924"));

        // DLC metadata only: resolves to the owned base game.
        let dlc = root.join("dlc");
        std::fs::create_dir_all(&dlc).unwrap();
        std::fs::write(
            dlc.join("goggame-1157299235.info"),
            r#"{"gameId":"1157299235","rootGameId":"1207658924","name":"Some DLC"}"#,
        )
        .unwrap();
        let ok = require_addable_gog_game(&cfg, Some(&dlc), None).unwrap();
        assert_eq!(ok.gog_id.as_deref(), Some("1207658924"));

        // Unowned, and the metadata doesn't name the base game: the refusal names
        // the folder, never the GOG ID.
        write_library(&cfg, Some("111"), &[1456460669]);
        let err = require_addable_gog_game(&cfg, Some(&dlc), None).unwrap_err();
        assert!(
            matches!(err, NebulaError::NotOwned { ref name } if name == &dlc.display().to_string()),
            "{err:?}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_detect_gog_install_from_exe_prefers_root_game_over_dlc_and_detects_prefix() {
        let root = unique_test_dir("detect_gog");
        let prefix = root.join("bg3-prefix");
        let install_dir =
            prefix.join("drive_c/Program Files (x86)/GOG Galaxy/Games/Baldurs Gate 3");
        let bin_dir = install_dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let exe = bin_dir.join("bg3_dx11.exe");
        std::fs::write(&exe, b"stub").unwrap();

        // DLC info sorts alphabetically before base game ID (1157299235 < 1456460669)
        std::fs::write(
            install_dir.join("goggame-1157299235.info"),
            r#"{
                "gameId": "1157299235",
                "rootGameId": "1456460669",
                "name": "Digital Deluxe Edition DLC"
            }"#,
        )
        .unwrap();
        std::fs::write(
            install_dir.join("goggame-1456460669.info"),
            r#"{
                "gameId": "1456460669",
                "rootGameId": "1456460669",
                "name": "Baldur's Gate 3",
                "playTasks": [
                    {"category": "game", "isPrimary": true, "path": "bin/bg3_dx11.exe", "workingDir": "bin", "type": "FileTask"}
                ]
            }"#,
        )
        .unwrap();

        let detected = detect_gog_install_from_exe(&exe).expect("must detect GOG install");
        assert_eq!(detected.gog_id.as_deref(), Some("1456460669"));
        assert_eq!(detected.name.as_deref(), Some("Baldur's Gate 3"));
        assert_eq!(detected.install_dir, install_dir);
        assert_eq!(detected.primary_exe.as_deref(), Some(exe.as_path()));
        assert_eq!(detected.working_dir.as_deref(), Some(bin_dir.as_path()));

        assert_eq!(detect_wine_prefix(&exe).as_deref(), Some(prefix.as_path()));
        assert_eq!(detect_wine_prefix(&root), None);
        assert_eq!(slugify_game_name("Baldur's Gate 3"), "baldurs-gate-3");
        assert_eq!(
            slugify_game_name("Cyberpunk 2077: Phantom Liberty"),
            "cyberpunk-2077-phantom-liberty"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_detect_gog_install_in_dir_reads_nebula_install_json_os_and_enriches_from_info() {
        let dir = unique_test_dir("detect_nebula_linux");
        let exe = dir.join("start.sh");
        std::fs::write(&exe, b"#!/bin/sh\n").unwrap();
        save_install_record_atomic(
            &dir,
            &InstallRecord {
                product_id: "1207658924".into(),
                build_id: "555".into(),
                version_name: "1.5".into(),
                os: GameOs::Linux,
                language: "en-US".into(),
                source: InstallSource::Gen2,
                installer_id: None,
                include_dlcs: true,
                installed_dlcs: vec![],
                files: vec!["start.sh".into()],
                file_md5s: BTreeMap::new(),
            },
        )
        .unwrap();
        std::fs::write(
            dir.join("goggame-1207658924.info"),
            r#"{
                "gameId": "1207658924",
                "rootGameId": "1207658924",
                "name": "Hollow Knight",
                "playTasks": [
                    {"category": "game", "isPrimary": true, "path": "start.sh", "type": "FileTask"}
                ]
            }"#,
        )
        .unwrap();

        let detected = detect_gog_install_in_dir(&dir).expect("must detect install");
        assert_eq!(detected.gog_id.as_deref(), Some("1207658924"));
        assert_eq!(detected.name.as_deref(), Some("Hollow Knight"));
        assert_eq!(detected.os, Some(GameOs::Linux));
        assert_eq!(detected.primary_exe.as_deref(), Some(exe.as_path()));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_read_gameinfo_local_build_info_and_linux_start_sh_preference() {
        let dir = unique_test_dir("gameinfo_linux");
        let start_sh = dir.join("start.sh");
        let bin_dir = dir.join("game");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let inner_bin = bin_dir.join("BaldursGateII");
        std::fs::write(&start_sh, b"#!/bin/sh\n").unwrap();
        std::fs::write(&inner_bin, b"elf").unwrap();
        std::fs::write(
            dir.join("gameinfo"),
            "Baldur's Gate II: Enhanced Edition\n2.7.3.0\n91496\nen-US\n1207666373\n",
        )
        .unwrap();

        let gi = read_gameinfo(&dir).expect("gameinfo parsed");
        assert_eq!(gi.title, "Baldur's Gate II: Enhanced Edition");
        assert_eq!(gi.version.as_deref(), Some("2.7.3.0"));
        assert_eq!(gi.build.as_deref(), Some("91496"));
        assert_eq!(gi.language.as_deref(), Some("en-US"));
        assert_eq!(gi.product_id.as_deref(), Some("1207666373"));

        let local = read_local_build_info(&dir, "1207666373").unwrap().unwrap();
        assert_eq!(local.build_id, "91496");
        assert_eq!(local.version_name.as_deref(), Some("2.7.3.0"));
        assert_eq!(local.source, InstallSource::MojoSetup);
        assert_eq!(local.language.as_deref(), Some("en-US"));

        // Linux prefers root start.sh over inner binaries
        let rel = PathBuf::from("game/BaldursGateII");
        let flags = vec!["executable".to_string()];
        let (exe, wd) = detect_primary_executable_for_os(
            &dir,
            "1207666373",
            GameOs::Linux,
            &[(&rel, flags.as_slice())],
        )
        .unwrap();
        assert_eq!(exe, start_sh);
        assert_eq!(wd.as_deref(), Some(dir.as_path()));

        // Auto-detect from dir or inner exe finds gameinfo + start.sh + gog_id
        let detected = detect_gog_install_from_exe(&inner_bin).expect("detected from gameinfo");
        assert_eq!(detected.gog_id.as_deref(), Some("1207666373"));
        assert_eq!(
            detected.name.as_deref(),
            Some("Baldur's Gate II: Enhanced Edition")
        );
        assert_eq!(detected.os, Some(GameOs::Linux));
        assert_eq!(detected.primary_exe.as_deref(), Some(start_sh.as_path()));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_read_gameinfo_four_line_file_has_product_id_and_no_language() {
        let dir = unique_test_dir("gameinfo4");
        std::fs::write(
            dir.join("gameinfo"),
            "Old Linux Game\n1.2.3\n456\n1207658930\n",
        )
        .unwrap();
        let gi = read_gameinfo(&dir).unwrap();
        assert_eq!(gi.product_id.as_deref(), Some("1207658930"));
        assert_eq!(gi.language, None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
