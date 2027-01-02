use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::auth::{current_unix_secs, AuthTokens};
use crate::config::{GameConfig, GameOs};
use crate::error::NebulaError;
use crate::fs_util::write_file_atomic;
use crate::manifest::{
    decompress_zlib_json, list_url, read_local_build_info, BuildItem, BuildManifest,
    BuildsResponse, DepotManifestEnvelope, LocalBuildInfo, PatchList, PatchListEnvelope,
    PatchManifest,
};

const DEFAULT_EMBED_BASE_URL: &str = "https://embed.gog.com";
const DEFAULT_CONTENT_BASE_URL: &str = "https://content-system.gog.com";
const DEFAULT_CDN_BASE_URL: &str = "https://gog-cdn-fastly.gog.com";
const FALLBACK_CDN_BASE_URL: &str = "https://gog-cdn.gcdn.co";
/// The folders with the file lists of builds and of patches.
const BUILD_LISTS: &str = "meta";
const PATCH_LISTS: &str = "patches/meta";
const DEFAULT_API_BASE_URL: &str = "https://api.gog.com";
const HTTP_CONNECT_TIMEOUT_SECS: u64 = 15;
const HTTP_READ_TIMEOUT_SECS: u64 = 30;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorksOn {
    #[serde(rename = "Windows", alias = "windows", default)]
    pub windows: bool,
    #[serde(rename = "Mac", alias = "mac", default)]
    pub mac: bool,
    #[serde(rename = "Linux", alias = "linux", default)]
    pub linux: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedGame {
    pub id: u64,
    pub title: String,
    pub slug: String,
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub works_on: WorksOn,
    #[serde(default)]
    pub dlc_count: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LibraryCache {
    pub synced_at: u64,
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub games: Vec<OwnedGame>,
    #[serde(default)]
    pub owned_ids: Vec<u64>,
}

impl LibraryCache {
    pub fn search(&self, query: &str) -> Vec<&OwnedGame> {
        let q = query.trim().to_ascii_lowercase();
        if q.is_empty() {
            return self.games.iter().collect();
        }
        self.games
            .iter()
            .filter(|g| {
                g.title.to_ascii_lowercase().contains(&q)
                    || g.slug.to_ascii_lowercase().contains(&q)
                    || g.id.to_string() == q
            })
            .collect()
    }

    pub fn resolve_game(&self, id_or_slug: &str) -> Option<&OwnedGame> {
        let trimmed = id_or_slug.trim();
        if let Ok(id) = trimmed.parse::<u64>() {
            if let Some(g) = self.games.iter().find(|g| g.id == id) {
                return Some(g);
            }
        }
        self.games
            .iter()
            .find(|g| g.slug.eq_ignore_ascii_case(trimmed))
            .or_else(|| {
                self.games
                    .iter()
                    .find(|g| g.title.eq_ignore_ascii_case(trimmed))
            })
    }

    pub fn owned_id_set(&self) -> HashSet<u64> {
        self.owned_ids.iter().copied().collect()
    }

    /// Returns `true` when this cache is stamped with a different GOG user ID
    /// than `user_id`. Legacy caches without a `user_id` stamp return `false`.
    pub fn owned_by_other(&self, user_id: &str) -> bool {
        self.user_id.as_deref().is_some_and(|uid| uid != user_id)
    }
}

pub fn cover_image_urls(image_prefix: &str) -> Vec<String> {
    let trimmed = image_prefix.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Vec::new();
    }
    let normalized = if let Some(rest) = trimmed.strip_prefix("//") {
        format!("https://{rest}")
    } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    };
    let lower = normalized.to_ascii_lowercase();
    if lower.ends_with(".jpg")
        || lower.ends_with(".jpeg")
        || lower.ends_with(".png")
        || lower.ends_with(".webp")
    {
        return vec![normalized];
    }
    vec![format!("{normalized}_392.jpg"), format!("{normalized}.jpg")]
}

pub fn load_library_cache(path: &Path) -> Result<Option<LibraryCache>, NebulaError> {
    match std::fs::read_to_string(path) {
        Ok(raw) => Ok(Some(serde_json::from_str(&raw)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(NebulaError::Io(e)),
    }
}

pub fn save_library_cache_atomic(path: &Path, cache: &LibraryCache) -> Result<(), NebulaError> {
    if path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .is_none()
    {
        return Err(NebulaError::Config(
            "library cache path has no parent directory".into(),
        ));
    }
    let serialized = serde_json::to_string_pretty(cache)?;
    write_file_atomic(path, serialized.as_bytes())?;
    Ok(())
}

/// Removes `library_cache.json` if present, treating `NotFound` as success.
pub fn remove_library_cache(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateCheckStatus {
    UpToDate {
        build_id: String,
        version_name: String,
    },
    UpdateAvailable {
        installed_build_id: String,
        latest_build_id: String,
        latest_version_name: String,
    },
    UnknownLocalBuild {
        latest_build_id: String,
        latest_version_name: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilteredProductsPage {
    #[serde(default)]
    total_pages: u32,
    #[serde(default)]
    products: Vec<FilteredProductItem>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilteredProductItem {
    id: u64,
    title: String,
    slug: String,
    #[serde(default)]
    image: Option<String>,
    #[serde(default)]
    works_on: WorksOn,
    #[serde(default)]
    dlc_count: u32,
}

#[derive(Deserialize)]
struct UserOwnedGamesResponse {
    #[serde(default)]
    owned: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProductDownloads {
    pub installers: Vec<ProductInstaller>,
    pub dlc_ids: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ProductInstaller {
    pub id: String,
    #[serde(default)]
    pub name: String,
    pub os: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub total_size: u64,
    #[serde(default)]
    pub files: Vec<ProductInstallerFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ProductInstallerFile {
    pub id: String,
    #[serde(default)]
    pub size: u64,
    pub downlink: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ResolvedDownlink {
    pub downlink: String,
    #[serde(default)]
    pub checksum: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChecksumXmlInfo {
    pub md5: String,
    pub total_size: Option<u64>,
}

pub fn parse_checksum_xml(xml: &str) -> Option<ChecksumXmlInfo> {
    let file_start = xml.find("<file ")?;
    let rest = &xml[file_start..];
    let tag_end = rest.find('>')?;
    let tag = &rest[..tag_end];

    let extract_attr = |attr: &str| -> Option<String> {
        let needle = format!("{attr}=\"");
        let start = tag.find(&needle)? + needle.len();
        let after = &tag[start..];
        let end = after.find('"')?;
        Some(after[..end].trim().to_string())
    };

    let md5 = extract_attr("md5")?.to_ascii_lowercase();
    if md5.len() != 32 || !md5.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let total_size = extract_attr("total_size").and_then(|s| s.parse::<u64>().ok());
    Some(ChecksumXmlInfo { md5, total_size })
}

pub fn select_linux_installer<'a>(
    installers: &'a [ProductInstaller],
    lang: &str,
) -> Option<&'a ProductInstaller> {
    let linux: Vec<&ProductInstaller> = installers
        .iter()
        .filter(|i| i.os.eq_ignore_ascii_case("linux") && !i.files.is_empty())
        .collect();
    if linux.is_empty() {
        return None;
    }

    let wanted = lang.trim().to_ascii_lowercase();
    let base_lang = wanted.split(['-', '_']).next().unwrap_or(&wanted);

    // 1. Exact language match (e.g. "pt-br" or "en")
    if !wanted.is_empty() {
        if let Some(m) = linux
            .iter()
            .copied()
            .find(|i| i.language.trim().to_ascii_lowercase() == wanted)
        {
            return Some(m);
        }
        // 2. Base language prefix match (e.g. "en-US" -> "en")
        if let Some(m) = linux.iter().copied().find(|i| {
            let il = i.language.trim().to_ascii_lowercase();
            il == base_lang || il.split(['-', '_']).next() == Some(base_lang)
        }) {
            return Some(m);
        }
    }

    // 3. Fallback to English, then first available Linux installer
    linux
        .iter()
        .copied()
        .find(|i| i.language.trim().eq_ignore_ascii_case("en"))
        .or_else(|| linux.first().copied())
}

pub fn installer_version_key(inst: &ProductInstaller) -> (String, String) {
    let ver = inst
        .version
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match ver {
        Some(v) => (v.to_string(), v.to_string()),
        None => {
            let id = inst
                .files
                .first()
                .map(|f| f.id.clone())
                .unwrap_or_else(|| inst.id.clone());
            (id.clone(), id)
        }
    }
}

/// Strip a trailing parenthesized revision suffix (e.g. ` (gog-2)`) if present.
fn strip_version_paren_suffix(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    match trimmed.rfind(" (") {
        Some(idx) if trimmed.ends_with(')') => Some(trimmed[..idx].trim()),
        _ => None,
    }
}

/// Compare two Gen 1 installer versions: GOG's API often decorates versions with a ` (gog-N)`
/// suffix that local `gameinfo` files do not carry, so strip it when only one side has one.
/// When both sides carry a parenthesized revision (e.g. `(gog-1)` vs `(gog-2)`), require an
/// exact match so packaging revisions are still detected as updates.
fn installer_versions_match(local: &str, remote: &str) -> bool {
    let l = local.trim();
    let r = remote.trim();
    if l.eq_ignore_ascii_case(r) {
        return true;
    }
    match (strip_version_paren_suffix(l), strip_version_paren_suffix(r)) {
        (Some(_), Some(_)) => false,
        (Some(l_base), None) => l_base.eq_ignore_ascii_case(r),
        (None, Some(r_base)) => l.eq_ignore_ascii_case(r_base),
        (None, None) => false,
    }
}

/// Whether a locally installed Gen 1 build corresponds to the installer identified by
/// `installer_key` (as returned by [`installer_version_key`]).
pub fn installer_matches_local(local: &LocalBuildInfo, installer_key: &str) -> bool {
    local
        .version_name
        .as_deref()
        .is_some_and(|v| installer_versions_match(v, installer_key))
        || installer_versions_match(&local.build_id, installer_key)
}

#[derive(Deserialize)]
struct ProductExpandedResponse {
    #[serde(default)]
    downloads: Option<ProductDownloadsSection>,
    #[serde(default)]
    dlcs: serde_json::Value,
}

#[derive(Deserialize)]
struct ProductDownloadsSection {
    #[serde(default)]
    installers: Vec<ProductInstaller>,
}

#[derive(Clone)]
pub struct LibraryClient {
    client: reqwest::Client,
    embed_base_url: String,
    content_base_url: String,
    /// GOG's servers for file lists. Each has all of them, under the same path.
    cdn_base_urls: Vec<String>,
    /// The one of them to ask first: the last one we moved to.
    cdn_in_use: Arc<AtomicUsize>,
    api_base_url: String,
}

impl LibraryClient {
    pub fn new() -> Result<Self, NebulaError> {
        Self::with_base_urls(
            DEFAULT_EMBED_BASE_URL.to_string(),
            DEFAULT_CONTENT_BASE_URL.to_string(),
            DEFAULT_CDN_BASE_URL.to_string(),
        )
        .map(|client| client.with_fallback_cdn(FALLBACK_CDN_BASE_URL.to_string()))
    }

    pub fn with_base_urls(
        embed_base_url: String,
        content_base_url: String,
        cdn_base_url: String,
    ) -> Result<Self, NebulaError> {
        let client = crate::http::client_builder()
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .read_timeout(Duration::from_secs(HTTP_READ_TIMEOUT_SECS))
            .build()?;
        Ok(Self {
            client,
            embed_base_url: embed_base_url.trim_end_matches('/').to_string(),
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            cdn_base_urls: vec![cdn_base_url],
            cdn_in_use: Arc::default(),
            api_base_url: DEFAULT_API_BASE_URL.to_string(),
        })
    }

    pub(crate) fn with_fallback_cdn(mut self, cdn_base_url: String) -> Self {
        self.cdn_base_urls.push(cdn_base_url);
        self
    }

    pub fn with_api_base_url(mut self, api_base_url: String) -> Self {
        self.api_base_url = api_base_url.trim_end_matches('/').to_string();
        self
    }

    pub fn content_base_url(&self) -> &str {
        &self.content_base_url
    }

    pub fn http_client(&self) -> &reqwest::Client {
        &self.client
    }

    pub async fn sync_library(&self, access_token: &str) -> Result<LibraryCache, NebulaError> {
        let mut games = Vec::new();
        let mut page = 1u32;
        loop {
            let url = format!(
                "{}/account/getFilteredProducts?mediaType=1&page={page}",
                self.embed_base_url
            );
            let page_data: FilteredProductsPage = self.get_json_bearer(&url, access_token).await?;
            for p in page_data.products {
                games.push(OwnedGame {
                    id: p.id,
                    title: p.title,
                    slug: p.slug,
                    image: p.image,
                    works_on: p.works_on,
                    dlc_count: p.dlc_count,
                });
            }
            if page >= page_data.total_pages || page_data.total_pages == 0 {
                break;
            }
            page += 1;
        }

        let owned_url = format!("{}/user/data/games", self.embed_base_url);
        let owned_resp: UserOwnedGamesResponse =
            self.get_json_bearer(&owned_url, access_token).await?;

        Ok(LibraryCache {
            synced_at: current_unix_secs(),
            user_id: None,
            games,
            owned_ids: owned_resp.owned,
        })
    }

    /// Syncs the GOG library for `tokens` and stamps the returned cache with
    /// `tokens.user_id` so cross-account ownership checks always apply.
    pub async fn sync_library_for(&self, tokens: &AuthTokens) -> Result<LibraryCache, NebulaError> {
        let mut cache = self.sync_library(&tokens.access_token).await?;
        cache.user_id = Some(tokens.user_id.clone());
        Ok(cache)
    }

    pub async fn fetch_builds(
        &self,
        product_id: &str,
        os: GameOs,
    ) -> Result<Vec<BuildItem>, NebulaError> {
        let url = format!(
            "{}/products/{product_id}/os/{}/builds?generation=2",
            self.content_base_url,
            os.as_gog_os()
        );
        let resp = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(NebulaError::Download(format!(
                "GOG builds API returned HTTP {}",
                status.as_u16()
            )));
        }
        let body: BuildsResponse = resp
            .json()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        Ok(body.items)
    }

    pub fn select_latest_public_build(builds: &[BuildItem]) -> Option<&BuildItem> {
        builds
            .iter()
            .find(|b| b.branch.is_none() && b.generation == 2)
    }

    pub async fn fetch_build_manifest(
        &self,
        build_link: &str,
    ) -> Result<BuildManifest, NebulaError> {
        let bytes = self.get_linked_list(build_link, BUILD_LISTS).await?;
        decompress_zlib_json(&bytes)
    }

    /// What GOG's patches from one build to another consist of. `None` if it has none.
    pub(crate) async fn fetch_patch_manifest(
        &self,
        product_id: &str,
        from_build: &str,
        to_build: &str,
    ) -> Result<Option<PatchManifest>, NebulaError> {
        #[derive(Deserialize)]
        struct Patch {
            link: String,
        }
        let url = format!(
            "{}/products/{product_id}/patches?_version=4&from_build_id={from_build}&to_build_id={to_build}",
            self.content_base_url
        );
        let resp = self.client.get(&url).send().await;
        let resp = resp.map_err(|e| NebulaError::Http(e.without_url()))?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(NebulaError::Download(format!(
                "GOG patches API returned HTTP {}",
                status.as_u16()
            )));
        }
        let patch: Patch = resp
            .json()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        let bytes = self.get_linked_list(&patch.link, PATCH_LISTS).await?;
        decompress_zlib_json(&bytes).map(Some)
    }

    pub(crate) async fn fetch_patch_list(
        &self,
        manifest_hash: &str,
    ) -> Result<PatchList, NebulaError> {
        let bytes = self.get_list(PATCH_LISTS, manifest_hash).await?;
        let envelope: PatchListEnvelope = decompress_zlib_json(&bytes)?;
        Ok(envelope.depot)
    }

    /// If the link fails, GOG's other servers can still have the list.
    async fn get_linked_list(&self, link: &str, folder: &str) -> Result<Vec<u8>, NebulaError> {
        match (self.get_bytes(link).await, link.rsplit_once('/')) {
            (Err(_), Some((_, hash))) => self.get_list(folder, hash).await,
            (result, _) => result,
        }
    }

    pub async fn fetch_depot_manifest(
        &self,
        manifest_hash: &str,
    ) -> Result<DepotManifestEnvelope, NebulaError> {
        let bytes = self.get_list(BUILD_LISTS, manifest_hash).await?;
        decompress_zlib_json(&bytes)
    }

    /// A list of files, from the first of GOG's servers that has it.
    async fn get_list(&self, folder: &str, manifest_hash: &str) -> Result<Vec<u8>, NebulaError> {
        let count = self.cdn_base_urls.len();
        let url =
            |server: usize| list_url(&self.cdn_base_urls[server % count], folder, manifest_hash);
        let first = self.cdn_in_use.load(Ordering::Relaxed);
        let mut result = self.get_bytes(&url(first)?).await;
        for server in first + 1..first + count {
            let Err(error) = &result else { break };
            warn!(%error, "GOG's server failed; using the next one");
            self.cdn_in_use.store(server % count, Ordering::Relaxed);
            result = self.get_bytes(&url(server)?).await;
        }
        result
    }

    pub async fn fetch_product_downloads(
        &self,
        product_id: &str,
        access_token: &str,
    ) -> Result<ProductDownloads, NebulaError> {
        let url = format!(
            "{}/products/{product_id}?expand=downloads",
            self.api_base_url
        );
        let resp: ProductExpandedResponse = self.get_json_bearer(&url, access_token).await?;
        let installers = resp.downloads.map(|d| d.installers).unwrap_or_default();

        // GOG returns `dlcs` as either `[]` or `{"products": [{"id": 123, ...}]}`
        let mut dlc_ids = Vec::new();
        if let Some(products) = resp.dlcs.get("products").and_then(|v| v.as_array()) {
            for p in products {
                if let Some(id) = p.get("id").and_then(|v| v.as_u64()) {
                    dlc_ids.push(id);
                }
            }
        } else if let Some(arr) = resp.dlcs.as_array() {
            for p in arr {
                if let Some(id) = p.get("id").and_then(|v| v.as_u64()) {
                    dlc_ids.push(id);
                }
            }
        }

        Ok(ProductDownloads {
            installers,
            dlc_ids,
        })
    }

    pub async fn resolve_downlink(
        &self,
        downlink_url: &str,
        access_token: &str,
    ) -> Result<ResolvedDownlink, NebulaError> {
        self.get_json_bearer(downlink_url, access_token).await
    }

    pub async fn fetch_checksum_xml(
        &self,
        checksum_url: &str,
    ) -> Result<Option<ChecksumXmlInfo>, NebulaError> {
        let bytes = self.get_bytes(checksum_url).await?;
        let text = String::from_utf8_lossy(&bytes);
        Ok(parse_checksum_xml(&text))
    }

    pub async fn check_update(&self, game: &GameConfig) -> Result<UpdateCheckStatus, NebulaError> {
        self.check_update_with_token(game, None).await
    }

    pub async fn check_update_with_token(
        &self,
        game: &GameConfig,
        access_token: Option<&str>,
    ) -> Result<UpdateCheckStatus, NebulaError> {
        let owned = access_token.map(str::to_string);
        self.check_update_with_token_provider(game, move || async move { owned })
            .await
    }

    /// Checks whether an update is available for `game`, calling `token_provider`
    /// lazily only when `game.os == GameOs::Linux` and no public Gen 2 Linux
    /// build exists (so Gen 1 MojoSetup installer metadata must be fetched with
    /// an OAuth token).
    pub async fn check_update_with_token_provider<F, Fut>(
        &self,
        game: &GameConfig,
        token_provider: F,
    ) -> Result<UpdateCheckStatus, NebulaError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Option<String>>,
    {
        let gog_id = game.gog_id.as_deref().ok_or_else(|| {
            NebulaError::Config(format!("game {} has no gog_id configured", game.name))
        })?;
        let local_info = match game.resolve_install_dir() {
            Some(dir) => read_local_build_info(&dir, gog_id)?,
            None => None,
        };

        let builds = match self.fetch_builds(gog_id, game.os).await {
            Ok(b) => b,
            Err(_) if game.os == GameOs::Linux => Vec::new(),
            Err(e) => return Err(e),
        };

        if let Some(latest) = Self::select_latest_public_build(&builds) {
            return match local_info {
                Some(local) if local.build_id == latest.build_id => {
                    Ok(UpdateCheckStatus::UpToDate {
                        build_id: latest.build_id.clone(),
                        version_name: latest.version_name.clone(),
                    })
                }
                Some(local) => Ok(UpdateCheckStatus::UpdateAvailable {
                    installed_build_id: local.build_id,
                    latest_build_id: latest.build_id.clone(),
                    latest_version_name: latest.version_name.clone(),
                }),
                None => Ok(UpdateCheckStatus::UnknownLocalBuild {
                    latest_build_id: latest.build_id.clone(),
                    latest_version_name: latest.version_name.clone(),
                }),
            };
        }

        if game.os == GameOs::Linux {
            let Some(token) = token_provider().await else {
                return Err(NebulaError::BuildNotFound(
                    "no public Gen 2 linux build found; sign in to check Gen 1 Linux installer updates"
                        .into(),
                ));
            };
            let downloads = self.fetch_product_downloads(gog_id, &token).await?;
            let lang = local_info
                .as_ref()
                .and_then(|l| l.language.as_deref())
                .unwrap_or("en-US");
            let installer = select_linux_installer(&downloads.installers, lang)
                .ok_or_else(|| NebulaError::BuildNotFound("no Linux installer found".into()))?;
            let (latest_key, latest_version) = installer_version_key(installer);

            return match local_info {
                Some(local) => {
                    let installed_ver = local.version_name.as_deref().unwrap_or(&local.build_id);
                    if installer_matches_local(&local, &latest_key) {
                        Ok(UpdateCheckStatus::UpToDate {
                            build_id: latest_key,
                            version_name: latest_version,
                        })
                    } else {
                        Ok(UpdateCheckStatus::UpdateAvailable {
                            installed_build_id: installed_ver.to_string(),
                            latest_build_id: latest_key,
                            latest_version_name: latest_version,
                        })
                    }
                }
                None => Ok(UpdateCheckStatus::UnknownLocalBuild {
                    latest_build_id: latest_key,
                    latest_version_name: latest_version,
                }),
            };
        }

        Err(NebulaError::BuildNotFound(format!(
            "no public Gen 2 {} build found",
            game.os.as_gog_os()
        )))
    }

    async fn get_json_bearer<T: for<'de> Deserialize<'de>>(
        &self,
        url: &str,
        access_token: &str,
    ) -> Result<T, NebulaError> {
        let resp = self
            .client
            .get(url)
            .bearer_auth(access_token)
            .send()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        let status = resp.status();
        if !status.is_success() {
            let reason = status.canonical_reason().unwrap_or("request failed");
            return Err(NebulaError::AuthHttp {
                status: status.as_u16(),
                message: reason.to_string(),
            });
        }
        resp.json::<T>()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))
    }

    async fn get_bytes(&self, url: &str) -> Result<Vec<u8>, NebulaError> {
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(NebulaError::Download(format!(
                "manifest fetch failed with HTTP {}",
                status.as_u16()
            )));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::unique_test_dir;
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_mock_router(
        routes: Vec<(String, u16, String)>,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_clone = captured.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                captured_clone.lock().unwrap().push(req.clone());
                let req_path = req
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("");
                let (status, body) = routes
                    .iter()
                    .find(|(pat, _, _)| req_path == pat)
                    .map(|(_, s, b)| (*s, b.clone()))
                    .unwrap_or((404, r#"{"error":"not found"}"#.into()));
                let reason = if status == 200 { "OK" } else { "Error" };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        (format!("http://{addr}"), captured)
    }

    #[tokio::test]
    async fn test_sync_library_paginates_caches_and_searches() {
        let page1 = r#"{
            "page": 1,
            "totalPages": 2,
            "totalProducts": 2,
            "products": [{
                "id": 1456460669,
                "title": "Baldur's Gate 3",
                "slug": "baldurs_gate_3",
                "image": "//images/bg3",
                "worksOn": {"Windows": true, "Mac": true, "Linux": false},
                "isGame": true,
                "dlcCount": 2
            }]
        }"#;
        let page2 = r#"{
            "page": 2,
            "totalPages": 2,
            "totalProducts": 2,
            "products": [{
                "id": 1207658924,
                "title": "Hollow Knight",
                "slug": "hollow_knight",
                "image": "//images/hk",
                "worksOn": {"Windows": true, "Mac": true, "Linux": true},
                "isGame": true,
                "dlcCount": 0
            }]
        }"#;
        let owned = r#"{"owned": [1456460669, 1157299235, 1207658924]}"#;

        let (base, captured) = spawn_mock_router(vec![
            (
                "/account/getFilteredProducts?mediaType=1&page=1".into(),
                200,
                page1.into(),
            ),
            (
                "/account/getFilteredProducts?mediaType=1&page=2".into(),
                200,
                page2.into(),
            ),
            ("/user/data/games".into(), 200, owned.into()),
        ])
        .await;

        let client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
        let cache = client.sync_library("SECRET_BEARER").await.unwrap();
        assert_eq!(cache.games.len(), 2);
        assert!(cache.owned_id_set().contains(&1157299235));

        // Verify Bearer header was sent
        let reqs = captured.lock().unwrap().clone();
        assert!(reqs
            .iter()
            .all(|r| r.contains("authorization: Bearer SECRET_BEARER")
                || r.contains("Authorization: Bearer SECRET_BEARER")));

        let dir = unique_test_dir("cache");
        let cache_path = dir.join("library_cache.json");
        save_library_cache_atomic(&cache_path, &cache).unwrap();
        let reloaded = load_library_cache(&cache_path).unwrap().unwrap();
        assert_eq!(reloaded.games.len(), 2);
        assert_eq!(reloaded.search("baldur").len(), 1);
        assert_eq!(
            reloaded.resolve_game("1456460669").unwrap().slug,
            "baldurs_gate_3"
        );
        assert_eq!(
            reloaded.resolve_game("hollow_knight").unwrap().id,
            1207658924
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_check_update_detects_up_to_date_update_available_and_unknown_local() {
        let builds_json = r#"{
            "items": [
                {
                    "build_id": "999999",
                    "product_id": "1456460669",
                    "os": "windows",
                    "branch": "beta",
                    "version_name": "Beta",
                    "public": true,
                    "date_published": "2026-12-10T00:00:00+0000",
                    "generation": 2,
                    "link": "https://cdn/beta"
                },
                {
                    "build_id": "60271740596998219",
                    "product_id": "1456460669",
                    "os": "windows",
                    "branch": null,
                    "version_name": "Patch8_HotFix11",
                    "public": true,
                    "date_published": "2026-12-02T20:28:57+0000",
                    "generation": 2,
                    "link": "https://cdn/main"
                }
            ]
        }"#;
        let (base, _) = spawn_mock_router(vec![(
            "/products/1456460669/os/windows/builds?generation=2".into(),
            200,
            builds_json.into(),
        )])
        .await;
        let client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();

        let dir = unique_test_dir("upd");
        let bin_dir = dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let exe = bin_dir.join("bg3_dx11.exe");
        std::fs::write(&exe, b"stub").unwrap();
        let game = GameConfig {
            name: "Baldur's Gate 3".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe,
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };

        // 3. Unknown local build
        assert_eq!(
            client.check_update(&game).await.unwrap(),
            UpdateCheckStatus::UnknownLocalBuild {
                latest_build_id: "60271740596998219".into(),
                latest_version_name: "Patch8_HotFix11".into(),
            }
        );

        // 1. Up to date
        let info_path = dir.join("goggame-1456460669.info");
        std::fs::write(&info_path, r#"{"buildId":"60271740596998219"}"#).unwrap();
        assert_eq!(
            client.check_update(&game).await.unwrap(),
            UpdateCheckStatus::UpToDate {
                build_id: "60271740596998219".into(),
                version_name: "Patch8_HotFix11".into(),
            }
        );

        // 2. Update available
        std::fs::write(&info_path, r#"{"buildId":"60063145568665078"}"#).unwrap();
        assert_eq!(
            client.check_update(&game).await.unwrap(),
            UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "60063145568665078".into(),
                latest_build_id: "60271740596998219".into(),
                latest_version_name: "Patch8_HotFix11".into(),
            }
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_linux_gen1_product_downloads_checksum_and_update_check_fallback() {
        let xml = r#"<file name="bg2ee.sh" available="1" md5="911877C9EC3E8A0D76A80A17FA71208D" chunks="1" total_size="12345"></file>"#;
        let parsed_xml = parse_checksum_xml(xml).expect("checksum parsed");
        assert_eq!(parsed_xml.md5, "911877c9ec3e8a0d76a80a17fa71208d");
        assert_eq!(parsed_xml.total_size, Some(12345));

        let (base_url, captured) = spawn_mock_router(vec![
            (
                "/products/1207666373/os/linux/builds".into(),
                200,
                r#"{"items":[]}"#.into(),
            ),
            (
                "/products/1207666373?expand=downloads".into(),
                200,
                r#"{
                    "downloads": {
                        "installers": [
                            {
                                "id": "installer_linux_fr",
                                "name": "BG2EE",
                                "os": "linux",
                                "language": "fr",
                                "version": "2.7.3.0",
                                "total_size": 1000,
                                "files": [{"id": "fr3installer0", "size": 1000, "downlink": "http://example/dl-fr"}]
                            },
                            {
                                "id": "installer_linux_en",
                                "name": "BG2EE",
                                "os": "linux",
                                "language": "en",
                                "version": "2.7.3.0",
                                "total_size": 1000,
                                "files": [{"id": "en3installer0", "size": 1000, "downlink": "http://example/dl-en"}]
                            }
                        ]
                    },
                    "dlcs": {
                        "products": [{"id": 2119788107}]
                    }
                }"#
                .into(),
            ),
        ])
        .await;
        let _ = captured;

        let client =
            LibraryClient::with_base_urls(base_url.clone(), base_url.clone(), base_url.clone())
                .unwrap()
                .with_api_base_url(base_url);

        let dl = client
            .fetch_product_downloads("1207666373", "tok-lin")
            .await
            .unwrap();
        assert_eq!(dl.dlc_ids, vec![2119788107]);
        let selected = select_linux_installer(&dl.installers, "en-US").unwrap();
        assert_eq!(selected.id, "installer_linux_en");
        let selected_fr = select_linux_installer(&dl.installers, "fr-FR").unwrap();
        assert_eq!(selected_fr.id, "installer_linux_fr");

        let dir = unique_test_dir("linux_upd");
        let start_sh = dir.join("start.sh");
        std::fs::write(&start_sh, b"#!/bin/sh\n").unwrap();
        let game = GameConfig {
            name: "BG2EE".into(),
            gog_id: Some("1207666373".into()),
            os: GameOs::Linux,
            exe: start_sh,
            prefix: PathBuf::new(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };

        // gameinfo matching 2.7.3.0 -> UpToDate
        std::fs::write(
            dir.join("gameinfo"),
            "Baldur's Gate II\n2.7.3.0\n91496\nen-US\n1207666373\n",
        )
        .unwrap();
        assert_eq!(
            client
                .check_update_with_token(&game, Some("tok-lin"))
                .await
                .unwrap(),
            UpdateCheckStatus::UpToDate {
                build_id: "2.7.3.0".into(),
                version_name: "2.7.3.0".into(),
            }
        );

        // Older gameinfo 2.6.0.0 -> UpdateAvailable
        std::fs::write(
            dir.join("gameinfo"),
            "Baldur's Gate II\n2.6.0.0\n80000\nen-US\n1207666373\n",
        )
        .unwrap();
        assert_eq!(
            client
                .check_update_with_token(&game, Some("tok-lin"))
                .await
                .unwrap(),
            UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "2.6.0.0".into(),
                latest_build_id: "2.7.3.0".into(),
                latest_version_name: "2.7.3.0".into(),
            }
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_installer_matches_local_detects_gog_packaging_revisions() {
        let local_with_suffix = LocalBuildInfo {
            build_id: "1.0.0 (gog-1)".into(),
            version_name: Some("1.0.0 (gog-1)".into()),
            source: crate::manifest::InstallSource::MojoSetup,
            language: Some("en-US".into()),
            include_dlcs: Some(true),
            installed_dlcs: Some(vec![]),
        };
        assert!(installer_matches_local(&local_with_suffix, "1.0.0 (gog-1)"));
        assert!(
            !installer_matches_local(&local_with_suffix, "1.0.0 (gog-2)"),
            "two different GOG packaging revisions must not compare equal"
        );

        let local_gameinfo_no_suffix = LocalBuildInfo {
            build_id: "50123".into(),
            version_name: Some("1.0.0".into()),
            source: crate::manifest::InstallSource::MojoSetup,
            language: Some("en-US".into()),
            include_dlcs: None,
            installed_dlcs: None,
        };
        assert!(installer_matches_local(
            &local_gameinfo_no_suffix,
            "1.0.0 (gog-2)"
        ));
        assert!(!installer_matches_local(
            &local_gameinfo_no_suffix,
            "1.1.0 (gog-2)"
        ));
    }

    #[test]
    fn test_cover_image_urls_builds_392_and_fallback_https_urls() {
        assert_eq!(
            cover_image_urls("//images-2.gog-statics.com/89b5917e"),
            vec![
                "https://images-2.gog-statics.com/89b5917e_392.jpg".to_string(),
                "https://images-2.gog-statics.com/89b5917e.jpg".to_string(),
            ]
        );
        assert_eq!(
            cover_image_urls("https://images-1.gog-statics.com/abc/"),
            vec![
                "https://images-1.gog-statics.com/abc_392.jpg".to_string(),
                "https://images-1.gog-statics.com/abc.jpg".to_string(),
            ]
        );
        assert_eq!(
            cover_image_urls("https://images-1.gog-statics.com/already.jpg"),
            vec!["https://images-1.gog-statics.com/already.jpg".to_string()]
        );
        assert!(cover_image_urls("   ").is_empty());
    }

    #[tokio::test]
    async fn test_check_update_with_token_provider_is_lazy_for_linux() {
        use std::collections::BTreeMap;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let first = req.lines().next().unwrap_or("");
                let (status, body) = if first.contains("/products/1001/os/linux/builds") {
                    (
                        "200 OK",
                        r#"{"items":[{"build_id":"b_lin_2","product_id":"1001","os":"linux","branch":null,"version_name":"v2.0","public":true,"date_published":"2026-12-10T00:00:00+0000","generation":2,"link":"http://example/m"}]}"#,
                    )
                } else if first.contains("/products/1002/os/linux/builds") {
                    ("200 OK", r#"{"items":[]}"#)
                } else if first.contains("/products/1002?expand=downloads") {
                    (
                        "200 OK",
                        r#"{"downloads":{"installers":[{"id":"i1","os":"linux","language":"en","version":"1.5.0","total_size":10,"files":[{"id":"f1","size":10,"downlink":"http://example/dl"}]}]},"dlcs":[]}"#,
                    )
                } else {
                    ("404 Not Found", "{}")
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let base = format!("http://{addr}");
        let client = LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone())
            .unwrap()
            .with_api_base_url(base);

        // Gen 2 Linux game: token provider must NOT be called.
        let gen2_calls = Arc::new(AtomicUsize::new(0));
        let gen2_calls_cb = gen2_calls.clone();
        let gen2_game = GameConfig {
            name: "Gen2 Linux".into(),
            gog_id: Some("1001".into()),
            os: GameOs::Linux,
            exe: std::path::PathBuf::from("/nonexistent/start.sh"),
            prefix: std::path::PathBuf::new(),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        let status = client
            .check_update_with_token_provider(&gen2_game, move || async move {
                gen2_calls_cb.fetch_add(1, Ordering::SeqCst);
                Some("should-not-be-used".into())
            })
            .await
            .unwrap();
        assert_eq!(
            status,
            UpdateCheckStatus::UnknownLocalBuild {
                latest_build_id: "b_lin_2".into(),
                latest_version_name: "v2.0".into(),
            }
        );
        assert_eq!(
            gen2_calls.load(Ordering::SeqCst),
            0,
            "Gen 2 Linux update check must not invoke token provider"
        );

        // Gen 1 Linux game (empty Gen 2 builds): token provider IS invoked once.
        let gen1_calls = Arc::new(AtomicUsize::new(0));
        let gen1_calls_cb = gen1_calls.clone();
        let gen1_game = GameConfig {
            name: "Gen1 Linux".into(),
            gog_id: Some("1002".into()),
            os: GameOs::Linux,
            exe: std::path::PathBuf::from("/nonexistent/start.sh"),
            prefix: std::path::PathBuf::new(),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        let status = client
            .check_update_with_token_provider(&gen1_game, move || async move {
                gen1_calls_cb.fetch_add(1, Ordering::SeqCst);
                Some("tok-gen1".into())
            })
            .await
            .unwrap();
        assert_eq!(
            status,
            UpdateCheckStatus::UnknownLocalBuild {
                latest_build_id: "1.5.0".into(),
                latest_version_name: "1.5.0".into(),
            }
        );
        assert_eq!(
            gen1_calls.load(Ordering::SeqCst),
            1,
            "Gen 1 Linux fallback must invoke token provider exactly once"
        );

        srv.abort();
    }

    #[test]
    fn test_library_cache_user_id_roundtrip_and_legacy_compat() {
        let dir = unique_test_dir("cache_user_id");
        let path = dir.join("library_cache.json");

        // New cache with user_id round-trips cleanly
        let cache = LibraryCache {
            synced_at: 12345,
            user_id: Some("12345678901234567".into()),
            games: vec![],
            owned_ids: vec![1, 2],
        };
        save_library_cache_atomic(&path, &cache).unwrap();
        let reloaded = load_library_cache(&path).unwrap().unwrap();
        assert_eq!(reloaded.user_id.as_deref(), Some("12345678901234567"));
        assert_eq!(reloaded.owned_ids, vec![1, 2]);

        // Legacy cache JSON without `user_id` field loads with user_id == None
        let legacy_json = r#"{"synced_at":999,"games":[],"owned_ids":[42]}"#;
        std::fs::write(&path, legacy_json).unwrap();
        let legacy = load_library_cache(&path).unwrap().unwrap();
        assert_eq!(legacy.user_id, None);
        assert_eq!(legacy.owned_ids, vec![42]);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
