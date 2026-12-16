use std::collections::HashSet;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::auth::current_unix_secs;
use crate::config::{GameConfig, GameOs};
use crate::error::NebulaError;
use crate::manifest::{
    decompress_zlib_json, meta_url, read_local_build_info, BuildItem, BuildManifest,
    BuildsResponse, DepotManifestEnvelope,
};

const DEFAULT_EMBED_BASE_URL: &str = "https://embed.gog.com";
const DEFAULT_CONTENT_BASE_URL: &str = "https://content-system.gog.com";
const DEFAULT_CDN_BASE_URL: &str = "https://gog-cdn-fastly.gog.com";
const HTTP_CONNECT_TIMEOUT_SECS: u64 = 15;
const HTTP_READ_TIMEOUT_SECS: u64 = 30;

static CACHE_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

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
}

pub fn load_library_cache(path: &Path) -> Result<Option<LibraryCache>, NebulaError> {
    match std::fs::read_to_string(path) {
        Ok(raw) => Ok(Some(serde_json::from_str(&raw)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(NebulaError::Io(e)),
    }
}

pub fn save_library_cache_atomic(path: &Path, cache: &LibraryCache) -> Result<(), NebulaError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| NebulaError::Config("library cache path has no parent directory".into()))?;
    std::fs::create_dir_all(parent)?;
    let serialized = serde_json::to_string_pretty(cache)?;
    let seq = CACHE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("library_cache.json");
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    {
        let mut f = std::fs::File::create(&tmp_path)?;
        f.write_all(serialized.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)?;
    Ok(())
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

#[derive(Clone)]
pub struct LibraryClient {
    client: reqwest::Client,
    embed_base_url: String,
    content_base_url: String,
    cdn_base_url: String,
}

impl LibraryClient {
    pub fn new() -> Result<Self, NebulaError> {
        Self::with_base_urls(
            DEFAULT_EMBED_BASE_URL.to_string(),
            DEFAULT_CONTENT_BASE_URL.to_string(),
            DEFAULT_CDN_BASE_URL.to_string(),
        )
    }

    pub fn with_base_urls(
        embed_base_url: String,
        content_base_url: String,
        cdn_base_url: String,
    ) -> Result<Self, NebulaError> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .read_timeout(Duration::from_secs(HTTP_READ_TIMEOUT_SECS))
            .user_agent(concat!("gog-nebula/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            client,
            embed_base_url: embed_base_url.trim_end_matches('/').to_string(),
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            cdn_base_url: cdn_base_url.trim_end_matches('/').to_string(),
        })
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
            let page_data: FilteredProductsPage =
                self.get_json_bearer(&url, access_token).await?;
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
            games,
            owned_ids: owned_resp.owned,
        })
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
                "GOG builds API returned HTTP {} for product {product_id}",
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

    pub async fn fetch_build_manifest(&self, build_link: &str) -> Result<BuildManifest, NebulaError> {
        let bytes = self.get_bytes(build_link).await?;
        decompress_zlib_json(&bytes)
    }

    pub async fn fetch_depot_manifest(
        &self,
        manifest_hash: &str,
    ) -> Result<DepotManifestEnvelope, NebulaError> {
        let url = meta_url(&self.cdn_base_url, manifest_hash)?;
        let bytes = self.get_bytes(&url).await?;
        decompress_zlib_json(&bytes)
    }

    pub async fn check_update(&self, game: &GameConfig) -> Result<UpdateCheckStatus, NebulaError> {
        let gog_id = game.gog_id.as_deref().ok_or_else(|| {
            NebulaError::Config(format!(
                "game `{}` has no `gog_id` configured",
                game.name
            ))
        })?;
        let builds = self.fetch_builds(gog_id, game.os).await?;
        let latest = Self::select_latest_public_build(&builds).ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "no public Gen 2 {} build found for product {gog_id}",
                game.os.as_gog_os()
            ))
        })?;

        let local_info = match game.resolve_install_dir() {
            Some(dir) => read_local_build_info(&dir, gog_id)?,
            None => None,
        };

        match local_info {
            Some(local) if local.build_id == latest.build_id => Ok(UpdateCheckStatus::UpToDate {
                build_id: latest.build_id.clone(),
                version_name: latest.version_name.clone(),
            }),
            Some(local) => Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: local.build_id,
                latest_build_id: latest.build_id.clone(),
                latest_version_name: latest.version_name.clone(),
            }),
            None => Ok(UpdateCheckStatus::UnknownLocalBuild {
                latest_build_id: latest.build_id.clone(),
                latest_version_name: latest.version_name.clone(),
            }),
        }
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
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn unique_test_dir(prefix: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_lib_{prefix}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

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
            ("/account/getFilteredProducts?mediaType=1&page=1".into(), 200, page1.into()),
            ("/account/getFilteredProducts?mediaType=1&page=2".into(), 200, page2.into()),
            ("/user/data/games".into(), 200, owned.into()),
        ])
        .await;

        let client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
        let cache = client.sync_library("SECRET_BEARER").await.unwrap();
        assert_eq!(cache.games.len(), 2);
        assert!(cache.owned_id_set().contains(&1157299235));

        // Verify Bearer header was sent
        let reqs = captured.lock().unwrap().clone();
        assert!(reqs.iter().all(|r| r.contains("authorization: Bearer SECRET_BEARER") || r.contains("Authorization: Bearer SECRET_BEARER")));

        let dir = unique_test_dir("cache");
        let cache_path = dir.join("library_cache.json");
        save_library_cache_atomic(&cache_path, &cache).unwrap();
        let reloaded = load_library_cache(&cache_path).unwrap().unwrap();
        assert_eq!(reloaded.games.len(), 2);
        assert_eq!(reloaded.search("baldur").len(), 1);
        assert_eq!(reloaded.resolve_game("1456460669").unwrap().slug, "baldurs_gate_3");
        assert_eq!(reloaded.resolve_game("hollow_knight").unwrap().id, 1207658924);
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
}
