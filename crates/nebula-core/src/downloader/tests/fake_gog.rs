//! A GOG with several builds of one game, and the game installed from one of them.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::future::{pending, Future};
use std::os::unix::fs::symlink;
use std::path::Path;
use std::sync::{Arc, Mutex};

use oxidelta::compress::encoder::{encode_all, CompressOptions};
use serde_json::json;
use tokio::sync::watch;

use crate::config::{AppConfig, GameConfig, GameOs};
use crate::downloader::test_support::{
    make_chunk, mock_tokens, spawn_route_server, zlib_compress, RouteAction,
};
use crate::downloader::{
    estimate_update_size, update_game, verify_game, ConcurrencyMode, DownloadProgress,
    InstallSummary, UpdateOptions, UpdateSize,
};
use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{
    md5_hex, save_install_record_atomic, DepotChunk, InstallRecord, InstallSource,
};

pub(super) const GAME: &str = "7788";
/// Owned, too.
pub(super) const DLC: &str = "8899";
pub(super) const SLUG: &str = "stub";
pub(super) const TITLE: &str = "Stub Game";

#[derive(Clone)]
pub(super) enum Item {
    /// Made of these chunks.
    File(&'static str, Vec<Vec<u8>>),
    /// Stored in the small-files container of its depot.
    Small(&'static str, &'static [u8]),
    Link(&'static str, &'static str),
}

#[derive(Clone)]
pub(super) struct Build {
    pub(super) id: &'static str,
    /// The product a depot belongs to, and its content.
    pub(super) depots: Vec<(&'static str, Vec<Item>)>,
}

pub(super) fn build(id: &'static str, items: Vec<Item>) -> Build {
    Build {
        id,
        depots: vec![(GAME, items)],
    }
}

/// The chunk that holds a depot's small files.
fn small_files(items: &[Item]) -> Vec<u8> {
    items
        .iter()
        .filter_map(|item| match item {
            Item::Small(_, data) => Some(*data),
            _ => None,
        })
        .flatten()
        .copied()
        .collect()
}

/// What GOG offers to turn a file of one build into the one of another.
#[derive(Clone)]
pub(super) struct Patch {
    pub(super) from: &'static str,
    pub(super) to: &'static str,
    pub(super) old: Vec<u8>,
    pub(super) new: Vec<u8>,
    /// In pieces, as it is downloaded.
    pub(super) delta: Vec<Vec<u8>>,
}

pub(super) fn patch(from: &'static str, to: &'static str, old: &[u8], new: &[u8]) -> Patch {
    let mut delta = Vec::new();
    encode_all(&mut delta, old, new, CompressOptions::default()).unwrap();
    let middle = delta.len() / 2;
    Patch {
        from,
        to,
        old: old.to_vec(),
        new: new.to_vec(),
        delta: vec![delta[..middle].to_vec(), delta[middle..].to_vec()],
    }
}

impl Patch {
    pub(super) fn packed_size(&self) -> u64 {
        let chunks = self.delta.iter().map(|raw| make_chunk(raw).0);
        chunks.map(|chunk| chunk.compressed_size).sum()
    }
}

type OnChunk = Box<dyn Fn() + Send>;

pub(super) struct FakeGog {
    base: String,
    requests: Arc<Mutex<Vec<String>>>,
    actions: Arc<Mutex<HashMap<String, RouteAction>>>,
    on_chunk: Arc<Mutex<Option<OnChunk>>>,
}

fn chunk_path(chunk: &DepotChunk) -> String {
    path_in("chunks", &chunk.compressed_md5)
}

fn patch_chunk_path(chunk: &DepotChunk) -> String {
    path_in("patches", &chunk.compressed_md5)
}

fn path_in(store: &str, md5: &str) -> String {
    format!("/cdn/{store}/{}/{}/{md5}", &md5[0..2], &md5[2..4])
}

impl FakeGog {
    /// The last build is the newest one.
    pub(super) async fn start(builds: &[Build]) -> Self {
        Self::start_with_patches(builds, &[]).await
    }

    pub(super) async fn start_with_patches(builds: &[Build], patches: &[Patch]) -> Self {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let actions = Arc::new(Mutex::new(HashMap::new()));
        let on_chunk = Arc::new(Mutex::new(None::<OnChunk>));
        let (seen, answers, called) = (requests.clone(), actions.clone(), on_chunk.clone());
        let (builds, patches) = (builds.to_vec(), patches.to_vec());
        let base = spawn_route_server(
            move |base| {
                let mut routes = routes(base, &builds);
                add_patches(&mut routes, base, &patches);
                routes
            },
            move |line| {
                let target = line.split_whitespace().nth(1).unwrap_or_default();
                let path = target.split('?').next().unwrap_or_default().to_string();
                let action = {
                    let answers = answers.lock().unwrap();
                    answers.get(target).or_else(|| answers.get(&path)).copied()
                };
                if let Some(call) = called.lock().unwrap().as_ref() {
                    if path.starts_with("/cdn/chunks/") {
                        call();
                    }
                }
                seen.lock().unwrap().push(path);
                action.unwrap_or(RouteAction::Serve)
            },
        )
        .await;
        Self {
            base,
            requests,
            actions,
            on_chunk,
        }
    }

    pub(super) fn client(&self) -> LibraryClient {
        let url = || self.base.clone();
        LibraryClient::with_base_urls(url(), url(), url())
            .unwrap()
            .with_api_base_url(url())
    }

    /// Answers requests for this chunk differently from now on.
    pub(super) fn answer_chunk(&self, raw: &[u8], action: RouteAction) {
        let path = chunk_path(&make_chunk(raw).0);
        self.actions.lock().unwrap().insert(path, action);
    }

    /// Calls this for each requested chunk, before it is sent.
    pub(super) fn on_chunk(&self, call: impl Fn() + Send + 'static) {
        *self.on_chunk.lock().unwrap() = Some(Box::new(call));
    }

    /// For a path without its query, or with all of it.
    pub(super) fn answer_path(&self, path: &str, action: RouteAction) {
        self.actions.lock().unwrap().insert(path.into(), action);
    }

    pub(super) fn chunk_requests(&self) -> Vec<String> {
        let requests = self.requests.lock().unwrap();
        let chunks = requests.iter().filter(|p| p.starts_with("/cdn/chunks/"));
        chunks.cloned().collect()
    }

    pub(super) fn answer_patch(&self, patch: &Patch, action: RouteAction) {
        for raw in &patch.delta {
            self.answer_path(&patch_chunk_path(&make_chunk(raw).0), action);
        }
    }

    pub(super) fn requests_for_path(&self, path: &str) -> usize {
        let requests = self.requests.lock().unwrap();
        requests.iter().filter(|p| *p == path).count()
    }

    pub(super) fn patch_requests(&self) -> usize {
        let requests = self.requests.lock().unwrap();
        let chunks = requests.iter().filter(|p| p.starts_with("/cdn/patches/"));
        chunks.count()
    }

    /// Whether a link to download content of this product was asked for.
    pub(super) fn asked_for_link(&self, product: &str) -> bool {
        let link = format!("/products/{product}/secure_link");
        self.requests.lock().unwrap().contains(&link)
    }

    pub(super) fn requests_for_chunk(&self, raw: &[u8]) -> usize {
        let path = chunk_path(&make_chunk(raw).0);
        self.chunk_requests().iter().filter(|p| **p == path).count()
    }
}

fn routes(base: &str, builds: &[Build]) -> HashMap<String, Vec<u8>> {
    let mut routes = HashMap::new();
    let listed: Vec<_> = builds
        .iter()
        .enumerate()
        .map(|(i, build)| {
            json!({
                "build_id": build.id, "product_id": GAME, "version_name": format!("v{}", build.id),
                "os": "windows", "public": true, "generation": 2,
                "date_published": format!("2026-01-{:02}T00:00:00+0000", i + 1),
                "link": format!("{base}/meta/{}", build.id),
            })
        })
        .rev()
        .collect();
    routes.insert(
        format!("/products/{GAME}/os/windows/builds"),
        json!({ "items": listed }).to_string().into_bytes(),
    );
    routes.insert(
        "/secure_link".into(),
        json!({"urls": [{"url_format": format!("{base}/cdn/{{path}}"), "parameters": {"path": "chunks"}}]})
            .to_string()
            .into_bytes(),
    );
    for build in builds {
        let mut depots = Vec::new();
        for (product, items) in &build.depots {
            let mut small_offset = 0;
            let mut listed = Vec::new();
            for item in items {
                listed.push(match item {
                    Item::File(path, chunks) => {
                        // As in three games on 2027-01-01: only a file of several
                        // chunks has a checksum of its own.
                        let whole = (chunks.len() > 1).then(|| md5_hex(&chunks.concat()));
                        let chunks: Vec<_> = chunks.iter().map(|raw| make_chunk(raw)).collect();
                        for (chunk, packed) in &chunks {
                            routes.insert(chunk_path(chunk), packed.clone());
                        }
                        let chunks: Vec<_> = chunks.into_iter().map(|(chunk, _)| chunk).collect();
                        json!({"type": "DepotFile", "path": path, "md5": whole, "chunks": chunks})
                    }
                    Item::Small(path, data) => {
                        let sfc_ref = json!({"offset": small_offset, "size": data.len()});
                        small_offset += data.len();
                        let (chunk, _) = make_chunk(data);
                        json!({"type": "DepotFile", "path": path, "chunks": [chunk], "sfcRef": sfc_ref})
                    }
                    Item::Link(path, target) => {
                        json!({"type": "DepotLink", "path": path, "target": target})
                    }
                });
            }
            let mut depot = json!({ "items": listed });
            let small = small_files(items);
            if !small.is_empty() {
                let (chunk, packed) = make_chunk(&small);
                routes.insert(chunk_path(&chunk), packed);
                depot["smallFilesContainer"] = json!({"chunks": [chunk]});
            }
            let body = json!({ "depot": depot }).to_string();
            let hash = md5_hex(format!("{}{product}{body}", build.id).as_bytes());
            routes.insert(
                format!(
                    "/content-system/v2/meta/{}/{}/{hash}",
                    &hash[0..2],
                    &hash[2..4]
                ),
                zlib_compress(body.as_bytes()),
            );
            depots.push(json!({"productId": product, "languages": ["*"], "manifest": hash}));
        }
        let manifest = json!({
            "version": 2, "baseProductId": GAME, "installDirectory": "Stub", "depots": depots,
        });
        routes.insert(
            format!("/meta/{}", build.id),
            zlib_compress(manifest.to_string().as_bytes()),
        );
    }
    routes
}

pub(super) fn patch_link_path() -> String {
    format!("/products/{GAME}/secure_link?_version=2&generation=2&path=/&root=/patches/store")
}

/// The answer to the lookup and both lists are as GOG's were on 2027-01-02, for
/// Stardew Valley. The link to the chunks was checked with Haven Park.
fn add_patches(routes: &mut HashMap<String, Vec<u8>>, base: &str, patches: &[Patch]) {
    let link = json!({"urls": [{"url_format": format!("{base}/cdn/{{path}}"), "parameters": {"path": "patches"}}]});
    routes.insert(patch_link_path(), link.to_string().into_bytes());
    let mut by_builds = BTreeMap::<_, Vec<_>>::new();
    for patch in patches {
        by_builds
            .entry((patch.from, patch.to))
            .or_default()
            .push(patch);
    }
    for ((from, to), patches) in by_builds {
        let mut items = Vec::new();
        for patch in patches {
            let chunks: Vec<_> = patch.delta.iter().map(|raw| make_chunk(raw)).collect();
            for (chunk, packed) in &chunks {
                routes.insert(patch_chunk_path(chunk), packed.clone());
            }
            let chunks: Vec<_> = chunks.into_iter().map(|(chunk, _)| chunk).collect();
            items.push(json!({
                "type": "DepotDiff", "path_source": "a", "path_target": "a",
                "md5": md5_hex(&patch.delta.concat()),
                "md5_source": md5_hex(&patch.old), "md5_target": md5_hex(&patch.new),
                "chunks": chunks,
            }));
        }
        let mut list = |body: serde_json::Value| {
            let body = body.to_string();
            let hash = md5_hex(body.as_bytes());
            let path = format!(
                "/content-system/v2/patches/meta/{}/{}/{hash}",
                &hash[0..2],
                &hash[2..4]
            );
            routes.insert(path.clone(), zlib_compress(body.as_bytes()));
            (hash, path)
        };
        let (hash, _) = list(json!({"version": 2, "depot": {"items": items}}));
        let (_, path) = list(json!({
            "baseProductId": GAME, "algorithm": "xdelta3",
            "buildId_source": from, "buildId_target": to,
            "depots": [{"productId": GAME, "manifest": hash, "languages": ["en-US"]}],
        }));
        let patch = json!({
            "id": "1", "from_build_id": from, "to_build_id": to, "link": format!("{base}{path}"),
        });
        routes.insert(
            format!(
                "{}?_version=4&from_build_id={from}&to_build_id={to}",
                patches_path()
            ),
            patch.to_string().into_bytes(),
        );
    }
}

/// Where the updater asks for patches.
pub(super) fn patches_path() -> String {
    format!("/products/{GAME}/patches")
}

/// Puts the build's files into `dir`, as Nebula would have installed them.
pub(super) fn install_on_disk(dir: &Path, build: &Build) {
    let mut files = Vec::new();
    for item in build.depots.iter().flat_map(|(_, items)| items) {
        let (Item::File(path, _) | Item::Small(path, _) | Item::Link(path, _)) = item;
        let target = dir.join(path);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        match item {
            Item::File(_, chunks) => fs::write(target, chunks.concat()).unwrap(),
            Item::Small(_, data) => fs::write(target, data).unwrap(),
            Item::Link(_, to) => symlink(to, target).unwrap(),
        }
        files.push(path.to_string());
    }
    let products = build.depots.iter().map(|(product, _)| *product);
    let record = InstallRecord {
        product_id: GAME.into(),
        build_id: build.id.into(),
        version_name: format!("v{}", build.id),
        os: GameOs::Windows,
        language: "en-US".into(),
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: true,
        installed_dlcs: products
            .filter(|p| *p != GAME)
            .map(str::to_string)
            .collect(),
        files,
        file_md5s: BTreeMap::new(),
    };
    save_install_record_atomic(dir, &record).unwrap();
}

pub(super) fn config_with_game(dir: &Path, os: GameOs) -> AppConfig {
    let mut config = AppConfig::default_for_host();
    config.games.clear();
    config.add_game(
        SLUG.into(),
        GameConfig {
            name: TITLE.into(),
            gog_id: Some(GAME.into()),
            os,
            exe: dir.join("game.bin"),
            prefix: dir.to_path_buf(),
            install_dir: Some(dir.to_path_buf()),
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    config
}

pub(super) fn owned() -> HashSet<u64> {
    HashSet::from([GAME, DLC].map(|id| id.parse().unwrap()))
}

pub(super) async fn update_with(
    gog: &FakeGog,
    dir: &Path,
    in_place: bool,
    progress: Option<watch::Sender<DownloadProgress>>,
    cancel: impl Future<Output = ()>,
) -> Result<InstallSummary, NebulaError> {
    update_game(
        &config_with_game(dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        UpdateOptions {
            concurrency: ConcurrencyMode::Fixed(1),
            in_place,
            ..UpdateOptions::default()
        },
        progress,
        cancel,
    )
    .await
}

pub(super) async fn update(gog: &FakeGog, dir: &Path) -> Result<InstallSummary, NebulaError> {
    update_with(gog, dir, false, None, pending()).await
}

pub(super) async fn verify_until(
    gog: &FakeGog,
    dir: &Path,
    cancel: impl Future<Output = ()>,
) -> Result<InstallSummary, NebulaError> {
    verify_game(
        &config_with_game(dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(1),
        None,
        cancel,
    )
    .await
}

pub(super) async fn verify(gog: &FakeGog, dir: &Path) -> Result<InstallSummary, NebulaError> {
    verify_until(gog, dir, pending()).await
}

pub(super) async fn estimate_for(
    gog: &FakeGog,
    dir: &Path,
    owned: &HashSet<u64>,
) -> Result<Option<UpdateSize>, NebulaError> {
    let config = config_with_game(dir, GameOs::Windows);
    estimate_update_size(&config, SLUG, &gog.client(), owned, None, None).await
}

pub(super) async fn estimate(gog: &FakeGog, dir: &Path) -> Result<Option<UpdateSize>, NebulaError> {
    estimate_for(gog, dir, &owned()).await
}
