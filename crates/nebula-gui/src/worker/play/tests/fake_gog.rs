//! A GOG with builds of one Linux game. Tests choose how it answers.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use nebula_core::auth::AuthClient;
use nebula_core::library::LibraryClient;
use nebula_core::manifest::md5_hex;

use crate::worker::tests::{services_nowhere, write_http};
use crate::worker::WorkerServices;

pub(super) const GAME: &str = "7788";

/// Kinds of requests, as they appear in the path.
pub(super) const BUILDS: &str = "/builds";
pub(super) const LISTS: &str = "/content-system/v2/meta/";
pub(super) const CHUNKS: &str = "/cdn/chunks/";
pub(super) const LIBRARY: &str = "/user/data/games";
pub(super) const SIGN_IN: &str = "/token";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    Serve,
    /// Like a server that does not have it.
    Fail,
    /// Keeps the request waiting until the test chooses another answer.
    Hold,
}

/// A file made of one piece. What the lists say about its size may be untrue, to
/// need more room than any disk has.
#[derive(Clone)]
pub(super) struct File {
    pub(super) path: &'static str,
    pub(super) text: &'static str,
    pub(super) download: u64,
    pub(super) size: u64,
}

pub(super) fn file(path: &'static str, text: &'static str) -> File {
    let size = text.len() as u64;
    File {
        path,
        text,
        download: size,
        size,
    }
}

#[derive(Clone)]
pub(super) struct Build {
    pub(super) id: &'static str,
    pub(super) files: Vec<File>,
}

impl Build {
    fn list(&self) -> String {
        let files = self.files.iter().map(|file| {
            let (md5, size, download) = (md5_hex(file.text.as_bytes()), file.size, file.download);
            let path = file.path;
            // Equal checksums mean that it is not compressed.
            format!(
                r#"{{"type":"DepotFile","path":"{path}","md5":"{md5}","chunks":[{{"md5":"{md5}","size":{size},"compressedMd5":"{md5}","compressedSize":{download}}}]}}"#
            )
        });
        let files: Vec<_> = files.collect();
        format!(r#"{{"depot":{{"items":[{}]}}}}"#, files.join(","))
    }

    fn list_id(&self) -> String {
        md5_hex(format!("{}{}", self.id, self.list()).as_bytes())
    }
}

#[derive(Clone)]
pub(super) struct FakeGog {
    pub(super) base: String,
    /// The last one is the newest.
    builds: Arc<Mutex<Vec<Build>>>,
    answers: Arc<Mutex<Vec<(String, Answer)>>>,
    requests: Arc<Mutex<Vec<String>>>,
}

impl FakeGog {
    pub(super) async fn start(builds: Vec<Build>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gog = Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            builds: Arc::new(Mutex::new(builds)),
            answers: Arc::default(),
            requests: Arc::default(),
        };
        let server = gog.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let read = tokio::io::AsyncReadExt::read(&mut stream, &mut buf);
                let n = tokio::time::timeout(Duration::from_secs(5), read).await;
                let request = String::from_utf8_lossy(&buf[..n.unwrap().unwrap_or(0)]).into_owned();
                let target = request.split_whitespace().nth(1).unwrap_or_default();
                let path = target.split('?').next().unwrap_or_default().to_string();
                server.requests.lock().unwrap().push(path.clone());
                let server = server.clone();
                tokio::spawn(async move {
                    while server.answer_to(&path) == Answer::Hold {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    let body = body(&server.base, &server.builds.lock().unwrap(), &path);
                    match body.filter(|_| server.answer_to(&path) == Answer::Serve) {
                        Some(body) => write_http(&mut stream, "200 OK", &body).await,
                        None => write_http(&mut stream, "404 Not Found", "").await,
                    }
                });
            }
        });
        gog
    }

    /// For all requests with `part` in their path, from now on.
    pub(super) fn answer(&self, part: &str, answer: Answer) {
        self.answers.lock().unwrap().push((part.into(), answer));
    }

    fn answer_to(&self, path: &str) -> Answer {
        let answers = self.answers.lock().unwrap();
        let chosen = answers.iter().rev().find(|(part, _)| path.contains(part));
        chosen.map_or(Answer::Serve, |(_, answer)| *answer)
    }

    pub(super) fn set_builds(&self, builds: Vec<Build>) {
        *self.builds.lock().unwrap() = builds;
    }

    pub(super) fn requests(&self, part: &str) -> usize {
        let requests = self.requests.lock().unwrap();
        requests.iter().filter(|path| path.contains(part)).count()
    }

    pub(super) fn all_requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    pub(super) fn services(&self) -> WorkerServices {
        let url = || self.base.clone();
        WorkerServices {
            auth_client: AuthClient::with_base_urls(url(), url()).unwrap(),
            library_client: LibraryClient::with_base_urls(url(), url(), url())
                .unwrap()
                .with_api_base_url(url()),
            ..services_nowhere()
        }
    }
}

fn body(base: &str, builds: &[Build], path: &str) -> Option<String> {
    if path == format!("/products/{GAME}/os/linux/builds") {
        let items = builds.iter().rev().map(|build| {
            let id = build.id;
            format!(
                r#"{{"build_id":"{id}","product_id":"{GAME}","version_name":"v{id}","os":"linux","public":true,"generation":2,"date_published":"2026-01-01T00:00:00+0000","link":"{base}/build/{id}"}}"#
            )
        });
        let items: Vec<_> = items.collect();
        return Some(format!(r#"{{"items":[{}]}}"#, items.join(",")));
    }
    if let Some(id) = path.strip_prefix("/build/") {
        let list = builds.iter().find(|b| b.id == id)?.list_id();
        return Some(format!(
            r#"{{"version":2,"baseProductId":"{GAME}","installDirectory":"Stub","depots":[{{"productId":"{GAME}","languages":["*"],"manifest":"{list}"}}]}}"#
        ));
    }
    if path.starts_with(LISTS) {
        let build = builds.iter().find(|b| path.ends_with(&b.list_id()))?;
        return Some(build.list());
    }
    if path.ends_with("/secure_link") {
        return Some(format!(
            r#"{{"urls":[{{"url_format":"{base}/cdn/{{path}}","parameters":{{"path":"chunks"}}}}]}}"#
        ));
    }
    if path.starts_with(CHUNKS) {
        let mut files = builds.iter().flat_map(|b| &b.files);
        let wanted = files.find(|f| path.ends_with(&md5_hex(f.text.as_bytes())))?;
        return Some(wanted.text.into());
    }
    match path {
        "/account/getFilteredProducts" => Some(format!(
            r#"{{"totalPages":1,"products":[{{"id":{GAME},"title":"Stub Game","slug":"stub_game"}}]}}"#
        )),
        LIBRARY => Some(format!(r#"{{"owned":[{GAME}]}}"#)),
        _ => None,
    }
}
