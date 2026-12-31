//! Finds, downloads and installs GE-Proton. umu can do it too, but only while a
//! game waits to start, and it does not say how much is done.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{File, TryLockError};
use std::future::Future;
use std::io::{Read, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_lc_rs::digest;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::watch;
use tracing::debug;

use crate::downloader::blocking::run_blocking_cancellable;
use crate::downloader::{check_available_space, until_cancelled};
use crate::error::NebulaError;

/// The folder for a Proton that is not complete yet, next to the installed ones.
const UNPACKING: &str = ".gog-nebula-unpacking";
const GITHUB_API: &str = "https://api.github.com";
const LATEST_RELEASE: &str = "/repos/GloriousEggroll/proton-ge-custom/releases/latest";
/// The value of PROTONPATH that means the newest GE-Proton.
const GE_PROTON: &str = "GE-Proton";

/// A GE-Proton that can be downloaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtonRelease {
    /// The folder in the archive, which it is installed as.
    folder: String,
    archive: String,
    url: String,
    sha256: String,
    pub size: u64,
}

impl ProtonRelease {
    pub fn name(&self) -> &str {
        proton_name(&self.folder)
    }
}

/// A newer GE-Proton than the ones on this computer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtonUpdate {
    pub release: ProtonRelease,
    /// umu's.
    data_dir: PathBuf,
}

impl ProtonUpdate {
    pub fn is_installed(&self) -> bool {
        is_complete(&compat_dir(&self.data_dir).join(&self.release.folder))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallProgress {
    /// So many bytes are here.
    Downloading(u64),
    Verifying,
    Unpacking,
}

#[derive(Debug, Clone)]
pub struct ProtonClient {
    api: reqwest::Client,
    api_url: String,
    download: reqwest::Client,
}

impl ProtonClient {
    pub fn new() -> Result<Self, NebulaError> {
        Self::with_api_url(GITHUB_API)
    }

    pub fn with_api_url(api_url: impl Into<String>) -> Result<Self, NebulaError> {
        let client = || crate::http::client_builder().connect_timeout(Duration::from_secs(10));
        Ok(Self {
            api: client().timeout(Duration::from_secs(30)).build()?,
            api_url: api_url.into(),
            download: client().read_timeout(Duration::from_secs(30)).build()?,
        })
    }

    /// The newest GE-Proton, if launches with the environment `env` would use it
    /// and it is not installed.
    pub async fn find_update(
        &self,
        env: &BTreeMap<String, String>,
    ) -> Result<Option<ProtonUpdate>, NebulaError> {
        let Some(data_dir) = data_dir_of(env) else {
            return Ok(None);
        };
        let Some(release) = self.latest().await? else {
            debug!("the newest GE-Proton release has nothing to download");
            return Ok(None);
        };
        let installed = newest_installed_in(&compat_dir(&data_dir)).await;
        debug!(?release, ?installed, "looked for a newer GE-Proton");
        let is_newer =
            installed.is_none_or(|(installed, _)| version(&release.folder) > Some(installed));
        Ok(is_newer.then_some(ProtonUpdate { release, data_dir }))
    }

    async fn latest(&self) -> Result<Option<ProtonRelease>, NebulaError> {
        #[derive(Deserialize)]
        struct Release {
            assets: Vec<Asset>,
        }
        #[derive(Deserialize)]
        struct Asset {
            name: String,
            size: u64,
            browser_download_url: String,
            digest: Option<String>,
        }

        let release: Release = self
            .api
            .get(format!("{}{LATEST_RELEASE}", self.api_url))
            .header("Accept", "application/vnd.github+json")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(release.assets.into_iter().find_map(|asset| {
            let folder = asset
                .name
                .strip_suffix(".tar.gz")
                .or_else(|| asset.name.strip_suffix(".tar.xz"))
                .filter(|folder| version(folder).is_some())?;
            Some(ProtonRelease {
                folder: folder.to_string(),
                sha256: asset.digest?.strip_prefix("sha256:")?.to_string(),
                url: asset.browser_download_url,
                size: asset.size,
                archive: asset.name,
            })
        }))
    }

    /// Downloads and installs `update`. What was downloaded stays in `cache_dir`
    /// if this is cancelled or fails, and the next call goes on from there.
    pub async fn install<F: Future<Output = ()> + Unpin>(
        &self,
        update: &ProtonUpdate,
        cache_dir: &Path,
        progress: &watch::Sender<InstallProgress>,
        mut cancel: F,
    ) -> Result<(), NebulaError> {
        let ProtonUpdate { release, data_dir } = update;
        let compat_dir = compat_dir(data_dir);
        let cache_dir = cache_dir.join("proton");
        let _lock = lock(data_dir)?;
        // Left by an installation that was killed. It would take up the space.
        let _ = tokio::fs::remove_dir_all(compat_dir.join(UNPACKING)).await;
        tokio::fs::create_dir_all(&cache_dir).await?;
        if update.is_installed() {
            return Ok(());
        }
        let part = cache_dir.join(format!("{}.part", release.archive));
        remove_other_downloads(&cache_dir, &part).await?;
        let done = tokio::fs::metadata(&part).await.map_or(0, |m| m.len());
        check_available_space(&compat_dir, space_needed(release.size, done))?;

        until_cancelled(&mut cancel, self.download(release, &part, progress)).await?;
        progress.send_replace(InstallProgress::Verifying);
        let archive = part.clone();
        let checksum = run_blocking_cancellable(&mut cancel, "checksum", move |cancelled| {
            sha256(&archive, cancelled)
        });
        if checksum.await? != release.sha256 {
            tokio::fs::remove_file(&part).await?;
            return Err(NebulaError::DamagedDownload);
        }
        progress.send_replace(InstallProgress::Unpacking);
        unpack(&part, &compat_dir, &release.folder, &mut cancel).await?;
        let _ = tokio::fs::remove_file(&part).await;
        Ok(())
    }

    /// Goes on after a broken connection, as long as each one brings something.
    async fn download(
        &self,
        release: &ProtonRelease,
        part: &Path,
        progress: &watch::Sender<InstallProgress>,
    ) -> Result<(), NebulaError> {
        let mut failures = 0;
        loop {
            let start = tokio::fs::metadata(part).await.map_or(0, |m| m.len());
            if start == release.size {
                return Ok(());
            }
            let result = self.download_from(start, release, part, progress).await;
            let len = tokio::fs::metadata(part).await.map_or(0, |m| m.len());
            let failure = match result {
                Ok(()) if len == release.size => return Ok(()),
                Ok(()) => NebulaError::DamagedDownload,
                Err(e @ NebulaError::Http(_)) => e,
                Err(e) => return Err(e),
            };
            if len > release.size {
                tokio::fs::remove_file(part).await?;
                return Err(NebulaError::DamagedDownload);
            }
            failures = if len > start { 0 } else { failures + 1 };
            if failures == MAX_FAILURES {
                return Err(failure);
            }
            debug!(len, "the Proton download broke off: {failure}");
            tokio::time::sleep(Duration::from_secs(failures)).await;
        }
    }

    /// One request, for everything after the first `start` bytes.
    async fn download_from(
        &self,
        start: u64,
        release: &ProtonRelease,
        part: &Path,
        progress: &watch::Sender<InstallProgress>,
    ) -> Result<(), NebulaError> {
        let mut request = self.download.get(&release.url);
        if start > 0 {
            request = request.header("Range", format!("bytes={start}-"));
        }
        let response = request.send().await.and_then(|r| r.error_for_status());
        let mut response = response.map_err(|e| NebulaError::Http(e.without_url()))?;
        let goes_on = response.status() == reqwest::StatusCode::PARTIAL_CONTENT;
        let mut len = if goes_on { start } else { 0 };
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(!goes_on)
            .open(part)
            .await?;
        file.seek(SeekFrom::Start(len)).await?;
        progress.send_replace(InstallProgress::Downloading(len));
        while let Some(chunk) = response.chunk().await? {
            file.write_all(&chunk).await?;
            // A cancelled download must not lose what was reported.
            file.flush().await?;
            len += chunk.len() as u64;
            progress.send_replace(InstallProgress::Downloading(len));
        }
        Ok(())
    }
}

/// How often in a row a connection may bring nothing.
const MAX_FAILURES: u64 = 4;
/// GE-Proton11-20 has 599 MB, and 1.6 GB when it is unpacked.
const UNPACKED_RATIO: u64 = 3;

/// How much space the installation takes, if `done` bytes of the archive are here.
fn space_needed(archive: u64, done: u64) -> u64 {
    let unpacked = archive.saturating_mul(UNPACKED_RATIO);
    unpacked.saturating_add(archive.saturating_sub(done))
}

struct UmuLock(File);

impl Drop for UmuLock {
    fn drop(&mut self) {
        // Closing the file is not enough: a process that is just being started
        // has a copy of it.
        let _ = self.0.unlock();
    }
}

/// umu's lock for the same folder. umu waits for it before it downloads Proton,
/// and then uses what it finds there. It must never be deleted.
fn lock(data_dir: &Path) -> Result<UmuLock, NebulaError> {
    std::fs::create_dir_all(data_dir.join("umu"))?;
    let lock = File::create(data_dir.join("umu/compatibilitytools.d.lock"))?;
    match lock.try_lock() {
        Ok(()) => Ok(UmuLock(lock)),
        Err(TryLockError::WouldBlock) => Err(NebulaError::ProtonLocked),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

/// Removes what is left of a download of an older release.
async fn remove_other_downloads(cache_dir: &Path, part: &Path) -> Result<(), NebulaError> {
    let mut entries = tokio::fs::read_dir(cache_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if path != part && path.extension().is_some_and(|ext| ext == "part") {
            tokio::fs::remove_file(path).await?;
        }
    }
    Ok(())
}

/// Blocks until the whole file is read or `cancelled` is set.
fn sha256(path: &Path, cancelled: &AtomicBool) -> Result<String, NebulaError> {
    let mut file = File::open(path)?;
    let mut context = digest::Context::new(&digest::SHA256);
    let mut buf = vec![0; 1 << 20];
    while !cancelled.load(Ordering::Relaxed) {
        let len = file.read(&mut buf)?;
        if len == 0 {
            break;
        }
        context.update(&buf[..len]);
    }
    let digest = context.finish();
    Ok(digest.as_ref().iter().map(|b| format!("{b:02x}")).collect())
}

/// Unpacks `folder` from `archive` into `compat_dir`. It appears there only when
/// it is complete, because umu takes any folder with the right name.
async fn unpack<F: Future<Output = ()> + Unpin>(
    archive: &Path,
    compat_dir: &Path,
    folder: &str,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    let target = compat_dir.join(folder);
    let unpacked = compat_dir.join(UNPACKING);
    tokio::fs::create_dir_all(&unpacked).await?;
    let mut tar = tokio::process::Command::new("tar")
        .arg("-xf")
        .arg(archive)
        .arg("-C")
        .arg(&unpacked)
        .arg("--no-same-owner")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut errors = String::new();
    let result = tokio::select! {
        _ = cancel => {
            tar.kill().await?;
            Err(NebulaError::Cancelled)
        }
        status = async {
            if let Some(stderr) = tar.stderr.as_mut() {
                let _ = stderr.read_to_string(&mut errors).await;
            }
            tar.wait().await
        } => match status {
            Ok(status) if status.success() => Ok(()),
            Ok(_) => Err(NebulaError::Download(format!(
                "the archive could not be unpacked: {}",
                errors.lines().next().unwrap_or("tar failed")
            ))),
            Err(e) => Err(e.into()),
        },
    };
    let result = match result {
        // Another program may have installed it in the meantime.
        Ok(()) if is_complete(&target) => Ok(()),
        Ok(()) => {
            // An incomplete one, which umu cannot start.
            let _ = tokio::fs::remove_dir_all(&target).await;
            tokio::fs::rename(unpacked.join(folder), &target)
                .await
                .map_err(NebulaError::Io)
        }
        Err(e) => Err(e),
    };
    let _ = tokio::fs::remove_dir_all(&unpacked).await;
    result
}

/// Whether a launch with the environment `env` asks for the newest GE-Proton
/// instead of a certain one.
pub fn wants_newest(env: &BTreeMap<String, String>) -> bool {
    env.get("PROTONPATH").map(String::as_str) == Some(GE_PROTON)
}

/// The newest GE-Proton on this computer, if a launch with the environment `env`
/// asks for that. umu would look for a newer one first, and download it.
pub async fn newest_installed(env: &BTreeMap<String, String>) -> Option<PathBuf> {
    let (_, path) = newest_installed_in(&compat_dir(&data_dir_of(env)?)).await?;
    Some(path)
}

/// "GE-Proton11-20-x86_64" is GE-Proton11-20 to the user.
pub(crate) fn proton_name(folder: &str) -> &str {
    folder
        .strip_suffix("-x86_64")
        .or_else(|| folder.strip_suffix("-aarch64"))
        .unwrap_or(folder)
}

/// (11, 20) for GE-Proton11-20. `None` for anything that is not a release for
/// this kind of computer, such as a copy that the user changed.
fn version(folder: &str) -> Option<(u32, u32)> {
    if folder.ends_with("-aarch64") && std::env::consts::ARCH != "aarch64" {
        return None;
    }
    let (major, minor) = proton_name(folder)
        .strip_prefix(GE_PROTON)?
        .split_once('-')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Where umu looks for GE-Proton.
fn compat_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("Steam/compatibilitytools.d")
}

/// umu's data folder, if `env` asks for the newest GE-Proton.
fn data_dir_of(env: &BTreeMap<String, String>) -> Option<PathBuf> {
    if !wants_newest(env) {
        return None;
    }
    data_dir(|key| {
        env.get(key)
            .map(OsString::from)
            .or_else(|| std::env::var_os(key))
    })
}

/// `var` reads an environment variable of umu.
fn data_dir(var: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let folder = |key| {
        var(key)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    };
    folder("UMU_FOLDERS_PATH")
        .or_else(|| folder("XDG_DATA_HOME"))
        .or_else(|| Some(folder("HOME")?.join(".local/share")))
}

/// umu cannot start a Proton without this file.
fn is_complete(proton: &Path) -> bool {
    proton.join("toolmanifest.vdf").is_file()
}

async fn newest_installed_in(compat_dir: &Path) -> Option<((u32, u32), PathBuf)> {
    let mut entries = tokio::fs::read_dir(compat_dir).await.ok()?;
    let mut newest = None;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        let found = entry.file_name().to_str().and_then(version);
        if let Some(found) = found.filter(|_| is_complete(&path)) {
            newest = newest.max(Some((found, path)));
        }
    }
    newest
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::test_support::{spawn_mock_token_server, unique_test_dir};

    /// GitHub's answer on 2026-12-31, shortened.
    const RELEASE_11_20: &str = r#"{
        "tag_name": "GE-Proton11-20",
        "assets": [
            {"name": "GE-Proton11-20-aarch64.sha512sum", "size": 160, "digest": "sha256:48", "browser_download_url": "https://a/1"},
            {"name": "GE-Proton11-20-aarch64.tar.gz", "size": 683076966, "digest": "sha256:bc", "browser_download_url": "https://a/2"},
            {"name": "GE-Proton11-20-x86_64.sha512sum", "size": 159, "digest": "sha256:f8", "browser_download_url": "https://a/3"},
            {"name": "GE-Proton11-20-x86_64.tar.gz", "size": 599302131, "digest": "sha256:7a", "browser_download_url": "https://a/4"}
        ]
    }"#;

    /// umu's data folder in a temporary one.
    struct Umu {
        dir: PathBuf,
        env: BTreeMap<String, String>,
    }

    impl Umu {
        fn new(name: &str, installed: &[&str]) -> Self {
            let dir = unique_test_dir(name);
            let env = [
                ("PROTONPATH".to_string(), "GE-Proton".to_string()),
                ("UMU_FOLDERS_PATH".to_string(), dir.display().to_string()),
            ];
            let umu = Self {
                dir,
                env: env.into(),
            };
            std::fs::create_dir_all(umu.compat_dir()).unwrap();
            for folder in installed {
                std::fs::create_dir(umu.folder(folder)).unwrap();
                std::fs::write(umu.folder(folder).join("toolmanifest.vdf"), "").unwrap();
            }
            umu
        }

        fn compat_dir(&self) -> PathBuf {
            compat_dir(&self.dir)
        }

        fn folder(&self, folder: &str) -> PathBuf {
            self.compat_dir().join(folder)
        }

        /// Everything in the folder of the Protons, hidden files too.
        fn installed(&self) -> Vec<String> {
            let mut names: Vec<_> = std::fs::read_dir(self.compat_dir())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }

        async fn find_update(
            &self,
            status: u16,
            answer: &str,
        ) -> Result<Option<ProtonUpdate>, NebulaError> {
            let github = spawn_mock_token_server(status, answer).await;
            let client = ProtonClient::with_api_url(&github.base_url).unwrap();
            client.find_update(&self.env).await
        }
    }

    impl Drop for Umu {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[tokio::test]
    async fn test_a_newer_release_is_found_with_its_size() {
        for installed in [&["GE-Proton11-19-x86_64", "GE-Proton9-27"][..], &[]] {
            let umu = Umu::new("proton_newer", installed);
            let update = umu.find_update(200, RELEASE_11_20).await.unwrap().unwrap();
            assert_eq!(update.release.name(), "GE-Proton11-20");
            assert_eq!(update.release.size, 599_302_131);
            assert_eq!(update.release.url, "https://a/4");
            assert_eq!(update.release.sha256, "7a");
        }
    }

    #[tokio::test]
    async fn test_there_is_no_update_if_the_release_or_a_newer_one_is_installed() {
        for installed in ["GE-Proton11-20-x86_64", "GE-Proton11-20", "GE-Proton12-1"] {
            let umu = Umu::new("proton_latest", &["GE-Proton11-9", installed]);
            let update = umu.find_update(200, RELEASE_11_20).await.unwrap();
            assert_eq!(update, None, "{installed}");
        }
    }

    #[tokio::test]
    async fn test_a_release_that_cannot_be_checked_is_not_offered() {
        let umu = Umu::new("proton_no_digest", &[]);
        for answer in [
            r#"{"assets": []}"#,
            r#"{"assets": [{"name": "GE-Proton11-20.tar.gz", "size": 1, "digest": null, "browser_download_url": "https://a/4"}]}"#,
            r#"{"assets": [{"name": "GE-Proton11-20/../../x-1.tar.gz", "size": 1, "digest": "sha256:7a", "browser_download_url": "https://a/4"}]}"#,
        ] {
            assert_eq!(umu.find_update(200, answer).await.unwrap(), None);
        }
        assert!(umu.find_update(403, "{}").await.is_err());
    }

    #[tokio::test]
    async fn test_the_newest_installed_proton_is_the_one_with_the_highest_version() {
        // By name alone, 11-9 would come last.
        let umu = Umu::new(
            "proton_newest",
            &[
                "GE-Proton9-27",
                "GE-Proton11-9",
                "GE-Proton11-19-x86_64",
                "GE-Proton11-19-x86_64.bak",
                "GE-Proton11-30-aarch64",
                "UMU-Proton-99.0-4e",
            ],
        );
        // It was not unpacked completely.
        std::fs::create_dir(umu.folder("GE-Proton11-21")).unwrap();
        let expected = umu.folder("GE-Proton11-19-x86_64");
        assert_eq!(newest_installed(&umu.env).await, Some(expected));
    }

    #[tokio::test]
    async fn test_a_fixed_proton_is_left_alone() {
        let mut umu = Umu::new("proton_fixed", &["GE-Proton11-19"]);
        for fixed in ["GE-Proton11-16", "/opt/proton", ""] {
            umu.env.insert("PROTONPATH".into(), fixed.into());
            assert_eq!(newest_installed(&umu.env).await, None);
            assert_eq!(umu.find_update(200, RELEASE_11_20).await.unwrap(), None);
        }
    }

    #[test]
    fn test_umus_data_folder_is_found_the_way_umu_does() {
        let folder = |vars: &[(&str, &str)]| {
            let vars = vars.to_vec();
            data_dir(|key| {
                let value = vars.iter().find(|(k, _)| *k == key)?.1;
                Some(value.into())
            })
        };
        let home = ("HOME", "/home/me");
        let xdg = ("XDG_DATA_HOME", "/data");
        for (vars, expected) in [
            (&[home][..], "/home/me/.local/share"),
            (&[home, ("XDG_DATA_HOME", "")], "/home/me/.local/share"),
            (&[home, xdg], "/data"),
            (&[home, xdg, ("UMU_FOLDERS_PATH", "/umu")], "/umu"),
        ] {
            assert_eq!(folder(vars), Some(expected.into()));
        }
        assert_eq!(folder(&[]), None);
    }

    const FOLDER: &str = "GE-Proton11-20-x86_64";

    /// Serves one file, and goes on in the middle of it if asked to.
    struct FileServer {
        url: String,
        /// The `Range` header of each request.
        ranges: Arc<Mutex<Vec<Option<String>>>>,
    }

    impl FileServer {
        /// The connection breaks after `cut` bytes of the first answer.
        async fn new(body: Vec<u8>, cut: Option<usize>) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/proton", listener.local_addr().unwrap());
            let ranges = Arc::new(Mutex::new(Vec::new()));
            let seen = ranges.clone();
            tokio::spawn(async move {
                let mut cut = cut;
                while let Ok((mut stream, _)) = listener.accept().await {
                    let mut request = vec![0; 4096];
                    let len = stream.read(&mut request).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&request[..len]).to_lowercase();
                    let range = request.lines().find_map(|l| l.strip_prefix("range: "));
                    seen.lock().unwrap().push(range.map(str::to_string));
                    let start = range
                        .and_then(|r| r.strip_prefix("bytes=")?.strip_suffix('-')?.parse().ok())
                        .unwrap_or(0);
                    let status = if range.is_some() {
                        "206 Partial Content"
                    } else {
                        "200 OK"
                    };
                    let rest = &body[start..];
                    let head = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        rest.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream
                        .write_all(&rest[..cut.take().unwrap_or(rest.len())])
                        .await;
                }
            });
            Self { url, ranges }
        }
    }

    /// An archive like the real ones, of some 200 kB.
    fn proton_archive(dir: &Path) -> Vec<u8> {
        use std::os::unix::fs::PermissionsExt;

        let source = dir.join("source").join(FOLDER);
        std::fs::create_dir_all(source.join("files")).unwrap();
        std::fs::write(source.join("toolmanifest.vdf"), "manifest").unwrap();
        let mut seed = 1u32;
        let noise: Vec<u8> = std::iter::repeat_with(|| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (seed >> 24) as u8
        })
        .take(200_000)
        .collect();
        std::fs::write(source.join("files/wine"), noise).unwrap();
        std::fs::write(source.join("proton"), "#!/bin/sh").unwrap();
        let executable = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(source.join("proton"), executable).unwrap();
        std::os::unix::fs::symlink("files/wine", source.join("link")).unwrap();
        let archive = dir.join("source.tar.gz");
        let made = std::process::Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(dir.join("source"))
            .arg(FOLDER)
            .status();
        assert!(made.unwrap().success());
        std::fs::read(archive).unwrap()
    }

    fn update_from(umu: &Umu, url: &str, archive: &[u8]) -> ProtonUpdate {
        let digest = digest::digest(&digest::SHA256, archive);
        ProtonUpdate {
            release: ProtonRelease {
                folder: FOLDER.into(),
                archive: format!("{FOLDER}.tar.gz"),
                url: url.into(),
                sha256: digest.as_ref().iter().map(|b| format!("{b:02x}")).collect(),
                size: archive.len() as u64,
            },
            data_dir: umu.dir.clone(),
        }
    }

    async fn install(umu: &Umu, update: &ProtonUpdate) -> Result<(), NebulaError> {
        let (progress, _) = watch::channel(InstallProgress::Downloading(0));
        let never = std::future::pending();
        ProtonClient::new()
            .unwrap()
            .install(update, &umu.dir.join("cache"), &progress, never)
            .await
    }

    fn leftovers(umu: &Umu) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(umu.dir.join("cache/proton")) else {
            return Vec::new();
        };
        entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn test_install_downloads_and_unpacks_a_release() {
        use std::os::unix::fs::PermissionsExt;

        let umu = Umu::new("proton_install", &["GE-Proton11-19"]);
        let archive = proton_archive(&umu.dir);
        let server = FileServer::new(archive.clone(), None).await;
        install(&umu, &update_from(&umu, &server.url, &archive))
            .await
            .unwrap();
        assert_eq!(newest_installed(&umu.env).await, Some(umu.folder(FOLDER)));
        let proton = std::fs::metadata(umu.folder(FOLDER).join("proton")).unwrap();
        assert_eq!(proton.permissions().mode() & 0o777, 0o755);
        assert!(umu.folder(FOLDER).join("link").is_symlink());
        assert_eq!(umu.installed(), ["GE-Proton11-19", FOLDER]);
        assert!(leftovers(&umu).is_empty());
    }

    #[tokio::test]
    async fn test_a_release_that_umu_installed_is_not_downloaded_again() {
        let umu = Umu::new("proton_installed", &[]);
        let archive = proton_archive(&umu.dir);
        let server = FileServer::new(archive.clone(), None).await;
        let update = update_from(&umu, &server.url, &archive);
        assert!(!update.is_installed());
        install(&umu, &update).await.unwrap();
        assert!(update.is_installed());
        install(&umu, &update).await.unwrap();
        assert_eq!(server.ranges.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_install_goes_on_after_a_broken_connection() {
        let umu = Umu::new("proton_resume", &[]);
        let archive = proton_archive(&umu.dir);
        let server = FileServer::new(archive.clone(), Some(50_000)).await;
        install(&umu, &update_from(&umu, &server.url, &archive))
            .await
            .unwrap();
        assert_eq!(umu.installed(), [FOLDER]);
        let ranges = server.ranges.lock().unwrap().clone();
        assert_eq!(ranges, [None, Some("bytes=50000-".into())]);
    }

    #[tokio::test]
    async fn test_a_cancelled_install_keeps_what_was_downloaded() {
        let umu = Umu::new("proton_cancel", &[]);
        let archive = proton_archive(&umu.dir);
        let update = |server: &FileServer| update_from(&umu, &server.url, &archive);
        // Older downloads would stay forever.
        std::fs::create_dir_all(umu.dir.join("cache/proton")).unwrap();
        std::fs::write(umu.dir.join("cache/proton/GE-Proton11-18.tar.gz.part"), "x").unwrap();

        let server = FileServer::new(archive.clone(), Some(50_000)).await;
        let (progress, mut seen) = watch::channel(InstallProgress::Downloading(0));
        let cancel = Box::pin(async move {
            let _ = seen
                .wait_for(|p| *p == InstallProgress::Downloading(50_000))
                .await;
        });
        let result = ProtonClient::new()
            .unwrap()
            .install(&update(&server), &umu.dir.join("cache"), &progress, cancel)
            .await;
        assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
        assert!(umu.installed().is_empty());
        assert_eq!(leftovers(&umu), [format!("{FOLDER}.tar.gz.part")]);

        let server = FileServer::new(archive.clone(), None).await;
        install(&umu, &update(&server)).await.unwrap();
        assert_eq!(umu.installed(), [FOLDER]);
        let ranges = server.ranges.lock().unwrap().clone();
        assert_eq!(ranges, [Some("bytes=50000-".into())]);
    }

    /// The archive is complete then, and only has to be unpacked again.
    #[tokio::test]
    async fn test_an_install_that_is_cancelled_while_unpacking_leaves_only_the_archive() {
        let umu = Umu::new("proton_cancel_unpacking", &[]);
        let archive = proton_archive(&umu.dir);
        let server = FileServer::new(archive.clone(), None).await;
        let update = update_from(&umu, &server.url, &archive);
        let (progress, mut seen) = watch::channel(InstallProgress::Downloading(0));
        let cancel = Box::pin(async move {
            let _ = seen.wait_for(|p| *p == InstallProgress::Unpacking).await;
        });
        let result = ProtonClient::new()
            .unwrap()
            .install(&update, &umu.dir.join("cache"), &progress, cancel)
            .await;
        assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
        assert!(umu.installed().is_empty());
        assert_eq!(leftovers(&umu), [format!("{FOLDER}.tar.gz.part")]);
    }

    /// The computer may have lost power while Nebula was unpacking.
    #[tokio::test]
    async fn test_what_an_interrupted_install_left_does_not_take_the_space_of_the_next() {
        let umu = Umu::new("proton_interrupted", &[]);
        std::fs::create_dir(umu.folder(".gog-nebula-unpacking")).unwrap();
        std::fs::write(umu.folder(".gog-nebula-unpacking/half"), "").unwrap();
        let mut update = update_from(&umu, "http://127.0.0.1:1", b"");
        update.release.size = u64::MAX;
        let result = install(&umu, &update).await;
        assert!(
            matches!(result, Err(NebulaError::InsufficientSpace { .. })),
            "{result:?}"
        );
        assert!(umu.installed().is_empty());
    }

    /// GitHub's address for the file is some hundred characters long.
    #[tokio::test]
    async fn test_a_failed_download_does_not_show_the_address() {
        let umu = Umu::new("proton_address", &[]);
        let github = spawn_mock_token_server(404, "").await;
        let update = update_from(&umu, &github.base_url, b"file");
        let (progress, _) = watch::channel(InstallProgress::Downloading(0));
        let result = ProtonClient::new()
            .unwrap()
            .download_from(0, &update.release, &umu.dir.join("part"), &progress)
            .await;
        let message = result.unwrap_err().to_string();
        assert!(message.contains("404"), "{message}");
        assert!(!message.contains("http://"), "{message}");
    }

    /// umu would download it too, and then fail because the folder is there.
    #[tokio::test]
    async fn test_umu_and_nebula_do_not_install_at_the_same_time() {
        let umu = Umu::new("proton_umu_lock", &[]);
        let archive = proton_archive(&umu.dir);
        let server = FileServer::new(archive.clone(), Some(50_000)).await;
        let update = update_from(&umu, &server.url, &archive);
        std::fs::create_dir_all(umu.dir.join("umu")).unwrap();
        let lock = umu.dir.join("umu/compatibilitytools.d.lock");
        let of_umu = std::fs::File::create(&lock).unwrap();

        of_umu.lock().unwrap();
        let message = install(&umu, &update).await.unwrap_err().to_string();
        assert_eq!(message, "Proton is already being installed");
        assert!(server.ranges.lock().unwrap().is_empty());
        of_umu.unlock().unwrap();

        let (progress, mut seen) = watch::channel(InstallProgress::Downloading(0));
        let cancel = Box::pin(async {
            let _ = seen
                .wait_for(|p| *p == InstallProgress::Downloading(50_000))
                .await;
            assert!(of_umu.try_lock().is_err(), "umu would not wait");
        });
        let result = ProtonClient::new()
            .unwrap()
            .install(&update, &umu.dir.join("cache"), &progress, cancel)
            .await;
        assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
        of_umu.try_lock().unwrap();
    }

    /// A process that is being started has a copy of every open file for a moment.
    #[test]
    fn test_the_lock_is_free_as_soon_as_the_installation_ends() {
        let umu = Umu::new("proton_unlock", &[]);
        let held = lock(&umu.dir).unwrap();
        let _copy = held.0.try_clone().unwrap();
        assert!(lock(&umu.dir).is_err());
        drop(held);
        assert!(lock(&umu.dir).is_ok());
    }

    /// umu leaves such a folder when it is stopped while it copies.
    #[tokio::test]
    async fn test_install_replaces_an_incomplete_folder() {
        let umu = Umu::new("proton_incomplete", &[]);
        std::fs::create_dir(umu.folder(FOLDER)).unwrap();
        std::fs::write(umu.folder(FOLDER).join("half"), "").unwrap();
        let archive = proton_archive(&umu.dir);
        let server = FileServer::new(archive.clone(), None).await;
        let update = update_from(&umu, &server.url, &archive);
        install(&umu, &update).await.unwrap();
        assert!(update.is_installed());
        assert!(!umu.folder(FOLDER).join("half").exists());
    }

    #[tokio::test]
    async fn test_a_file_that_is_too_large_is_downloaded_only_once() {
        let umu = Umu::new("proton_too_large", &[]);
        let archive = proton_archive(&umu.dir);
        let larger = [&archive[..], b"more"].concat();
        let server = FileServer::new(larger, None).await;
        let update = update_from(&umu, &server.url, &archive);
        let result = tokio::time::timeout(Duration::from_secs(2), install(&umu, &update)).await;
        let result = result.expect("it is downloaded again and again");
        assert!(matches!(result, Err(NebulaError::DamagedDownload)));
        assert_eq!(server.ranges.lock().unwrap().len(), 1);
        assert!(leftovers(&umu).is_empty());
    }

    #[test]
    fn test_the_archive_and_the_unpacked_proton_have_to_fit() {
        // GE-Proton11-20.
        let (archive, unpacked) = (599_302_131, 1_665_241_088);
        assert!(space_needed(archive, 0) >= archive + unpacked);
        assert!(space_needed(archive, archive) >= unpacked);
        assert!(space_needed(archive, archive) < archive + unpacked);
    }

    #[tokio::test]
    async fn test_a_damaged_download_is_not_installed() {
        let umu = Umu::new("proton_damaged", &[]);
        let archive = proton_archive(&umu.dir);
        let mut damaged = archive.clone();
        damaged[1000] ^= 1;
        let server = FileServer::new(damaged, None).await;
        let result = install(&umu, &update_from(&umu, &server.url, &archive)).await;
        let message = result.unwrap_err().to_string();
        assert_eq!(message, "The download is damaged. Try again");
        assert!(umu.installed().is_empty());
        // Going on with it would fail again.
        assert!(leftovers(&umu).is_empty());
    }

    #[tokio::test]
    async fn test_an_archive_that_cannot_be_unpacked_is_kept() {
        let umu = Umu::new("proton_not_an_archive", &[]);
        let not_an_archive = b"<html>".repeat(100);
        let server = FileServer::new(not_an_archive.clone(), None).await;
        let update = update_from(&umu, &server.url, &not_an_archive);
        let message = install(&umu, &update).await.unwrap_err().to_string();
        assert!(message.contains("could not be unpacked: "), "{message}");
        assert!(umu.installed().is_empty());
        // The disk may be full. It need not be downloaded again.
        assert_eq!(leftovers(&umu), [format!("{FOLDER}.tar.gz.part")]);
    }
}
