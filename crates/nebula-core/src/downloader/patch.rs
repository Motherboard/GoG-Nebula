//! GOG's patches, which turn a file of one build into the one of the next build.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Cursor, Read, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::Path;
use std::time::Duration;

use futures_util::future::try_join_all;
use md5::{Digest, Md5};
use oxidelta::compress::decoder::DeltaDecoder;
use oxidelta::vcdiff::decoder::{DecodeError, SourceProvider};
use tracing::{debug, warn};

use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{hex_encode, select_depots, DepotChunk, PatchItem};

use super::delta::PlannedPatch;
use super::game_files::FileChange;
use super::staging::Staging;

/// The only kind of patch GOG had in the games we looked at.
const ALGORITHM: &str = "xdelta3";
const LOOKUP_ATTEMPTS: u32 = 3;

/// Turns content with one checksum into content with another.
#[derive(Debug, Clone)]
pub(super) struct FilePatch {
    pub(super) product_id: String,
    source_md5: String,
    pub(super) chunks: Vec<DepotChunk>,
}

/// GOG's patches from one build to another, by the checksum of the file they make.
#[derive(Debug, Clone, Default)]
pub(super) struct Patches(HashMap<String, Vec<FilePatch>>);

impl Patches {
    /// Whether any patch makes this content.
    pub(super) fn make(&self, target_md5: &str) -> bool {
        self.0.contains_key(&target_md5.to_ascii_lowercase())
    }

    pub(super) fn find(&self, source_md5: &str, target_md5: &str) -> Option<&FilePatch> {
        let patches = self.0.get(&target_md5.to_ascii_lowercase())?;
        let source = |patch: &&FilePatch| patch.source_md5.eq_ignore_ascii_case(source_md5);
        patches.iter().find(source)
    }

    /// The patch to use for the file at `path`, if it is better than the chunks that
    /// are downloaded without it.
    pub(super) fn choose<'a>(
        &self,
        source_md5: &str,
        target_md5: &str,
        instead_of: impl Iterator<Item = &'a DepotChunk>,
        install_dir: &Path,
        path: &Path,
    ) -> Option<&FilePatch> {
        self.find(source_md5, target_md5)
            .filter(|patch| is_smaller(&patch.chunks, instead_of))
            .filter(|_| can_swap_files(install_dir, path))
    }
}

/// Empty if GOG has no patches or does not answer: an update works without them.
pub(super) async fn fetch_patches(
    library_client: &LibraryClient,
    gog_id: &str,
    from_build: &str,
    to_build: &str,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Patches {
    if from_build == to_build {
        return Patches::default();
    }
    let mut attempt = 1;
    loop {
        let lookup = look_up(
            library_client,
            gog_id,
            from_build,
            to_build,
            owned_ids,
            language,
            include_dlcs,
        );
        match lookup.await {
            Ok(patches) => return patches,
            // Without the patches the download can be many times as large.
            Err(error) if attempt < LOOKUP_ATTEMPTS => {
                debug!(attempt, %error, "looking up patches failed; retrying");
                tokio::time::sleep(Duration::from_millis(200) * attempt).await;
                attempt += 1;
            }
            Err(error) => {
                warn!(%error, "updating without patches");
                return Patches::default();
            }
        }
    }
}

async fn look_up(
    library_client: &LibraryClient,
    gog_id: &str,
    from_build: &str,
    to_build: &str,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Result<Patches, NebulaError> {
    let manifest = library_client.fetch_patch_manifest(gog_id, from_build, to_build);
    let Some(manifest) = manifest.await? else {
        return Ok(Patches::default());
    };
    if manifest.algorithm != ALGORITHM {
        debug!(algorithm = manifest.algorithm, "unknown kind of patch");
        return Ok(Patches::default());
    }
    let depots = select_depots(
        &manifest.depots,
        &manifest.base_product_id,
        owned_ids,
        language,
        include_dlcs,
    );
    let lists = depots
        .iter()
        .map(|depot| library_client.fetch_patch_list(&depot.manifest));
    let mut patches = HashMap::<_, Vec<_>>::new();
    for (depot, list) in depots.iter().zip(try_join_all(lists).await?) {
        for item in list.items {
            if let PatchItem::DepotDiff {
                md5_source,
                md5_target,
                chunks,
            } = item
            {
                let patch = FilePatch {
                    product_id: depot.product_id.clone(),
                    source_md5: md5_source,
                    chunks,
                };
                let target = md5_target.to_ascii_lowercase();
                patches.entry(target).or_default().push(patch);
            }
        }
    }
    Ok(Patches(patches))
}

/// Whether a patch is a smaller download than the chunks it replaces.
fn is_smaller<'a>(patch: &[DepotChunk], instead_of: impl Iterator<Item = &'a DepotChunk>) -> bool {
    let size = |chunk: &DepotChunk| chunk.compressed_size;
    patch.iter().map(size).sum::<u64>() < instead_of.map(size).sum()
}

/// Whether a file that was built in the game's folder can be moved to `path`. A player
/// can keep a part of the game on another disk.
fn can_swap_files(install_dir: &Path, path: &Path) -> bool {
    let disk = |path| fs::metadata(path).map(|meta| meta.dev()).ok();
    disk(path).is_some_and(|dev| disk(install_dir) == Some(dev))
}

/// Builds the new file beside the old one, and replaces that only if the new one is
/// right. `report` gets the bytes written so far.
pub(super) fn apply_patch(
    change: &FileChange,
    patch: &PlannedPatch,
    staging: &Staging,
    report: &mut dyn FnMut(u64),
) -> Result<(), NebulaError> {
    let (old, new) = (change.dir().join(&patch.rel_path), staging.patched_file());
    let built = build_file(&old, &new, patch, staging, report);
    let replaced = built.and_then(|()| Ok(fs::rename(&new, &old)?));
    if replaced.is_err() {
        // The chunks that are downloaded instead need the room.
        let _ = fs::remove_file(&new);
    }
    replaced
}

fn build_file(
    old: &Path,
    new: &Path,
    patch: &PlannedPatch,
    staging: &Staging,
    report: &mut dyn FnMut(u64),
) -> Result<(), NebulaError> {
    let old = File::open(old)?;
    let mut output = NewFile {
        file: File::create(new)?,
        md5: Md5::new(),
        written: 0,
        size: patch.target_size,
        report,
    };
    let delta = StagedChunks {
        staging,
        chunks: patch.chunks.iter(),
        current: Cursor::default(),
    };
    DeltaDecoder::new(delta)
        .decode_to(&mut OldFile(&old), &mut output)
        .map_err(|e| NebulaError::Download(format!("cannot apply patch: {e}")))?;

    let actual = hex_encode(&output.md5.finalize());
    if !actual.eq_ignore_ascii_case(&patch.target_md5) {
        return Err(NebulaError::ChecksumMismatch {
            path: patch.rel_path.clone(),
            expected: patch.target_md5.clone(),
            actual,
        });
    }
    output.file.set_permissions(old.metadata()?.permissions())?;
    // A power cut must not take both files: the patch can't be applied again without
    // the old one.
    output.file.sync_all()?;
    Ok(())
}

/// Reads downloaded chunks as one file, with one of them in memory at a time.
struct StagedChunks<'a> {
    staging: &'a Staging,
    chunks: std::slice::Iter<'a, DepotChunk>,
    current: Cursor<Vec<u8>>,
}

impl Read for StagedChunks<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            let count = self.current.read(buf)?;
            if count > 0 || buf.is_empty() {
                return Ok(count);
            }
            let Some(chunk) = self.chunks.next() else {
                return Ok(0);
            };
            let raw = self.staging.load(chunk).map_err(io::Error::other)?;
            self.current = Cursor::new(raw);
        }
    }
}

struct OldFile<'a>(&'a File);

impl SourceProvider for OldFile<'_> {
    fn read_source(&mut self, offset: u64, buf: &mut [u8]) -> Result<usize, DecodeError> {
        self.0.read_exact_at(buf, offset)?;
        Ok(buf.len())
    }

    fn source_len(&self) -> Option<u64> {
        self.0.metadata().ok().map(|meta| meta.len())
    }
}

struct NewFile<'a> {
    file: File,
    md5: Md5,
    written: u64,
    size: u64,
    report: &'a mut dyn FnMut(u64),
}

impl Write for NewFile<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // There is room only for a file of the expected size.
        if self.written + buf.len() as u64 > self.size {
            return Err(io::Error::other("the patched file is too large"));
        }
        let count = self.file.write(buf)?;
        self.md5.update(&buf[..count]);
        self.written += count as u64;
        (self.report)(self.written);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
