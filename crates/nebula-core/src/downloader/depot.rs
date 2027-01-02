//! What GOG's file lists and chunks contain.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};

use flate2::read::ZlibDecoder;

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::manifest::{
    md5_hex, sanitize_depot_path, DepotChunk, DepotItem, DepotManifestEnvelope, SfcRef,
};
use crate::path_case::PathSpelling;

pub(super) struct FileSpec {
    /// Its place in the list of depots.
    pub(super) depot: usize,
    pub(super) chunks: Vec<DepotChunk>,
    pub(super) flags: Vec<String>,
    pub(super) md5: Option<String>,
    pub(super) sfc_ref: Option<SfcRef>,
}

impl FileSpec {
    pub(super) fn size(&self) -> u64 {
        match &self.sfc_ref {
            Some(small) => small.size,
            None => self.chunks.iter().map(|chunk| chunk.size).sum(),
        }
    }
}

/// Gives paths of a Windows game that differ only in case the same spelling, the
/// installed one if any.
pub(super) fn unify_path_case(
    install_dir: &Path,
    os: GameOs,
    depots: &mut [(String, DepotManifestEnvelope)],
) -> Result<(), NebulaError> {
    if os != GameOs::Windows {
        return Ok(());
    }
    let mut spelling = PathSpelling::new(install_dir);
    for item in depots.iter_mut().flat_map(|(_, env)| &mut env.depot.items) {
        if let DepotItem::DepotFile { path, .. }
        | DepotItem::DepotDirectory { path }
        | DepotItem::DepotLink { path, .. } = item
        {
            let unified = spelling.resolve(&sanitize_depot_path(path)?);
            *path = unified.to_string_lossy().into_owned();
        }
    }
    Ok(())
}

/// What a build consists of.
pub(super) struct MergedDepots {
    pub(super) directories: BTreeSet<PathBuf>,
    pub(super) files: BTreeMap<PathBuf, FileSpec>,
    pub(super) links: BTreeMap<PathBuf, String>,
}

/// A later depot's entry for the same path wins, whatever its type.
pub(super) fn merge_depots(
    depots: &[(String, DepotManifestEnvelope)],
) -> Result<MergedDepots, NebulaError> {
    let mut directories = BTreeSet::new();
    let mut files = BTreeMap::new();
    let mut links = BTreeMap::new();
    for (depot, (_, depot_env)) in depots.iter().enumerate() {
        for item in &depot_env.depot.items {
            match item {
                DepotItem::DepotDirectory { path } => {
                    directories.insert(sanitize_depot_path(path)?);
                }
                DepotItem::DepotFile {
                    path,
                    chunks,
                    flags,
                    md5,
                    sfc_ref,
                    ..
                } => {
                    let clean = sanitize_depot_path(path)?;
                    // GOG gives a file of one chunk no checksum of its own. It lists the
                    // whole content of a small file as one chunk, too.
                    let whole = match &chunks[..] {
                        [whole] => Some(&whole.md5),
                        _ => None,
                    };
                    links.remove(&clean);
                    files.insert(
                        clean,
                        FileSpec {
                            depot,
                            chunks: chunks.clone(),
                            flags: flags.clone(),
                            md5: md5.as_ref().or(whole).cloned(),
                            sfc_ref: sfc_ref.clone(),
                        },
                    );
                }
                DepotItem::DepotLink { path, target } => {
                    let clean = sanitize_depot_path(path)?;
                    files.remove(&clean);
                    links.insert(clean, target.clone());
                }
                DepotItem::Other => {}
            }
        }
    }
    Ok(MergedDepots {
        directories,
        files,
        links,
    })
}

/// The chunks that hold a depot's small files.
pub(super) fn small_files_container(
    depot: &DepotManifestEnvelope,
) -> Result<&[DepotChunk], NebulaError> {
    let container = depot.depot.small_files_container.as_ref();
    container.map(|c| &c.chunks[..]).ok_or_else(|| {
        NebulaError::Download("a depot has small files, but no smallFilesContainer".into())
    })
}

/// Unpacks a chunk and checks the result. `path` is named if it is wrong.
pub(super) fn unpack_chunk(
    packed: &[u8],
    chunk: &DepotChunk,
    path: &Path,
) -> Result<Vec<u8>, NebulaError> {
    let raw = decompress_chunk_bytes(packed, chunk)?;
    let actual = md5_hex(&raw);
    if !actual.eq_ignore_ascii_case(&chunk.md5) {
        return Err(NebulaError::ChecksumMismatch {
            path: path.to_path_buf(),
            expected: chunk.md5.clone(),
            actual,
        });
    }
    Ok(raw)
}

fn decompress_chunk_bytes(comp_bytes: &[u8], chunk: &DepotChunk) -> Result<Vec<u8>, NebulaError> {
    let mut decoder = ZlibDecoder::new(comp_bytes);
    let mut out = Vec::with_capacity(chunk.size as usize);
    match decoder.read_to_end(&mut out) {
        Ok(_) => Ok(out),
        Err(e) => {
            // Some GOG chunks are stored uncompressed when compressed_md5 == md5
            if chunk.compressed_md5.eq_ignore_ascii_case(&chunk.md5)
                && comp_bytes.len() as u64 == chunk.size
            {
                Ok(comp_bytes.to_vec())
            } else {
                Err(NebulaError::Download(format!(
                    "failed to decompress chunk {}: {e}",
                    chunk.compressed_md5
                )))
            }
        }
    }
}
