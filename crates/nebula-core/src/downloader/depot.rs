//! What GOG's file lists and chunks contain.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};

use flate2::read::ZlibDecoder;

use crate::error::NebulaError;
use crate::manifest::{
    md5_hex, sanitize_depot_path, DepotChunk, DepotItem, DepotManifestEnvelope, SfcRef,
};

pub(super) struct FileSpec {
    pub(super) product_id: String,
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
    for (product_id, depot_env) in depots {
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
                    links.remove(&clean);
                    files.insert(
                        clean,
                        FileSpec {
                            product_id: product_id.clone(),
                            chunks: chunks.clone(),
                            flags: flags.clone(),
                            md5: md5.clone(),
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
