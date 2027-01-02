//! Holds the pieces of an update until all of them are there, so that the game can
//! be played as before until then.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::error::NebulaError;
use crate::manifest::{md5_hex, DepotChunk};

use super::depot::unpack_chunk;

const STAGING_DIR: &str = ".nebula-update";

/// Compressed chunks in the game's folder, each named after its MD5.
#[derive(Debug, Clone)]
pub(super) struct Staging {
    dir: PathBuf,
}

impl Staging {
    pub(super) fn new(install_dir: &Path) -> Self {
        Self {
            dir: install_dir.join(STAGING_DIR),
        }
    }

    /// GOG's manifests name the chunks, so a name could lead out of the folder.
    fn path(&self, chunk: &DepotChunk) -> Result<PathBuf, NebulaError> {
        let name = chunk_name(chunk);
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(NebulaError::Protocol(format!("invalid chunk name: {name}")));
        }
        Ok(self.dir.join(name))
    }

    /// Whether the chunk is there and undamaged. Reads all of it.
    pub(super) fn has(&self, chunk: &DepotChunk) -> bool {
        let packed = self.path(chunk).ok().and_then(|path| fs::read(path).ok());
        packed.is_some_and(|packed| md5_hex(&packed) == chunk_name(chunk))
    }

    /// The same without reading it: damage can go unnoticed.
    pub(super) fn seems_to_have(&self, chunk: &DepotChunk) -> bool {
        let meta = self.path(chunk).ok().and_then(|path| path.metadata().ok());
        meta.is_some_and(|meta| meta.len() == chunk.compressed_size)
    }

    pub(super) fn store(&self, chunk: &DepotChunk, packed: &[u8]) -> Result<(), NebulaError> {
        let path = self.path(chunk)?;
        fs::create_dir_all(&self.dir)?;
        let unfinished = path.with_extension("part");
        fs::write(&unfinished, packed)?;
        fs::rename(&unfinished, &path)?;
        Ok(())
    }

    /// The unpacked and checked content.
    pub(super) fn load(&self, chunk: &DepotChunk) -> Result<Vec<u8>, NebulaError> {
        let path = self.path(chunk)?;
        unpack_chunk(&fs::read(&path)?, chunk, &path)
    }

    /// Where a patched file is built. What an interrupted update left there is deleted
    /// by [`Self::keep_only`].
    pub(super) fn patched_file(&self) -> PathBuf {
        self.dir.join("patched")
    }

    /// Deletes everything but the chunks with these names.
    pub(super) fn keep_only(&self, names: &HashSet<String>) -> Result<(), NebulaError> {
        let entries = match fs::read_dir(&self.dir) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            entries => entries?,
        };
        for entry in entries {
            let entry = entry?;
            let wanted = entry
                .file_name()
                .to_str()
                .is_some_and(|n| names.contains(n));
            if !wanted {
                match fs::remove_file(entry.path()) {
                    // A write that was still going on has renamed it.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    removed => removed?,
                }
            }
        }
        Ok(())
    }

    /// Bytes on disk, needed or not.
    pub(super) fn size(&self) -> u64 {
        let entries = fs::read_dir(&self.dir).into_iter().flatten().flatten();
        entries
            .filter_map(|entry| entry.metadata().ok())
            .map(|meta| meta.len())
            .sum()
    }

    pub(super) fn clear(&self) -> Result<(), NebulaError> {
        match fs::remove_dir_all(&self.dir) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }
}

/// What a chunk is called in the folder. Equal chunks have the same name.
pub(super) fn chunk_name(chunk: &DepotChunk) -> String {
    chunk.compressed_md5.to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::test_support::{make_chunk, unique_test_dir};

    #[test]
    fn test_staged_chunk_is_returned_unpacked() {
        let dir = unique_test_dir("staging_load");
        let staging = Staging::new(&dir);
        let (chunk, packed) = make_chunk(b"content");

        assert!(!staging.has(&chunk));
        staging.store(&chunk, &packed).unwrap();
        assert!(staging.has(&chunk));
        assert_eq!(staging.load(&chunk).unwrap(), b"content");

        staging.clear().unwrap();
        assert!(!dir.join(STAGING_DIR).exists());
        staging.clear().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_damaged_staged_chunk_does_not_count() {
        let dir = unique_test_dir("staging_damaged");
        let staging = Staging::new(&dir);
        let (chunk, packed) = make_chunk(b"content");
        staging.store(&chunk, &packed[..packed.len() - 1]).unwrap();

        assert!(dir.join(STAGING_DIR).join(&chunk.compressed_md5).exists());
        assert!(!staging.has(&chunk));
        assert!(staging.load(&chunk).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_staging_keeps_only_the_named_chunks() {
        let dir = unique_test_dir("staging_keep");
        let staging = Staging::new(&dir);
        let (wanted, wanted_packed) = make_chunk(b"wanted");
        let (other, other_packed) = make_chunk(b"other");
        staging.keep_only(&HashSet::new()).unwrap();
        staging.store(&wanted, &wanted_packed).unwrap();
        staging.store(&other, &other_packed).unwrap();

        let keep = HashSet::from([wanted.compressed_md5.clone()]);
        staging.keep_only(&keep).unwrap();

        assert!(staging.has(&wanted));
        assert!(!dir.join(STAGING_DIR).join(&other.compressed_md5).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A write goes on for a moment after its download was stopped.
    #[test]
    fn test_cleanup_during_a_write() {
        let dir = unique_test_dir("staging_race");
        let staging = Staging::new(&dir);
        let (chunk, packed) = make_chunk(b"content");
        let writer = staging.clone();
        let writing = std::thread::spawn(move || {
            for _ in 0..5000 {
                // The cleanup can take the file away.
                let _ = writer.store(&chunk, &packed);
            }
        });
        while !writing.is_finished() {
            staging.keep_only(&HashSet::new()).unwrap();
        }
        writing.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// GOG's manifests name the chunks.
    #[test]
    fn test_chunk_name_cannot_leave_the_folder() {
        let dir = unique_test_dir("staging_name");
        let staging = Staging::new(&dir);
        let (mut chunk, packed) = make_chunk(b"content");
        chunk.compressed_md5 = "../game.bin".into();

        assert!(staging.store(&chunk, &packed).is_err());
        assert!(!dir.join("game.bin").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
