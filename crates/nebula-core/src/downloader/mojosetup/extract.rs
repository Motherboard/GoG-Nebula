use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::future::Future;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use md5::{Digest, Md5};

use crate::error::NebulaError;
use crate::manifest::{hex_encode, sanitize_depot_path};

use super::MojoSetupExtractResult;
use crate::downloader::blocking::run_blocking_cancellable;
use crate::downloader::fs_safety::{
    check_available_space, ensure_existing_ancestors_within, growth_of, prepare_contained_parent,
    validate_relative_symlink_target,
};
use crate::downloader::game_files::FileChange;

fn strip_mojosetup_prefix(name: &str, has_x86_64: bool) -> Option<&str> {
    let normalized = name.trim_start_matches("./");
    if let Some(rest) = normalized.strip_prefix("data/noarch/") {
        return (!rest.is_empty()).then_some(rest);
    }
    if let Some(rest) = normalized.strip_prefix("data/x86_64/") {
        return (!rest.is_empty()).then_some(rest);
    }
    if !has_x86_64 {
        if let Some(rest) = normalized.strip_prefix("data/x86/") {
            return (!rest.is_empty()).then_some(rest);
        }
    }
    None
}

/// The entry's name: UTF-8 if the stored bytes are valid UTF-8, otherwise CP437,
/// whatever the entry's UTF-8 flag says. zip 9's `name()` returns a `Result`, but
/// every byte sequence decodes as one or the other, so the error is not expected.
fn entry_name<'a, R: Read>(
    entry: &'a zip::read::ZipFile<'_, R>,
    index: usize,
) -> Result<Cow<'a, str>, NebulaError> {
    entry
        .name()
        .map_err(|e| NebulaError::Download(format!("failed reading ZIP entry {index} name: {e}")))
}

/// An installer whose list of files could be read.
struct Installer {
    archive: zip::ZipArchive<File>,
    has_x86_64: bool,
    unpacked_size: u64,
    /// How much larger the installed files get.
    growth: u64,
}

fn open_installer(archive_path: &Path, install_dir: &Path) -> Result<Installer, NebulaError> {
    let file = File::open(archive_path)?;
    let mut archive = zip::ZipArchive::new(file)
        .map_err(|e| NebulaError::Download(format!("failed to open MojoSetup ZIP archive: {e}")))?;

    // Pass 1: detect x86_64 presence and sum uncompressed size for the space check
    let mut has_x86_64 = false;
    for i in 0..archive.len() {
        let entry = archive
            .by_index(i)
            .map_err(|e| NebulaError::Download(format!("failed reading ZIP entry {i}: {e}")))?;
        if entry_name(&entry, i)?
            .trim_start_matches("./")
            .starts_with("data/x86_64/")
        {
            has_x86_64 = true;
            break;
        }
    }

    let (mut unpacked_size, mut growth) = (0u64, 0u64);
    for i in 0..archive.len() {
        let entry = archive
            .by_index(i)
            .map_err(|e| NebulaError::Download(format!("failed reading ZIP entry {i}: {e}")))?;
        let name = entry_name(&entry, i)?;
        let Some(path) = strip_mojosetup_prefix(&name, has_x86_64) else {
            continue;
        };
        unpacked_size = unpacked_size.saturating_add(entry.size());
        if !entry.is_dir() {
            let installed = install_dir.join(sanitize_depot_path(path)?);
            growth = growth.saturating_add(growth_of(&installed, entry.size()));
        }
    }
    Ok(Installer {
        archive,
        has_x86_64,
        unpacked_size,
        growth,
    })
}

/// Finds out what would stop unpacking before it changes anything. Unpacking an
/// installer asks for room for all its files, then deletes the installer.
fn check_mojosetup_parts(
    part_paths: &[PathBuf],
    install_dir: &Path,
    cancelled: &AtomicBool,
) -> Result<(), NebulaError> {
    let (mut used, mut freed) = (0u64, 0u64);
    for part in part_paths {
        if cancelled.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let installer = open_installer(part, install_dir)?;
        let needed = used.saturating_add(installer.unpacked_size);
        check_available_space(install_dir, needed.saturating_sub(freed))?;
        used = used.saturating_add(installer.growth);
        freed = freed.saturating_add(fs::metadata(part)?.len());
    }
    Ok(())
}

pub(super) async fn check_mojosetup_parts_async(
    part_paths: &[PathBuf],
    install_dir: &Path,
    cancel: &mut (impl Future<Output = ()> + Unpin),
) -> Result<(), NebulaError> {
    let (parts, dir) = (part_paths.to_vec(), install_dir.to_path_buf());
    run_blocking_cancellable(cancel, "installer check", move |cancelled| {
        check_mojosetup_parts(&parts, &dir, cancelled)
    })
    .await
}

fn extract_mojosetup_archive(
    archive_path: &Path,
    install_dir: &Path,
) -> Result<MojoSetupExtractResult, NebulaError> {
    let Installer {
        mut archive,
        has_x86_64,
        unpacked_size,
        ..
    } = open_installer(archive_path, install_dir)?;
    check_available_space(install_dir, unpacked_size)?;
    fs::create_dir_all(install_dir)?;
    let canon_root = fs::canonicalize(install_dir)?;

    // Pass 2: extract entries with path sanitization, symlink validation, Unix modes, and MD5 tracking
    let mut tracked_files = Vec::new();
    let mut file_md5s = BTreeMap::new();
    let mut buf = [0u8; 64 * 1024];

    for i in 0..archive.len() {
        let mut entry = archive
            .by_index(i)
            .map_err(|e| NebulaError::Download(format!("failed reading ZIP entry {i}: {e}")))?;
        let name = entry_name(&entry, i)?;
        let Some(stripped) = strip_mojosetup_prefix(&name, has_x86_64) else {
            continue;
        };
        let stripped = stripped.trim_end_matches('/');
        if stripped.is_empty() {
            continue;
        }
        let clean_rel = sanitize_depot_path(stripped)?;
        let rel_str = clean_rel.to_string_lossy().into_owned();
        let dest = install_dir.join(&clean_rel);

        let unix_mode = entry.unix_mode();
        let file_type = unix_mode.map(|m| m & 0o170000);
        let is_dir = entry.is_dir() || file_type == Some(0o040000);
        let is_symlink = entry.is_symlink() || file_type == Some(0o120000);

        if is_dir {
            // Check the directory itself too: an existing symlink at `dest` must not lead outside.
            ensure_existing_ancestors_within(&canon_root, install_dir, &clean_rel)?;
            fs::create_dir_all(&dest)?;
            continue;
        }

        let canon_parent = prepare_contained_parent(&canon_root, install_dir, &clean_rel)?;

        if is_symlink {
            let mut target_bytes = Vec::new();
            entry.by_ref().take(4096).read_to_end(&mut target_bytes)?;
            let target = String::from_utf8(target_bytes).map_err(|_| {
                NebulaError::Protocol(format!("non-UTF8 symlink target for {rel_str}"))
            })?;
            validate_relative_symlink_target(&canon_root, &canon_parent, &target)?;
            if fs::symlink_metadata(&dest).is_ok() {
                let _ = fs::remove_file(&dest);
            }
            std::os::unix::fs::symlink(&target, &dest)?;
            tracked_files.push(rel_str);
            continue;
        }

        // Remove stale symlink or read-only file before writing
        if let Ok(meta) = fs::symlink_metadata(&dest) {
            if meta.file_type().is_symlink() || (meta.permissions().mode() & 0o200) == 0 {
                let _ = fs::remove_file(&dest);
            }
        }

        let mut out = File::create(&dest)?;
        let mut hasher = Md5::new();
        loop {
            let n = entry.read(&mut buf)?;
            if n == 0 {
                break;
            }
            out.write_all(&buf[..n])?;
            hasher.update(&buf[..n]);
        }
        drop(out);

        let perm_bits = match unix_mode {
            Some(mode) => (mode & 0o777) | 0o600,
            None if rel_str == "start.sh" || rel_str.ends_with(".sh") => 0o755,
            None => 0o644,
        };
        let _ = fs::set_permissions(&dest, fs::Permissions::from_mode(perm_bits));

        let digest = hex_encode(&hasher.finalize());
        file_md5s.insert(rel_str.clone(), digest);
        tracked_files.push(rel_str);
    }

    Ok(MojoSetupExtractResult {
        tracked_files,
        file_md5s,
    })
}

/// Extracts a completed MojoSetup installer archive without honoring cancellation:
/// once `.part` download & verification have finished, extraction is a critical phase
/// that must finish cleanly rather than leaving files half-overwritten on disk.
pub(super) async fn extract_mojosetup_archive_async(
    archive_path: &Path,
    change: &FileChange,
) -> Result<MojoSetupExtractResult, NebulaError> {
    let arch = archive_path.to_path_buf();
    let dir = change.dir().to_path_buf();
    tokio::task::spawn_blocking(move || extract_mojosetup_archive(&arch, &dir))
        .await
        .map_err(|e| NebulaError::Download(format!("MojoSetup extraction task failed: {e}")))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::fs_safety::set_free_space;
    use crate::downloader::test_support::{build_fake_mojosetup_sh, unique_test_dir};
    use std::future::{pending, ready};

    /// Clears the "names are UTF-8" flag (general purpose bit 11) in every local and
    /// central directory header, as older Linux zip tools write archives. Entries must
    /// be stored (not compressed), so the header signatures cannot appear in file data.
    fn clear_utf8_name_flags(zip_bytes: &mut [u8]) {
        let mut i = 0;
        while i + 10 <= zip_bytes.len() {
            let flags_at = match &zip_bytes[i..i + 4] {
                b"PK\x03\x04" => Some(i + 6),
                b"PK\x01\x02" => Some(i + 8),
                _ => None,
            };
            if let Some(at) = flags_at {
                zip_bytes[at + 1] &= !0x08;
            }
            i += 1;
        }
    }

    #[test]
    fn test_mojosetup_extractor_decodes_unflagged_names_as_utf8_then_cp437() {
        let dir = unique_test_dir("mojosetup_names");

        let mut cursor = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut cursor);
            let opts = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored);
            // Valid UTF-8 bytes, with the UTF-8 flag cleared below.
            writer.start_file("data/noarch/café.txt", opts).unwrap();
            writer.write_all(b"utf8").unwrap();
            // Placeholder bytes, replaced below by CP437 0x82 ("é"), which is not UTF-8.
            writer.start_file("data/noarch/rQsumQ.txt", opts).unwrap();
            writer.write_all(b"cp437").unwrap();
            writer.finish().unwrap();
        }
        let mut bytes = cursor.into_inner();
        clear_utf8_name_flags(&mut bytes);
        let mut replaced = 0;
        for window_start in 0..bytes.len() - 6 {
            if &bytes[window_start..window_start + 6] == b"rQsumQ" {
                bytes[window_start + 1] = 0x82;
                bytes[window_start + 5] = 0x82;
                replaced += 1;
            }
        }
        assert_eq!(replaced, 2, "name appears in the local and central headers");

        let archive = dir.join("names.zip");
        fs::write(&archive, &bytes).unwrap();
        let out_dir = dir.join("out");
        fs::create_dir_all(&out_dir).unwrap();
        let result = extract_mojosetup_archive(&archive, &out_dir).unwrap();

        // zip 2 decoded every unflagged name as CP437, which turned "café" into "caf├⌐".
        // zip 9 tries UTF-8 first and falls back to CP437.
        assert_eq!(
            fs::read(out_dir.join("café.txt")).unwrap(),
            b"utf8",
            "unflagged UTF-8 name is decoded as UTF-8"
        );
        assert_eq!(
            fs::read(out_dir.join("résumé.txt")).unwrap(),
            b"cp437",
            "unflagged non-UTF-8 name is decoded as CP437"
        );
        assert!(result.tracked_files.contains(&"café.txt".to_string()));
        assert!(result.tracked_files.contains(&"résumé.txt".to_string()));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_mojosetup_extractor_rejects_zip_slip_and_escaping_symlinks() {
        let dir = unique_test_dir("mojosetup_sec");

        // 1. Path traversal entry
        let bad_path_zip = dir.join("bad_path.sh");
        fs::write(
            &bad_path_zip,
            build_fake_mojosetup_sh(&[("data/noarch/../../evil.txt", b"nope", 0o100644)]),
        )
        .unwrap();
        let out_dir = dir.join("out1");
        fs::create_dir_all(&out_dir).unwrap();
        let err = extract_mojosetup_archive(&bad_path_zip, &out_dir)
            .err()
            .expect("must reject path traversal");
        assert!(matches!(err, NebulaError::Protocol(_)));

        // 2. Escaping relative symlink
        let bad_link_zip = dir.join("bad_link.sh");
        fs::write(
            &bad_link_zip,
            build_fake_mojosetup_sh(&[(
                "data/noarch/lib/escape.so",
                b"../../../etc/passwd",
                0o120777,
            )]),
        )
        .unwrap();
        let out_dir2 = dir.join("out2");
        fs::create_dir_all(&out_dir2).unwrap();
        let err = extract_mojosetup_archive(&bad_link_zip, &out_dir2)
            .err()
            .expect("must reject escaping symlink");
        assert!(matches!(err, NebulaError::Protocol(_)));

        // 3. Absolute symlink
        let abs_link_zip = dir.join("abs_link.sh");
        fs::write(
            &abs_link_zip,
            build_fake_mojosetup_sh(&[("data/noarch/abs.so", b"/etc/passwd", 0o120777)]),
        )
        .unwrap();
        let out_dir3 = dir.join("out3");
        fs::create_dir_all(&out_dir3).unwrap();
        let err = extract_mojosetup_archive(&abs_link_zip, &out_dir3)
            .err()
            .expect("must reject absolute symlink");
        assert!(matches!(err, NebulaError::Protocol(_)));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_mojosetup_extractor_rejects_chained_symlink_escapes() {
        let dir = unique_test_dir("mojosetup_chain");

        // Each case: a symlink that is lexically "inside", then one built on it that really
        // escapes, then a file written through the escaping link.
        type ArchiveEntry<'a> = (&'a str, &'a [u8], u32);
        let cases: Vec<(&str, Vec<ArchiveEntry>)> = vec![
            (
                "dot_then_parent",
                vec![
                    ("data/noarch/a", b".", 0o120777),
                    ("data/noarch/a/b", b"..", 0o120777),
                    ("data/noarch/b/evil.txt", b"pwned", 0o100644),
                ],
            ),
            (
                "parent_then_grandparent",
                vec![
                    ("data/noarch/a/b", b"..", 0o120777),
                    ("data/noarch/a/b/c", b"../..", 0o120777),
                    ("data/noarch/a/b/c/evil.txt", b"pwned", 0o100644),
                ],
            ),
            (
                "parent_after_symlinked_component",
                vec![
                    ("data/noarch/a", b".", 0o120777),
                    ("data/noarch/esc", b"a/..", 0o120777),
                    ("data/noarch/esc/evil.txt", b"pwned", 0o100644),
                ],
            ),
        ];

        for (name, entries) in cases {
            let case_dir = dir.join(name);
            let install = case_dir.join("game");
            fs::create_dir_all(&install).unwrap();
            let archive = case_dir.join("chain.sh");
            fs::write(&archive, build_fake_mojosetup_sh(&entries)).unwrap();

            let res = extract_mojosetup_archive(&archive, &install);
            assert!(
                matches!(res, Err(NebulaError::Protocol(_))),
                "case {name}: chained symlink escape must be rejected"
            );
            assert!(
                !case_dir.join("evil.txt").exists() && !dir.join("evil.txt").exists(),
                "case {name}: file was written outside the install directory"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_room_is_checked_for_every_installer() {
        let dir = unique_test_dir("installer_parts");
        std::fs::write(dir.join("game.bin"), [0; 100]).unwrap();
        let parts = [("game.bin", 150), ("dlc.bin", 1 << 20)].map(|(name, size)| {
            let entry = (&*format!("data/noarch/{name}"), &*vec![0; size], 0o100644);
            let part = dir.join(format!("{name}.part"));
            std::fs::write(&part, build_fake_mojosetup_sh(&[entry])).unwrap();
            part
        });
        // The game grows by 50 bytes, and its installer is deleted before the DLC.
        let needed = (1 << 20) + 50 - parts[0].metadata().unwrap().len();

        set_free_space(&dir, needed - 1);
        let result = check_mojosetup_parts_async(&parts, &dir, &mut pending()).await;
        assert!(
            matches!(result, Err(NebulaError::InsufficientSpace { required, .. }) if required == needed),
            "{result:?}"
        );

        set_free_space(&dir, needed);
        check_mojosetup_parts_async(&parts, &dir, &mut pending())
            .await
            .unwrap();
        let result = check_mojosetup_parts_async(&parts, &dir, &mut ready(())).await;
        assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
