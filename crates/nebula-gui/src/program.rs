//! Where this program is on disk.

use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;

/// The path to start this program again.
pub fn own_program() -> io::Result<PathBuf> {
    std::env::current_exe().map(without_deleted_ending)
}

/// Linux adds the ending if the file was replaced while the program runs, for
/// example by an update of Nebula.
fn without_deleted_ending(path: PathBuf) -> PathBuf {
    match path.as_os_str().as_bytes().strip_suffix(b" (deleted)") {
        Some(real) => OsStr::from_bytes(real).into(),
        None => path,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deleted_ending_is_removed() {
        for (path, expected) in [
            ("/opt/gog-nebula-gui (deleted)", "/opt/gog-nebula-gui"),
            ("/opt/gog-nebula-gui", "/opt/gog-nebula-gui"),
            ("/opt/a (deleted)/gui", "/opt/a (deleted)/gui"),
        ] {
            assert_eq!(without_deleted_ending(path.into()), PathBuf::from(expected));
        }
        let odd = OsStr::from_bytes(b"/opt/\xff (deleted)");
        let expected = OsStr::from_bytes(b"/opt/\xff");
        assert_eq!(without_deleted_ending(odd.into()), PathBuf::from(expected));
    }
}
