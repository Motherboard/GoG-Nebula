//! Windows ignores upper and lower case in paths, so the parts of a Windows game may
//! spell the same path in different ways. On Linux those would be different files.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Gives every spelling of a path below `root` the same one: the one on disk, or
/// else the first one asked for.
pub(crate) struct PathSpelling {
    root: PathBuf,
    /// By lowercase path.
    chosen: HashMap<String, PathBuf>,
    /// What each folder on disk holds, by lowercase name.
    on_disk: HashMap<PathBuf, HashMap<String, Vec<String>>>,
}

impl PathSpelling {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            chosen: HashMap::new(),
            on_disk: HashMap::new(),
        }
    }

    pub(crate) fn resolve(&mut self, rel_path: &Path) -> PathBuf {
        let mut resolved = PathBuf::new();
        let mut key = String::new();
        for part in rel_path {
            let name = part.to_string_lossy();
            let lower = name.to_lowercase();
            key.push('/');
            key.push_str(&lower);
            if let Some(path) = self.chosen.get(&key) {
                resolved.clone_from(path);
                continue;
            }
            let folder = self
                .on_disk
                .entry(resolved.clone())
                .or_insert_with(|| list_folder(&self.root.join(&resolved)));
            let same = folder.get(&lower).map_or(&[][..], Vec::as_slice);
            match same.first() {
                Some(other) if !same.iter().any(|n| *n == name) => resolved.push(other),
                _ => resolved.push(part),
            }
            self.chosen.insert(key.clone(), resolved.clone());
        }
        resolved
    }
}

/// A folder that cannot be read counts as empty.
fn list_folder(dir: &Path) -> HashMap<String, Vec<String>> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect();
    names.sort();
    let mut by_lowercase: HashMap<_, Vec<_>> = HashMap::new();
    for name in names {
        by_lowercase
            .entry(name.to_lowercase())
            .or_default()
            .push(name);
    }
    by_lowercase
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::unique_test_dir;

    #[test]
    fn test_exact_spelling_wins_when_the_disk_has_several() {
        let dir = unique_test_dir("path_spelling");
        fs::create_dir_all(dir.join("DATA")).unwrap();
        fs::create_dir_all(dir.join("data")).unwrap();
        let resolve = |path: &str| PathSpelling::new(&dir).resolve(Path::new(path));
        assert_eq!(resolve("data/a"), Path::new("data/a"));
        assert_eq!(resolve("DATA/a"), Path::new("DATA/a"));
        assert_eq!(resolve("Data/a"), Path::new("DATA/a"));
    }
}
