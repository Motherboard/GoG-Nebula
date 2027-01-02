//! Used by the build script.

use std::path::Path;
use std::process::Command;

/// What the program is made of.
pub const SOURCES: [&str; 3] = ["crates", "Cargo.toml", "Cargo.lock"];

/// Without the commit if `root` is not a repository of its own, as in an
/// unpacked archive.
pub fn describe(version: &str, root: &Path) -> String {
    // Empty only at the top of a repository.
    if git(root, &["rev-parse", "--show-prefix"]).as_deref() != Some("") {
        return version.into();
    }
    let Some(commit) = git(root, &["rev-parse", "--short=7", "HEAD"]) else {
        return version.into();
    };
    let diff = [&["diff", "--name-only", "HEAD", "--"][..], &SOURCES].concat();
    match git(root, &diff).as_deref() {
        Some("") => format!("{version} ({commit})"),
        _ => format!("{version} ({commit}, modified)"),
    }
}

/// What it says, if it succeeds.
pub fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).current_dir(root).output();
    let output = output.ok().filter(|output| output.status.success())?;
    Some(String::from_utf8(output.stdout).ok()?.trim().into())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::*;

    /// A workspace like ours, with one commit.
    struct Repo(PathBuf);

    impl Repo {
        fn new(tag: &str) -> Self {
            let name = format!("nebula_version_{tag}_{}", std::process::id());
            let repo = Self(std::env::temp_dir().join(name));
            fs::create_dir_all(repo.0.join("crates")).unwrap();
            for file in ["Cargo.toml", "Cargo.lock", "README.md", "crates/a.rs"] {
                fs::write(repo.0.join(file), "old").unwrap();
            }
            repo.git(&["init", "-q"]);
            repo.git(&["add", "."]);
            let user = ["-c", "user.name=a", "-c", "user.email=a@b"];
            let commit = ["-c", "commit.gpgsign=false", "commit", "-qm", "a"];
            repo.git(&[&user[..], &commit].concat());
            repo
        }

        fn git(&self, args: &[&str]) -> String {
            let git = Command::new("git").args(args).current_dir(&self.0).output();
            let git = git.unwrap();
            assert!(git.status.success(), "{args:?}: {git:?}");
            String::from_utf8(git.stdout).unwrap().trim().into()
        }
    }

    impl Drop for Repo {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn test_commit_and_changes_are_named() {
        let repo = Repo::new("commit");
        let commit = repo.git(&["rev-parse", "--short=7", "HEAD"]);
        let clean = format!("1.2.3 ({commit})");
        assert_eq!(describe("1.2.3", &repo.0), clean);
        // Not part of the program.
        for file in ["README.md", "notes.txt"] {
            fs::write(repo.0.join(file), "new").unwrap();
        }
        assert_eq!(describe("1.2.3", &repo.0), clean);
        fs::write(repo.0.join("crates/a.rs"), "new").unwrap();
        let changed = format!("1.2.3 ({commit}, modified)");
        assert_eq!(describe("1.2.3", &repo.0), changed);
        repo.git(&["add", "."]);
        assert_eq!(describe("1.2.3", &repo.0), changed);
    }

    #[test]
    fn test_sources_without_git_have_only_the_version() {
        let repo = Repo::new("plain");
        // An unpacked archive, in the repository of something else.
        let archive = repo.0.join("archive");
        fs::create_dir(&archive).unwrap();
        assert_eq!(describe("1.2.3", &archive), "1.2.3");
        fs::remove_dir_all(repo.0.join(".git")).unwrap();
        assert_eq!(describe("1.2.3", &repo.0), "1.2.3");
    }
}
