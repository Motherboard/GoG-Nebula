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
    let mut command = Command::new("git");
    command.args(args).current_dir(root);
    // A Git that started this, as `git rebase -x` does, may mean another one.
    for name in ["GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"] {
        command.env_remove(name);
    }
    let output = command
        .output()
        .ok()
        .filter(|output| output.status.success())?;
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
            git(&self.0, args).unwrap_or_else(|| panic!("git {args:?} failed"))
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
        let changed = format!("1.2.3 ({commit}, modified)");
        for file in ["Cargo.toml", "Cargo.lock", "crates/a.rs"] {
            assert_eq!(describe("1.2.3", &repo.0), clean);
            fs::write(repo.0.join(file), "new").unwrap();
            assert_eq!(describe("1.2.3", &repo.0), changed, "{file}");
            fs::write(repo.0.join(file), "old").unwrap();
        }
        fs::write(repo.0.join("crates/a.rs"), "new").unwrap();
        repo.git(&["add", "."]);
        assert_eq!(describe("1.2.3", &repo.0), changed);
    }

    /// As in `git rebase -x "cargo test"` in a linked worktree.
    #[test]
    fn test_repository_of_a_calling_git_is_left_alone() {
        let name = format!("nebula_version_caller_{}", std::process::id());
        let caller = std::env::temp_dir().join(name);
        let other = "build_info::tests::test_sources_without_git_have_only_the_version";
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", other])
            .env("GIT_DIR", &caller)
            .output()
            .unwrap();
        let touched = caller.exists();
        let _ = fs::remove_dir_all(&caller);
        // It succeeds without running anything if there is no such test.
        let ran = String::from_utf8_lossy(&child.stdout).contains("1 passed");
        assert!(!touched && ran, "{child:?}");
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
