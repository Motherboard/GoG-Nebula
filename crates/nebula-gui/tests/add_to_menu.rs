//! Runs the command that puts Nebula in the application menu.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// The home folder of a user who has no desktop.
struct Home(PathBuf);

impl Home {
    fn new(tag: &str) -> Self {
        let name = format!("nebula_gui_menu_{tag}_{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn entry(&self) -> PathBuf {
        self.0.join("data/applications/gog-nebula.desktop")
    }

    fn add_to_menu(&self, config_dir: Option<&Path>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_gog-nebula-gui"));
        if let Some(dir) = config_dir {
            command.arg("--config-dir").arg(dir);
        }
        command.arg("add-to-menu").env("HOME", &self.0);
        for (name, dir) in [("DATA", "data"), ("CONFIG", "config"), ("CACHE", "cache")] {
            command.env(format!("XDG_{name}_HOME"), self.0.join(dir));
        }
        // Should it ever open the window, then not on a real desktop.
        for name in ["DISPLAY", "WAYLAND_DISPLAY", "WAYLAND_SOCKET"] {
            command.env_remove(name);
        }
        command.output().unwrap()
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn test_entry_keeps_a_custom_config_dir() {
    let home = Home::new("config");
    let other = home.0.join("other");
    for (config_dir, end) in [
        (
            Some(other.as_path()),
            format!("gog-nebula-gui\" --config-dir \"{}\"", other.display()),
        ),
        (None, "gog-nebula-gui\"".into()),
    ] {
        let output = home.add_to_menu(config_dir);
        assert!(output.status.success(), "{output:?}");
        let said = String::from_utf8(output.stdout).unwrap();
        assert_eq!(said, format!("Created {}\n", home.entry().display()));
        let entry = fs::read_to_string(home.entry()).unwrap();
        let exec = entry.lines().find(|line| line.starts_with("Exec="));
        assert!(exec.unwrap().ends_with(&end), "{entry}");
    }
}

#[test]
fn test_entry_of_someone_else_is_an_error() {
    let home = Home::new("taken");
    let mine = "[Desktop Entry]\nName=Mine\n";
    fs::create_dir_all(home.entry().parent().unwrap()).unwrap();
    fs::write(home.entry(), mine).unwrap();
    let output = home.add_to_menu(None);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(said.contains("gog-nebula.desktop"), "{said}");
    assert_eq!(fs::read_to_string(home.entry()).unwrap(), mine);
}
