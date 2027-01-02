//! `umu-run`, which starts Windows games: where it is, and what its output says
//! about a launch.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use crate::config::{home_dir, UMU_RUN};
use crate::error::NebulaError;
use crate::launcher::{LaunchPhase, RuntimeStep};
use crate::proton::proton_name;

/// The program that `umu_path` of the settings stands for. The field can be empty.
pub(crate) fn find_umu(umu_path: &Path) -> Result<PathBuf, NebulaError> {
    let umu_path = if umu_path.as_os_str().is_empty() {
        Path::new(UMU_RUN)
    } else {
        umu_path
    };
    let path_var = std::env::var_os("PATH");
    find_umu_in(umu_path, path_var.as_deref(), &home_dir()).ok_or_else(|| {
        NebulaError::UmuNotFound {
            path: umu_path.to_path_buf(),
        }
    })
}

fn find_umu_in(umu_path: &Path, path_var: Option<&OsStr>, home: &Path) -> Option<PathBuf> {
    let on_path = |name: &Path| {
        std::env::split_paths(path_var.unwrap_or_default())
            .map(|dir| dir.join(name))
            .find(|program| program.is_absolute() && program.is_file())
    };
    let of_lutris = home.join(".local/share/lutris/runtime/umu/umu-run");
    let is_name = umu_path.components().count() == 1;
    let mut found = if is_name {
        on_path(umu_path)
    } else {
        umu_path.is_file().then(|| umu_path.to_path_buf())
    };
    // Older versions wrote the one of Lutris into new settings, installed or not.
    if umu_path == Path::new(UMU_RUN) || umu_path == of_lutris {
        found = found
            .or_else(|| on_path(Path::new(UMU_RUN)))
            .or_else(|| of_lutris.is_file().then_some(of_lutris));
    }
    found
}

fn classify_runtime_line(line: &str) -> Option<LaunchPhase> {
    if line.contains("ntsync:")
        || line.contains("Proton: Executable is")
        || line.contains("launching with 'umu.exe'")
    {
        Some(LaunchPhase::LaunchingExecutable)
    } else if line.contains("ProtonFixes")
        || line.contains("Running '")
        || line.contains("Re-entering container")
        || line.starts_with("Proton: ")
    {
        Some(LaunchPhase::StartingProton)
    } else {
        classify_runtime_step(line).map(LaunchPhase::PreparingRuntime)
    }
}

fn classify_runtime_step(line: &str) -> Option<RuntimeStep> {
    let message = line
        .split_once("INFO:")
        .map_or(line, |(_, message)| message)
        .trim_start();
    // A download that was interrupted: "Found '<file>.parts' in cache, resuming..."
    let resumed = message
        .strip_prefix("Found '")
        .and_then(|rest| rest.split_once("' in cache"))
        .map(|(file, _)| file);
    if let Some(file) = message.strip_prefix("Downloading ").or(resumed) {
        Some(RuntimeStep::Downloading(runtime_name(file)))
    } else if let Some(file) = message.strip_prefix("Extracting ") {
        Some(RuntimeStep::Installing(runtime_name(file)))
    } else if let Some((file, _)) = message
        .split_once(": SHA512 is OK")
        .or_else(|| message.split_once(": SHA256 is OK"))
    {
        Some(RuntimeStep::Installing(runtime_name(file)))
    } else if message.starts_with("Using ") || umu_version(line).is_some() {
        // umu starts its work, or has what it was fetching.
        Some(RuntimeStep::Checking)
    } else {
        None
    }
}

/// The version in umu's first line, "umu-launcher version 1.4.4 (...)".
fn umu_version(line: &str) -> Option<&str> {
    let (_, version) = line.split_once("umu-launcher version ")?;
    version.split_whitespace().next()
}

/// Before 1.4 umu does not say when it starts the game, and does not know the
/// runtime that current Protons need. Builds without a number are taken as new.
fn is_too_old(version: &str) -> bool {
    let mut parts = version
        .split('.')
        .map_while(|part| part.parse::<u32>().ok());
    parts.next().is_some_and(|major| {
        let minor = parts.next().unwrap_or(0);
        (major, minor) < (1, 4)
    })
}

/// This umu, of the given version, cannot be used.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct UmuTooOld(pub(crate) String);

/// Follows the output of the runner, which can be umu or any other program.
#[derive(Default)]
pub(crate) struct RunnerOutput {
    is_umu: bool,
}

impl RunnerOutput {
    /// How far the launch is after `line`, if the line tells.
    pub(crate) fn phase_of(&mut self, line: &str) -> Result<Option<LaunchPhase>, UmuTooOld> {
        if let Some(version) = umu_version(line) {
            if is_too_old(version) {
                return Err(UmuTooOld(version.to_string()));
            }
            self.is_umu = true;
        }
        // Another program may use umu's words for something else.
        Ok(classify_runtime_line(line)
            .filter(|phase| self.is_umu || !matches!(phase, LaunchPhase::PreparingRuntime(_))))
    }
}

/// "GE-Proton11-20.tar.gz..." is GE-Proton11-20.
fn runtime_name(file: &str) -> String {
    if file.contains("steamrt") || file.contains("SteamLinuxRuntime") {
        return "Steam Runtime".to_string();
    }
    let end = [".tar", ".sha", "..."]
        .iter()
        .filter_map(|suffix| file.find(suffix))
        .min()
        .unwrap_or(file.len());
    proton_name(&file[..end]).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::unique_test_dir;

    #[test]
    fn test_classify_runtime_line_recognizes_umu_and_proton_milestones() {
        assert_eq!(
            classify_runtime_line("INFO: umu-launcher version 1.4.4"),
            Some(LaunchPhase::PreparingRuntime(RuntimeStep::Checking))
        );
        assert_eq!(
            classify_runtime_line(
                "INFO: Re-entering container through bus 'com.steampowered.App1'"
            ),
            Some(LaunchPhase::StartingProton)
        );
        assert_eq!(
            classify_runtime_line("INFO: Running 'GE-Proton11-19-x86_64' using runtime 'steamrt4'"),
            Some(LaunchPhase::StartingProton)
        );
        assert_eq!(
            classify_runtime_line("ProtonFixes[123] INFO: Running checks"),
            Some(LaunchPhase::StartingProton)
        );
        assert_eq!(
            classify_runtime_line("Proton: Executable is a unix path, launching with 'umu.exe'."),
            Some(LaunchPhase::LaunchingExecutable)
        );
        assert_eq!(
            classify_runtime_line("ntsync: up and running."),
            Some(LaunchPhase::LaunchingExecutable)
        );
        assert_eq!(classify_runtime_line("unrelated noise line"), None);
    }

    /// The lines are those of umu-launcher, for a new download, for one that
    /// goes on after an interruption, and for the Steam Runtime.
    #[test]
    fn test_classify_runtime_line_names_what_is_downloaded_and_installed() {
        let step = |line| match classify_runtime_line(line) {
            Some(LaunchPhase::PreparingRuntime(step)) => step,
            other => panic!("{line}: {other:?}"),
        };
        for (line, name) in [
            ("INFO: Downloading GE-Proton11-20.sha512sum...", "GE-Proton11-20"),
            (
                "INFO: Downloading GE-Proton11-20-x86_64.tar.gz...",
                "GE-Proton11-20",
            ),
            ("Downloading GE-Proton...", "GE-Proton"),
            ("INFO: Downloading UMU-Proton-9.0-4e.tar.gz...", "UMU-Proton-9.0-4e"),
            (
                "[umu.umu_proton:414] INFO: Downloading GE-Proton11-20.tar.gz...",
                "GE-Proton11-20",
            ),
            (
                "INFO: Found 'GE-Proton11-20.tar.gz.parts' in cache, resuming...",
                "GE-Proton11-20",
            ),
            (
                "INFO: Downloading steamrt4 (4.0.20261201.1), please wait...",
                "Steam Runtime",
            ),
            (
                "INFO: Found 'SteamLinuxRuntime_4.tar.xz.4.0.20261201.1.parts' in cache, resuming...",
                "Steam Runtime",
            ),
        ] {
            assert_eq!(step(line), RuntimeStep::Downloading(name.into()), "{line}");
        }
        for (line, name) in [
            (
                "INFO: GE-Proton11-20.tar.gz: SHA512 is OK",
                "GE-Proton11-20",
            ),
            (
                "INFO: Extracting GE-Proton11-20.tar.gz...",
                "GE-Proton11-20",
            ),
            (
                "INFO: SteamLinuxRuntime_4.tar.xz: SHA256 is OK",
                "Steam Runtime",
            ),
        ] {
            assert_eq!(step(line), RuntimeStep::Installing(name.into()), "{line}");
        }
        for line in [
            "INFO: Using GE-Proton11-20",
            "INFO: Using steamrt4 (latest)",
        ] {
            assert_eq!(step(line), RuntimeStep::Checking, "{line}");
        }
    }

    #[test]
    fn test_find_umu_takes_the_installed_one_unless_the_settings_name_another() {
        let dir = unique_test_dir("find_umu");
        let (home, first, second) = (dir.join("home"), dir.join("first"), dir.join("second"));
        let path_var = std::env::join_paths([&first, &second]).unwrap();
        let find = |umu_path: &Path| find_umu_in(umu_path, Some(&path_var), &home);
        let install = |umu: &Path| {
            std::fs::create_dir_all(umu.parent().unwrap()).unwrap();
            std::fs::write(umu, "").unwrap();
        };
        let any = Path::new("umu-run");
        let of_lutris = home.join(".local/share/lutris/runtime/umu/umu-run");
        let packaged = second.join("umu-run");
        let own = dir.join("own/umu-run");

        assert_eq!(find(any), None);
        assert_eq!(find(&of_lutris), None);

        install(&of_lutris);
        assert_eq!(find(any), Some(of_lutris.clone()));

        install(&packaged);
        assert_eq!(find(any), Some(packaged.clone()));
        assert_eq!(find(&of_lutris), Some(of_lutris.clone()));

        // Settings of an older Nebula have the one of Lutris, installed or not.
        std::fs::remove_file(&of_lutris).unwrap();
        assert_eq!(find(&of_lutris), Some(packaged));

        // The user's own choice is not replaced by another.
        assert_eq!(find(&own), None);
        assert_eq!(find(Path::new("my-umu")), None);
        install(&own);
        install(&first.join("my-umu"));
        assert_eq!(find(&own), Some(own.clone()));
        assert_eq!(find(Path::new("my-umu")), Some(first.join("my-umu")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whether this computer has umu or not.
    #[test]
    fn test_an_empty_path_finds_the_same_umu_as_the_default() {
        let find = |umu_path| find_umu(Path::new(umu_path)).map_err(|e| e.to_string());
        assert_eq!(find(""), find("umu-run"));
    }

    #[test]
    fn test_umu_must_be_1_4_or_newer() {
        let first_line = |version: &str| {
            let mut output = RunnerOutput::default();
            output.phase_of(&format!(
                "INFO: umu-launcher version {version} (3.14.10 (main))"
            ))
        };
        for version in ["1.4.0", "1.4.0.rc1", "1.4.4", "1.10.0", "2.0", "unknown"] {
            let checking = LaunchPhase::PreparingRuntime(RuntimeStep::Checking);
            assert_eq!(first_line(version), Ok(Some(checking)), "{version}");
        }
        for version in ["1.3.0", "1.2.9", "0.1-RC4", "1"] {
            assert_eq!(first_line(version), Err(UmuTooOld(version.into())));
        }
        // 1.1 prints its lines in bold, also into a pipe.
        assert_eq!(
            RunnerOutput::default().phase_of("\u{1b}[1mumu-launcher version 1.1.4 (3.13.1)"),
            Err(UmuTooOld("1.1.4".into()))
        );
        // The path of its own files, in an error.
        assert_eq!(
            RunnerOutput::default()
                .phase_of("  File \"/opt/umu-launcher/umu/umu_run.py\", line 205"),
            Ok(None)
        );
    }
}
