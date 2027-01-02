//! The entry of Nebula itself, which also gives its window an icon on Wayland.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use nebula_core::fs_util::write_file_atomic;

use super::{command, escaped, is_taken, ShortcutError};

/// What the entry is called, and how the main window belongs to it.
pub const APP_ID: &str = "gog-nebula";

/// Tells our entry from one the user wrote.
const APP_LINE: &str = "X-GoG-Nebula-App=true";

/// Drawn with `rsvg-convert -w <size> -h <size>`: 16 from gog-nebula-16.svg, 32
/// and 48 from gog-nebula-small.svg, the others from gog-nebula.svg.
const ICONS: [(u32, &[u8]); 6] = [
    (16, include_bytes!("../../assets/icon/16.png")),
    (32, include_bytes!("../../assets/icon/32.png")),
    (48, include_bytes!("../../assets/icon/48.png")),
    (64, include_bytes!("../../assets/icon/64.png")),
    (128, include_bytes!("../../assets/icon/128.png")),
    (256, include_bytes!("../../assets/icon/256.png")),
];

/// Writes the entry and its icons, also over earlier ones of ours.
pub fn add_to_menu(
    data_home: &Path,
    program: &Path,
    config_dir: Option<&Path>,
) -> Result<PathBuf, ShortcutError> {
    let entry = data_home.join(format!("applications/{APP_ID}.desktop"));
    if is_taken(&entry, APP_LINE)? {
        return Err(ShortcutError::NameTaken);
    }
    let text = format!(
        "[Desktop Entry]
Type=Application
Name=GoG-Nebula
Comment=Play and update your GOG games
Exec={}
Icon={APP_ID}
Terminal=false
Categories=Game;
StartupNotify=true
{APP_LINE}
",
        escaped(&command(program, config_dir)?),
    );
    let theme = data_home.join("icons/hicolor");
    for (size, png) in ICONS {
        let icon = theme.join(format!("{size}x{size}/apps/{APP_ID}.png"));
        write_file_atomic(&icon, png)?;
    }
    // Desktops keep their cache of the icons until this folder is newer.
    File::open(&theme)?.set_modified(SystemTime::now())?;
    write_file_atomic(&entry, text.as_bytes())?;
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::process::Command;
    use std::time::Duration;

    use super::*;
    use crate::worker::tests::temp_dir;

    const PROGRAM: &str = "/home/user/.cargo/bin/gog-nebula-gui";

    #[test]
    fn test_entry_and_icons_are_written() {
        let home = temp_dir("app_entry");
        let entry = home.join("applications/gog-nebula.desktop");
        let written = add_to_menu(&home, Path::new(PROGRAM), None).unwrap();
        assert_eq!(written, entry);
        let expected = r#"[Desktop Entry]
Type=Application
Name=GoG-Nebula
Comment=Play and update your GOG games
Exec="/home/user/.cargo/bin/gog-nebula-gui"
Icon=gog-nebula
Terminal=false
Categories=Game;
StartupNotify=true
X-GoG-Nebula-App=true
"#;
        assert_eq!(fs::read_to_string(&entry).unwrap(), expected);
        for size in [16, 32, 48, 64, 128, 256] {
            let icon = format!("icons/hicolor/{size}x{size}/apps/gog-nebula.png");
            let found = image::image_dimensions(home.join(icon)).unwrap();
            assert_eq!(found, (size, size));
        }

        // Again, after the program was moved.
        let config_dir = Some(Path::new("/my $et"));
        add_to_menu(&home, Path::new("/a b/gui"), config_dir).unwrap();
        let text = fs::read_to_string(&entry).unwrap();
        let exec = "\nExec=\"/a b/gui\" --config-dir \"/my \\\\$et\"\n";
        assert!(text.contains(exec), "{text}");
        match Command::new("desktop-file-validate").arg(&entry).output() {
            Ok(check) => {
                let said = String::from_utf8_lossy(&check.stdout);
                assert!(check.status.success(), "{said}");
            }
            Err(_) => eprintln!("skipped: desktop-file-validate is not installed"),
        }
        let _ = fs::remove_dir_all(&home);
    }

    /// Desktops only look for new icons if the folder of the theme is newer
    /// than their cache of it.
    #[test]
    fn test_icon_theme_is_marked_as_changed() {
        let home = temp_dir("app_theme");
        let theme = home.join("icons/hicolor");
        add_to_menu(&home, Path::new(PROGRAM), None).unwrap();
        let old = SystemTime::now() - Duration::from_secs(3600);
        fs::File::open(&theme).unwrap().set_modified(old).unwrap();
        add_to_menu(&home, Path::new(PROGRAM), None).unwrap();
        let changed = fs::metadata(&theme).unwrap().modified().unwrap();
        assert!(changed > old + Duration::from_secs(1800));
        let _ = fs::remove_dir_all(&home);
    }

    #[test]
    fn test_entry_of_someone_else_is_kept() {
        let home = temp_dir("app_taken");
        let entry = home.join("applications/gog-nebula.desktop");
        fs::create_dir(home.join("applications")).unwrap();
        fs::write(&entry, "[Desktop Entry]\nName=Mine\n").unwrap();
        let taken = add_to_menu(&home, Path::new(PROGRAM), None);
        assert!(matches!(taken, Err(ShortcutError::NameTaken)));
        let text = fs::read_to_string(&entry).unwrap();
        assert_eq!(text, "[Desktop Entry]\nName=Mine\n");
        assert!(!home.join("icons").exists());
        let _ = fs::remove_dir_all(&home);
    }
}
