//! The entries of games and of Nebula itself in the desktop's application menu.

pub mod app;
pub mod icon;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use image::DynamicImage;
use nebula_core::fs_util::write_file_atomic;

/// Names the game an entry is for, and so the entries that are ours.
const GAME_KEY: &str = "X-GoG-Nebula-Game";

pub struct Shortcut<'a> {
    pub slug: &'a str,
    pub name: &'a str,
    /// Of this program.
    pub program: &'a Path,
    /// Only if it is not the default one.
    pub config_dir: Option<&'a Path>,
}

#[derive(Debug)]
pub enum ShortcutError {
    /// The entry of that name is not from us, or for another game.
    NameTaken,
    Io(io::Error),
}

impl From<io::Error> for ShortcutError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// What the entry of this game is called, and how its window belongs to it.
pub fn entry_id(slug: &str) -> String {
    format!("gog-nebula-{}", file_name(slug))
}

fn file_name(slug: &str) -> String {
    let name = slug.chars().map(|c| if is_plain(c) { c } else { '_' });
    name.collect()
}

/// Means nothing special in a file name or a command line.
fn is_plain(c: char) -> bool {
    c.is_ascii_alphanumeric() || "-_.".contains(c)
}

struct Files {
    entry: PathBuf,
    icon: PathBuf,
}

impl Files {
    fn of(data_home: &Path, slug: &str) -> Self {
        let (id, name) = (entry_id(slug), file_name(slug));
        Self {
            entry: data_home.join(format!("applications/{id}.desktop")),
            icon: data_home.join(format!("gog-nebula/icons/{name}.png")),
        }
    }

    /// Whether there is an entry that is not for this game.
    fn is_taken(&self, slug: &str) -> io::Result<bool> {
        is_taken(&self.entry, &format!("{GAME_KEY}={}", escaped(slug)))
    }
}

/// Whether there is an entry without the line that makes it ours.
fn is_taken(entry: &Path, our_line: &str) -> io::Result<bool> {
    match fs::read(entry) {
        Ok(entry) => {
            let mut lines = entry.split(|byte| *byte == b'\n');
            Ok(lines.all(|line| line != our_line.as_bytes()))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Writes the entry, also over an earlier one of the same game.
pub fn create(
    data_home: &Path,
    shortcut: &Shortcut<'_>,
    icon: Option<&DynamicImage>,
) -> Result<PathBuf, ShortcutError> {
    let files = Files::of(data_home, shortcut.slug);
    if files.is_taken(shortcut.slug)? {
        return Err(ShortcutError::NameTaken);
    }
    let entry = match icon {
        Some(_) => desktop_entry(shortcut, as_text(&files.icon)?)?,
        // Each theme has it.
        None => desktop_entry(shortcut, "applications-games")?,
    };
    if let Some(icon) = icon {
        write_file_atomic(&files.icon, &icon::as_png(icon)?)?;
    }
    write_file_atomic(&files.entry, entry.as_bytes())?;
    Ok(files.entry)
}

/// Removes what [`create`] wrote for this game.
pub fn remove(data_home: &Path, slug: &str) -> io::Result<()> {
    let files = Files::of(data_home, slug);
    if files.is_taken(slug)? {
        return Ok(());
    }
    for file in [files.entry, files.icon] {
        match fs::remove_file(file) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// By the rules of the Desktop Entry Specification.
fn desktop_entry(shortcut: &Shortcut<'_>, icon: &str) -> io::Result<String> {
    let mut exec = command(shortcut.program, shortcut.config_dir)?;
    exec += " play ";
    if shortcut.slug.starts_with('-') {
        exec += "-- ";
    }
    if !shortcut.slug.is_empty() && shortcut.slug.chars().all(is_plain) {
        exec += shortcut.slug;
    } else {
        exec += &quoted(shortcut.slug);
    }
    Ok(format!(
        "[Desktop Entry]
Type=Application
Name={}
Comment=Play with GoG-Nebula
Exec={}
Icon={}
Terminal=false
Categories=Game;
StartupNotify=true
{GAME_KEY}={}
",
        escaped(shortcut.name),
        escaped(&exec),
        escaped(icon),
        escaped(shortcut.slug),
    ))
}

/// Starts the program with these settings.
fn command(program: &Path, config_dir: Option<&Path>) -> io::Result<String> {
    let mut command = quoted(as_text(program)?);
    if let Some(dir) = config_dir {
        command += &format!(" --config-dir {}", quoted(as_text(dir)?));
    }
    Ok(command)
}

fn as_text(path: &Path) -> io::Result<&str> {
    path.to_str().ok_or_else(|| {
        let reason = format!("{} is not valid Unicode", path.display());
        io::Error::new(io::ErrorKind::InvalidInput, reason)
    })
}

/// One argument of a command line.
fn quoted(argument: &str) -> String {
    let mut quoted = String::from('"');
    for c in argument.chars() {
        match c {
            '"' | '`' | '$' | '\\' => quoted.extend(['\\', c]),
            '%' => quoted += "%%",
            c => quoted.push(c),
        }
    }
    quoted + "\""
}

/// The value of any key, which ends with the line.
fn escaped(value: &str) -> String {
    let value = value.replace('\\', r"\\");
    let value = value.replace('\n', r"\n").replace('\r', r"\r");
    value.replace('\t', r"\t")
}

/// What an entry has to say about the settings, so that they are found from it.
pub fn custom_dir(dir: &Path, default: &Path) -> io::Result<Option<PathBuf>> {
    // The desktop starts programs in another folder.
    let dir = std::path::absolute(dir)?;
    Ok((dir != default).then_some(dir))
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    use std::process::Command;

    use image::GenericImageView;

    use super::*;
    use crate::worker::tests::temp_dir;

    fn bg3() -> Shortcut<'static> {
        Shortcut {
            slug: "bg3",
            name: "Baldur's Gate 3",
            program: Path::new("/home/user/.cargo/bin/gog-nebula-gui"),
            config_dir: None,
        }
    }

    fn exec_of(shortcut: &Shortcut<'_>) -> String {
        let entry = desktop_entry(shortcut, "x").unwrap();
        let mut lines = entry.lines().filter_map(|line| line.strip_prefix("Exec="));
        let exec = lines.next().unwrap().to_string();
        assert_eq!(lines.next(), None);
        exec
    }

    #[test]
    fn test_file_name_is_safe() {
        for (slug, id) in [
            ("baldurs-gate-3_v1.0", "gog-nebula-baldurs-gate-3_v1.0"),
            ("../x y", "gog-nebula-.._x_y"),
            ("żółw\n%f", "gog-nebula-___w__f"),
        ] {
            assert_eq!(entry_id(slug), id);
        }
    }

    #[test]
    fn test_desktop_entry_of_a_plain_game() {
        let icon = "/home/user/.local/share/gog-nebula/icons/bg3.png";
        let expected = r#"[Desktop Entry]
Type=Application
Name=Baldur's Gate 3
Comment=Play with GoG-Nebula
Exec="/home/user/.cargo/bin/gog-nebula-gui" play bg3
Icon=/home/user/.local/share/gog-nebula/icons/bg3.png
Terminal=false
Categories=Game;
StartupNotify=true
X-GoG-Nebula-Game=bg3
"#;
        assert_eq!(desktop_entry(&bg3(), icon).unwrap(), expected);
    }

    #[test]
    fn test_exec_survives_odd_paths() {
        for (program, in_file) in [
            ("/a b/x", r#""/a b/x""#),
            ("/100%/%f", r#""/100%%/%%f""#),
            (r#"/a"b"#, r#""/a\\"b""#),
            ("/a`b", r#""/a\\`b""#),
            ("/a$b", r#""/a\\$b""#),
            (r"/a\b", r#""/a\\\\b""#),
            ("/a\nb", r#""/a\nb""#),
        ] {
            let program = Path::new(program);
            let shortcut = Shortcut { program, ..bg3() };
            assert_eq!(exec_of(&shortcut), format!("{in_file} play bg3"));
        }
        for (slug, in_file) in [
            ("-x", "-- -x"),
            ("a b", r#""a b""#),
            ("", r#""""#),
            ("it's", r#""it's""#),
        ] {
            let exec = exec_of(&Shortcut { slug, ..bg3() });
            assert!(exec.ends_with(&format!("\" play {in_file}")), "{exec}");
        }
        let config_dir = Some(Path::new("/my $et"));
        let exec = exec_of(&Shortcut {
            config_dir,
            ..bg3()
        });
        let end = r#"gui" --config-dir "/my \\$et" play bg3"#;
        assert!(exec.ends_with(end), "{exec}");
        // These files are text.
        let program = Path::new(OsStr::from_bytes(b"/a\xff"));
        let odd = desktop_entry(&Shortcut { program, ..bg3() }, "x");
        assert_eq!(odd.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_name_with_a_line_break_adds_no_key() {
        let name = "A\nExec=evil\r\\s";
        let entry = desktop_entry(&Shortcut { name, ..bg3() }, "x").unwrap();
        assert!(entry.contains("\nName=A\\nExec=evil\\r\\\\s\n"), "{entry}");
        assert_eq!(exec_of(&Shortcut { name, ..bg3() }), exec_of(&bg3()));
        let slug = "a\nExec=evil";
        let entry = desktop_entry(&Shortcut { slug, ..bg3() }, "x").unwrap();
        assert_eq!(entry.matches("\nExec=").count(), 1, "{entry}");
    }

    #[test]
    fn test_create_and_remove_touch_only_our_file() {
        let home = temp_dir("shortcut_files");
        let entry = home.join("applications/gog-nebula-a_b.desktop");
        let icon = home.join("gog-nebula/icons/a_b.png");
        let picture = DynamicImage::new_rgba8(8, 8);
        let ours = Shortcut {
            slug: "a b",
            ..bg3()
        };
        assert_eq!(create(&home, &ours, None).unwrap(), entry);
        let text = std::fs::read_to_string(&entry).unwrap();
        assert!(text.contains("\nIcon=applications-games\n"), "{text}");
        assert!(!icon.exists());
        create(&home, &ours, Some(&picture)).unwrap();
        let text = std::fs::read_to_string(&entry).unwrap();
        assert!(text.contains(&format!("\nIcon={}\n", icon.display())));
        assert_eq!(image::open(&icon).unwrap().dimensions(), (8, 8));

        // Its file has the same name.
        let other = Shortcut {
            slug: "a_b",
            ..bg3()
        };
        let taken = create(&home, &other, None);
        assert!(matches!(taken, Err(ShortcutError::NameTaken)));
        remove(&home, "a_b").unwrap();
        assert_eq!(std::fs::read_to_string(&entry).unwrap(), text);
        assert!(icon.exists());
        remove(&home, "a b").unwrap();
        assert!(!entry.exists() && !icon.exists());
        remove(&home, "a b").unwrap();

        std::fs::write(&entry, "[Desktop Entry]\nName=Mine\n").unwrap();
        let taken = create(&home, &ours, Some(&picture));
        assert!(matches!(taken, Err(ShortcutError::NameTaken)));
        assert!(!icon.exists());
        remove(&home, "a b").unwrap();
        assert!(entry.exists());
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_relative_config_dir_becomes_absolute() {
        let here = std::env::current_dir().unwrap();
        let of = |dir: &str| custom_dir(Path::new(dir), &here.join("default")).unwrap();
        assert_eq!(of("other"), Some(here.join("other")));
        assert_eq!(of("default"), None);
        assert_eq!(of("/other"), Some("/other".into()));
    }

    #[test]
    fn test_desktop_file_validates() {
        let home = temp_dir("shortcut_valid");
        for (slug, name) in [
            ("bg3", "Baldur's Gate 3"),
            ("-x", "A\nExec=evil"),
            ("a b$%", "100% \\ \"Ż\""),
        ] {
            let shortcut = Shortcut {
                slug,
                name,
                program: Path::new("/a b/100%/$x`y\"z\\w/gui"),
                config_dir: Some(Path::new("/c d")),
            };
            let file = create(&home, &shortcut, None).unwrap();
            let check = Command::new("desktop-file-validate").arg(file).output();
            let Ok(check) = check else {
                eprintln!("skipped: desktop-file-validate is not installed");
                break;
            };
            let said = String::from_utf8_lossy(&check.stdout);
            assert!(check.status.success(), "{slug}: {said}");
        }
        let _ = std::fs::remove_dir_all(&home);
    }
}
