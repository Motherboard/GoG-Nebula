# GoG-Nebula

A minimalist, fast, low-RAM native Linux GOG launcher written in Rust.

GoG-Nebula replaces the heavy Wine/QtWebEngine GOG Galaxy client with a lightweight native binary (~9 MB RAM, sub-second launch) that authenticates with your GOG account, serves the local `127.0.0.1:9977` Galaxy Communication Service protobuf handshake for `Galaxy64.dll` (enabling in-game friends lists and multiplayer lobbies in games like Baldur's Gate 3), manages your GOG library, and natively installs/delta-updates games via GOG Content System v2.

## Features

- **Lightweight native desktop GUI (`gog-nebula-gui`)**: built with Slint's `renderer-software` (native Wayland & X11, zero OpenGL/Vulkan/WebView overhead), compact searchable Installed/Library sidebar, Friends tab (who is online, friend requests, adding and removing friends), joining friends' games from an invite or their status, inviting friends to your game, desktop notifications for invites and friend requests, lazy disk-cached cover banner for the selected game (`$XDG_CACHE_HOME/gog-nebula/covers/`), live download/update/verify progress & cancellation, auto-detecting Add Existing dialog, per-game Launch Options, shortcuts that put a game in your application menu, and Runner Settings.
- **GOG OAuth2 authentication** with automatic token refresh and atomic `0600` credential storage (`~/.config/gog-nebula/auth.json`).
- **Native `127.0.0.1:9977` Galaxy Communication Service** implementing GOG's protobuf wire framing (`AuthInfo`, `StartGameSession`, `LibraryInfo`, and `Webbroker` topic subscriptions) with zero Wine `GalaxyCommunication.exe` dependency.
- **Direct Proton & Linux-native launching**: launches Windows games directly via `umu-run` + `GE-Proton` (bypassing third-party launchers such as Larian's launcher) and Linux-native games directly, with fail-fast online checks and an `--offline` mode.
- **Owned GOG library & update detection**: syncs and caches your owned GOG games locally (`library_cache.json`) and detects available Generation 2 and Linux Gen 1 (MojoSetup) updates against local `nebula-install.json`, `goggame-*.info`, or Linux `gameinfo` metadata.
- **Native Rust GOG installer & delta updater**:
  - **Content System v2 (Windows & Gen 2 Linux)**: adaptive concurrency scaling (throughput-probing auto-scaling `2..=16` workers with AIMD backoff on `429`/`5xx`/timeouts, or manual `--concurrency <N>`), zlib chunk verification, resumable installs, `smallFilesContainer` support, chunk-level delta updates, GOG's own xdelta3 patches where they are smaller (GOG usually has them only from the previous version), and integrity verification (`verify`) — while preserving custom launch overrides and `playTasks` on update.
  - **Native Linux Gen 1 (MojoSetup `.sh`) fallback**: streams `.sh` installers with HTTP `Range` resume and checksum XML MD5 verification, extracts `data/noarch/` + `data/x86_64/` (`data/x86/` fallback) directly via pure-Rust ZIP (preserving Unix mode bits and symlinks without running interactive MojoSetup), prefers root `start.sh`, and supports `updates`, `update`, and MD5-based `verify`.

## Requirements

- Linux (`x86_64`)
- To build:
  - Rust toolchain (`cargo`, `rustc`) and `protoc` (Protocol Buffers compiler)
  - A C compiler (`gcc` or `clang`), for the bundled TLS library
  - `pkg-config` and the fontconfig development files, for the GUI's fonts: `pkg-config` and `libfontconfig1-dev` on Debian/Ubuntu; `pkgconf` and `fontconfig` on Arch/Manjaro
- `umu-run` 1.4 or newer, to launch Windows games: from your distribution's `umu-launcher` package, from [umu's releases](https://github.com/Open-Wine-Components/umu-launcher/releases) (packages for Debian, Ubuntu and Fedora), or from Lutris
- `tar`, to install `GE-Proton` from the window
- `notify-send` (optional), for desktop notifications: `libnotify-bin` on Debian/Ubuntu; `libnotify` on Arch/Manjaro

## Build & Install

```bash
git clone git@github.com:Motherboard/GoG-Nebula.git
cd GoG-Nebula
cargo build --release
```

The compiled binaries are at `target/release/gog-nebula` (CLI) and `target/release/gog-nebula-gui` (desktop GUI). To install them into `~/.cargo/bin`:

```bash
cargo install --path crates/nebula-cli
cargo install --path crates/nebula-gui
```

### Version

`gog-nebula --version` and `gog-nebula-gui --version` show the version and the commit the program was built from, such as `0.2.0 (416f474)`. The settings (the gear button) show it too. `modified` after the commit means that the source code had changes that were not committed. A build without Git, for example from a downloaded archive, shows only the version.

For a release, change `version` in `Cargo.toml` and run `cargo check`, which also updates `Cargo.lock`. Once that is on `main`, tag it with the version, such as `v0.2.0`. New features raise the second number, and releases with only fixes the third.

## Desktop GUI Usage

```bash
# Launch the native Slint desktop GUI (Wayland/X11, software renderer)
gog-nebula-gui

# Optional: use an isolated configuration directory
gog-nebula-gui --config-dir /path/to/config

# Play one game in a small window, without the main one
gog-nebula-gui play <slug>
```

### Application menu

To put Nebula itself in your desktop's application menu, run this once after you install it, and again if you move the program:

```bash
gog-nebula-gui add-to-menu
```

On Wayland, Nebula's window has its icon only after this. To remove the entry, delete `~/.local/share/applications/gog-nebula.desktop`.

### Shortcuts

**Create Shortcut**, on the page of an installed game, puts the game in your desktop's application menu. Starting it from there opens a small window that looks for an update first. It asks before it updates, with the size of the download, and you can play without the update or cancel it and play right away. If there is too little free disk space to download the update first, it can change the game's files directly instead. That can't be cancelled, so it asks for it separately. The window goes away when the game starts, and Nebula ends with the game.

The shortcut starts the `gog-nebula-gui` program that created it. After you move that program, press **Create Shortcut** again. Removing a game from Nebula in the window also removes its shortcut.

### Friends and game invites

While it runs, the window **shows you as online to your GOG friends** and notifies you of game invites and friend requests. The settings (the gear button) turn each of these off.

- **Join a friend:** an invite appears at the top of the window, and a friend whose game session is open has **Join Game** on their page in the Friends tab. If the game is not running, the button is **Launch & Join**, which starts the game with your friend's session. What a friend sends then becomes launch options of the game, so if it is more than a lobby's ID, the window shows you the options and asks before it starts the game. A Linux game started through GOG's `start.sh` may not get them, because the script can drop launch options; the game then opens without joining. While you play a game started from the window or a shortcut, a new invite also appears over it for 20 seconds, if desktop notifications are on and the desktop is one of those named below. An invite stays for 15 minutes or until you dismiss it, so if a game was not ready for it, click **Join Game** again at its main menu. The game must be installed and configured in GoG-Nebula.
- **Invite a friend:** start the game online from the window, open a multiplayer lobby and click the game's own invite button. Your friends then appear over the game, next to the mouse, each with an **Invite** button. This needs a Wayland desktop with the layer shell, such as KDE Plasma, Sway or Hyprland; on others, such as GNOME and X11 desktops, the window's Friends tab opens instead, with **Invite to Game** on each friend's page. Only the game can say which lobby is yours, so nobody can be invited until you have clicked invite in the game. Games started from a shortcut can invite as well, but only where your friends can appear over the game. Games started with `gog-nebula play` cannot invite.

## CLI Usage

```bash
# Sign in to your GOG account
gog-nebula login

# Check login status
gog-nebula status

# Browse your owned GOG library (cached locally; --refresh syncs from GOG)
gog-nebula library --refresh
gog-nebula library --search "Baldur"
gog-nebula library --installed

# Check for available updates
gog-nebula updates
gog-nebula updates bg3

# See your GOG friends and what they are playing, and handle friend requests
gog-nebula friends list [--online]
gog-nebula friends requests
gog-nebula friends accept <username>
gog-nebula friends decline <username>
gog-nebula friends search <username>
gog-nebula friends add <username>
gog-nebula friends remove <username>

# Install an owned GOG game natively (Windows via GE-Proton by default, or --os linux)
gog-nebula install <id-or-slug> [--os windows|linux] [--lang en-US] [--dir /path/to/game] [--no-dlcs] [--concurrency <N>]

# Installing over another version downloads everything first, so that the game stays playable if that fails.
# If there is no room for that: changes the game's files directly (cannot be cancelled)
gog-nebula install <id-or-slug> --in-place

# Delta-update an installed game (preserves installed language, DLC preference, custom exe/args/playTasks & untracked mods/saves)
gog-nebula update bg3 [--lang en-US] [--no-dlcs | --with-dlcs] [--concurrency <N>]

# The same if there is no room to download the update first: changes the game's files directly (cannot be cancelled)
gog-nebula update bg3 --in-place

# Verify and repair an installed game against its currently installed build
gog-nebula verify bg3 [--concurrency <N>]

# List configured games (auto-creates ~/.config/gog-nebula/config.toml on first run)
gog-nebula games

# Add an already-installed GOG game you own (auto-detects name, slug, gog_id, install_dir, exe, and Wine prefix)
gog-nebula add --dir "/path/to/prefix/drive_c/.../Baldurs Gate 3" [--slug bg3]
gog-nebula add --exe "/path/to/prefix/drive_c/.../Baldurs Gate 3/bin/bg3_dx11.exe" [--slug bg3]

# Or override detected fields explicitly (the game must still have GOG metadata; an
# executable outside --dir is fine if it has no GOG metadata of its own, e.g. a wrapper script)
gog-nebula add \
  --dir "/path/to/prefix/drive_c/.../Baldurs Gate 3" \
  --slug bg3 \
  --name "Baldur's Gate 3" \
  --exe "/path/to/bin/bg3_dx11.exe" \
  --prefix "/path/to/prefix"

# Launch a game with GOG multiplayer enabled (127.0.0.1:9977 active while game runs)
gog-nebula play bg3

# Launch offline (skips GOG auth and local 127.0.0.1:9977 server)
gog-nebula play bg3 --offline

# Run the local Galaxy communication service without starting a game
gog-nebula daemon --port 9977

# By default, both show you as online to your GOG friends while they run, pass GOG's live
# events to the game and notify you of game invites and friend requests. --no-social turns
# all of that off; [social] in config.toml turns off only the online status or the
# notifications. A change to desktop_notifications applies from the next start
gog-nebula play bg3 --no-social
gog-nebula daemon --no-social
```

### Auto-Detection & Ownership

When you run `gog-nebula add --dir <game-dir>` or `gog-nebula add --exe <game-exe>`, GoG-Nebula scans the game directory (walking up from `--exe` when needed) for `nebula-install.json`, `goggame-<id>.info` (selecting the base `rootGameId` rather than DLC `.info` files), or Linux `gameinfo` (`start.sh`) and inspects any enclosing `drive_c` path to auto-detect `gog_id`, `name`, `slug`, `install_dir`, `os`, primary `exe`, and Wine `prefix`. Explicit flags (`--name`, `--slug`, `--exe`, `--os`, `--prefix`, `--working-dir`, `--arg`) override detected values; the GOG ID and the install folder always come from the detected game (`--dir` when given).

Only GOG games you own can be added. If no GOG metadata is found in `--dir` (or near `--exe` when no `--dir` is given), `add` fails with "This isn't a GOG game". With `--dir`, `--exe` may be a wrapper script anywhere as long as it has no GOG metadata of its own; an executable that has its own GOG metadata must belong to the same game as `--dir`, or `add` refuses ("… belongs to a different game than …"). The GOG ID always comes from the metadata, so `add` has no `--gog-id` flag. Re-running `add` for a slug already in `config.toml` updates that entry and keeps the settings you don't pass, but only for the same game: if the slug belongs to a different game, `add` refuses and asks for a different `--slug`. The game must also be in your library: sign in (`gog-nebula login`) and sync it (`gog-nebula library --refresh`) first; ownership is checked against that local cache, offline. The GUI's Add Existing dialog follows the same rules. Games already in `config.toml` keep working. `gog_id` is optional for `gog-nebula play`, but required for `updates`, `update`, `verify`, and `library --installed`. Games installed via `gog-nebula install` have `gog_id` populated automatically.

## Configuration

Configuration is stored in `$XDG_CONFIG_HOME/gog-nebula/config.toml` (default `~/.config/gog-nebula/config.toml`):

```toml
[runner]
umu_path = "umu-run"          # the installed one: from PATH, or else the one that Lutris has. Or the path of a certain one
proton_path = "GE-Proton"     # the newest one; the window installs one with your first Windows game, plays with the newest installed one and offers newer releases. Or a certain one, by the name of its folder, such as "GE-Proton11-16-x86_64"
install_root = "/home/user/Games/gog"
use_wayland = false           # true sets PROTON_ENABLE_WAYLAND=1, false leaves it to Proton; a game can set its own `use_wayland`. Has no effect on X11
performance_mode = true       # ask the system for its performance power profile while a game runs (needs power-profiles-daemon); false leaves the profile alone

[social]
appear_online = true          # show you as online to GOG friends while the GUI, `play` or `daemon` runs
desktop_notifications = true

[network]                     # read when Nebula starts
prefer_ipv4 = true            # false: let the operating system choose between IPv4 and IPv6
ipv4_timeout_ms = 1000        # how long IPv4 may take to connect before IPv6 goes first (100-5000)

[games.bg3]
name = "Baldur's Gate 3"
gog_id = "1456460669"
os = "windows"
exe = "/path/to/Baldurs Gate 3/bin/bg3_dx11.exe"
prefix = "/path/to/prefix"
working_dir = "/path/to/Baldurs Gate 3/bin"
args = []
```

## Workspace Structure

- `crates/nebula-core` — UI-agnostic core library (`auth`, `config`, `comm`, `launcher`, `manifest`, `library`, `downloader`, `social` for friends and invites, `pusher` for live events, and clean-room GOG protobuf definitions).
- `crates/nebula-cli` — Thin headless CLI frontend (`gog-nebula`, zero GUI dependencies).
- `crates/nebula-gui` — Lightweight native Slint desktop GUI (`gog-nebula-gui`, `renderer-software`).
- `crates/nebula-version` — The version both programs show, with the commit they were built from.

## License

Licensed under the **GNU General Public License v3.0 or later** — see [LICENSE](LICENSE) for details.
