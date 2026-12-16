# GoG-Nebula

A minimalist, fast, low-RAM native Linux GOG launcher written in Rust.

GoG-Nebula replaces the heavy Wine/QtWebEngine GOG Galaxy client with a lightweight native binary (~9 MB RAM, sub-second launch) that authenticates with your GOG account, serves the local `127.0.0.1:9977` Galaxy Communication Service protobuf handshake for `Galaxy64.dll` (enabling in-game friends lists and multiplayer lobbies in games like Baldur's Gate 3), and launches games directly via `umu-run` + `GE-Proton`.

## Features (Phase 1)

- **GOG OAuth2 authentication** with automatic token refresh and atomic `0600` credential storage (`~/.config/gog-nebula/auth.json`).
- **Native `127.0.0.1:9977` Galaxy Communication Service** implementing GOG's protobuf wire framing (`AuthInfo`, `StartGameSession`, `LibraryInfo`, and `Webbroker` topic subscriptions) with zero Wine `GalaxyCommunication.exe` dependency.
- **Direct Proton launch via `umu-run`** (bypasses broken third-party launchers such as Larian's launcher), with fail-fast online checks and an `--offline` mode for single-player.
- **Library-first workspace architecture**: UI-agnostic `nebula-core` crate + thin `nebula-cli` (`gog-nebula`) binary, designed for upcoming library/updater, Slint (`renderer-software`) GUI, and friend-invite features.

## Requirements

- Linux (`x86_64`)
- Rust toolchain (`cargo`, `rustc`) and `protoc` (Protocol Buffers compiler) to build
- `umu-run` and `GE-Proton` (e.g. via Lutris / Steam compatibility tools) to launch Windows games

## Build & Install

```bash
git clone git@github.com:Motherboard/GoG-Nebula.git
cd GoG-Nebula
cargo build --release
```

The compiled binary is at `target/release/gog-nebula`. To install it into `~/.cargo/bin`:

```bash
cargo install --path crates/nebula-cli
```

## Usage

```bash
# Sign in to your GOG account
gog-nebula login

# Check login status
gog-nebula status

# List configured games (auto-creates ~/.config/gog-nebula/config.toml on first run)
gog-nebula games

# Add a game
gog-nebula add \
  --slug bg3 \
  --name "Baldur's Gate 3" \
  --exe "/path/to/bin/bg3_dx11.exe" \
  --prefix "/path/to/prefix" \
  --gog-id 1456460669

# Launch a game with GOG multiplayer enabled (127.0.0.1:9977 active while game runs)
gog-nebula play bg3

# Launch offline (skips GOG auth and local 127.0.0.1:9977 server)
gog-nebula play bg3 --offline

# Run only the local Galaxy communication service
gog-nebula daemon --port 9977
```

## Configuration

Configuration is stored in `$XDG_CONFIG_HOME/gog-nebula/config.toml` (default `~/.config/gog-nebula/config.toml`):

```toml
[runner]
umu_path = "/home/user/.local/share/lutris/runtime/umu/umu-run"
proton_path = "GE-Proton"

[games.bg3]
name = "Baldur's Gate 3"
gog_id = "1456460669"
exe = "/path/to/Baldurs Gate 3/bin/bg3_dx11.exe"
prefix = "/path/to/prefix"
working_dir = "/path/to/Baldurs Gate 3/bin"
args = []
```

## Workspace Structure

- `crates/nebula-core` — Core library (`auth`, `config`, `comm`, `launcher`, and clean-room GOG protobuf definitions).
- `crates/nebula-cli` — Thin CLI frontend (`gog-nebula`).

## License

Licensed under the **GNU General Public License v3.0 or later** — see [LICENSE](LICENSE) for details.
