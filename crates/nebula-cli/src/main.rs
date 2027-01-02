mod friends;
mod social_session;

use std::cell::Cell;
use std::collections::HashSet;
use std::future::Future;
use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use nebula_core::auth::{
    authorization_url, current_unix_secs, extract_auth_code, load_tokens, save_tokens_atomic,
    AuthClient,
};
use nebula_core::comm::CommServer;
use nebula_core::config::{
    auth_file_path, config_file_path, default_config_dir, library_cache_path, load_network_config,
    load_social_config, AppConfig, GameConfig, GameOs,
};
use nebula_core::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, DownloadPhase,
    DownloadProgress, UpdateOptions,
};
use nebula_core::error::NebulaError;
use nebula_core::http::configure_network;
use nebula_core::launcher::LaunchOptions;
use nebula_core::library::{
    load_library_cache, save_library_cache_atomic, LibraryClient, UpdateCheckStatus,
};
use nebula_core::manifest::{detect_wine_prefix, require_addable_gog_game, slugify_game_name};
use social_session::{play, serve, SessionDeps};
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliOs {
    Windows,
    Linux,
}

impl From<CliOs> for GameOs {
    fn from(value: CliOs) -> Self {
        match value {
            CliOs::Windows => GameOs::Windows,
            CliOs::Linux => GameOs::Linux,
        }
    }
}

#[derive(Parser)]
#[command(
    name = "gog-nebula",
    version = nebula_version::VERSION,
    about = "Minimalist native Linux GOG launcher with local Galaxy communication service"
)]
struct Cli {
    /// Override configuration directory (defaults to $XDG_CONFIG_HOME/gog-nebula)
    #[arg(long, global = true)]
    config_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Args, Clone, Default)]
struct AddArgs {
    /// Game slug in config.toml (auto-derived from game name if omitted)
    #[arg(long)]
    slug: Option<String>,
    /// Display name (auto-detected from goggame-*.info if omitted)
    #[arg(long)]
    name: Option<String>,
    /// Path to the game executable (auto-detected from --dir if omitted)
    #[arg(long, required_unless_present = "dir")]
    exe: Option<PathBuf>,
    /// Game install directory (auto-detects exe, gog_id, name, and prefix)
    #[arg(long, required_unless_present = "exe")]
    dir: Option<PathBuf>,
    /// Wine/Proton prefix directory (auto-detected from drive_c path for Windows games)
    #[arg(long)]
    prefix: Option<PathBuf>,
    /// Target OS (auto-detected from metadata or executable if omitted)
    #[arg(long, value_enum)]
    os: Option<CliOs>,
    /// Optional working directory when launching the game
    #[arg(long)]
    working_dir: Option<PathBuf>,
    /// Extra command-line arguments passed to the executable (repeatable)
    #[arg(long = "arg")]
    args: Vec<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Authenticate with your GOG account via OAuth2
    Login {
        /// Redirect URL or authorization code (prompts interactively if omitted)
        #[arg(long)]
        code: Option<String>,
    },
    /// Show GOG login status and configuration path
    Status,
    /// List configured games
    Games,
    /// Add or update a GOG game you own in config.toml (GOG metadata, including the GOG ID, is detected from --dir or --exe)
    Add(AddArgs),
    /// Launch a configured game (with local 127.0.0.1:9977 Galaxy service unless --offline)
    Play {
        /// Game slug from config.toml (e.g. `bg3`)
        game: String,
        /// Skip GOG auth and local 127.0.0.1:9977 server for offline single-player
        #[arg(long)]
        offline: bool,
        /// Do not use GOG friends services: no online status, live events or notifications from Nebula
        #[arg(long)]
        no_social: bool,
    },
    /// Run the standalone local Galaxy communication service
    Daemon {
        /// Local TCP port to listen on
        #[arg(long, default_value_t = 9977)]
        port: u16,
        /// Do not use GOG friends services: no online status, live events or notifications from Nebula
        #[arg(long)]
        no_social: bool,
    },
    /// List owned GOG games (cached locally; pass --refresh to sync from GOG)
    Library {
        /// Force a fresh sync from your GOG account
        #[arg(long)]
        refresh: bool,
        /// Filter games by title, slug, or GOG product ID
        #[arg(long)]
        search: Option<String>,
        /// Show only games that are configured/installed locally
        #[arg(long)]
        installed: bool,
    },
    /// Manage GOG friends and friend requests
    Friends {
        #[command(subcommand)]
        command: friends::FriendsCommand,
    },
    /// Check for available updates for one or all configured GOG games
    Updates {
        /// Optional game slug (checks all configured games with a gog_id if omitted)
        game: Option<String>,
    },
    /// Download and install an owned GOG game via Content System v2
    Install {
        /// GOG product ID or slug (from `gog-nebula library`)
        game: String,
        /// Target OS build (defaults to windows via GE-Proton)
        #[arg(long, value_enum, default_value_t = CliOs::Windows)]
        os: CliOs,
        /// Game language code (e.g. en-US)
        #[arg(long, default_value = "en-US")]
        lang: String,
        /// Override per-game container/prefix root directory
        #[arg(long)]
        dir: Option<PathBuf>,
        /// Install base game only without owned DLCs
        #[arg(long)]
        no_dlcs: bool,
        /// Fixed concurrent chunk worker count (defaults to adaptive 2..=16 auto-scaling)
        #[arg(long)]
        concurrency: Option<usize>,
        /// If another version is installed and there is no room to download this one first, change
        /// the game's files directly. This can't be cancelled, and the game can't be played until
        /// the installation is finished
        #[arg(long)]
        in_place: bool,
    },
    /// Delta-update an installed GOG game to the latest Gen 2 build
    Update {
        /// Game slug from config.toml (e.g. `bg3`)
        game: String,
        /// Override game language code (defaults to installed language or en-US)
        #[arg(long)]
        lang: Option<String>,
        /// Update base game only without owned DLCs (overrides stored preference)
        #[arg(long, conflicts_with = "with_dlcs")]
        no_dlcs: bool,
        /// Include owned DLCs during update (overrides stored preference)
        #[arg(long, conflicts_with = "no_dlcs")]
        with_dlcs: bool,
        /// Fixed concurrent chunk worker count (defaults to adaptive 2..=16 auto-scaling)
        #[arg(long)]
        concurrency: Option<usize>,
        /// If there is no room to download the update first, change the game's files directly.
        /// This can't be cancelled, and the game can't be played until the update is finished
        #[arg(long)]
        in_place: bool,
    },
    /// Verify and repair an installed game against its currently installed build_id
    Verify {
        /// Game slug from config.toml (e.g. `bg3`)
        game: String,
        /// Fixed concurrent chunk worker count (defaults to adaptive 2..=16 auto-scaling)
        #[arg(long)]
        concurrency: Option<usize>,
    },
}

fn main() -> ExitCode {
    init_tracing();
    let cli = Cli::parse();
    let config_dir = cli.config_dir.clone().unwrap_or_else(default_config_dir);
    match load_network_config(&config_file_path(&config_dir)) {
        Ok(settings) => configure_network(settings),
        Err(e) => warn!("cannot read the [network] settings, using the defaults: {e}"),
    }

    let runtime = if uses_current_thread_runtime(&cli.command) {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    }
    .enable_all()
    .build();
    let runtime = match runtime {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: failed to start async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let writes_files = Cell::new(false);
    let code = match runtime.block_on(run(cli, &writes_files)) {
        Ok(code) => ExitCode::from(code.clamp(0, 255) as u8),
        Err(e) => {
            let hint = cli_error_hint(&e).unwrap_or_default();
            print_error(&format!("error: {e}{hint}"));
            ExitCode::FAILURE
        }
    };
    shut_down(runtime, writes_files.get());
    code
}

/// Unlike `eprintln!`, this does not panic when the terminal is closed.
fn print_error(message: &str) {
    let _ = writeln!(io::stderr(), "{message}");
}

/// A command that began to change a game's files finishes writing them. Any other
/// has saved everything by now, and may be stuck looking up a host name, so it
/// does not wait long.
fn shut_down(runtime: Runtime, writes_files: bool) {
    if !writes_files {
        runtime.shutdown_timeout(Duration::from_secs(1));
    }
}

/// Long-lived commands (`play`, `daemon`) stay resident for the whole game
/// session but only run the light, I/O-bound Galaxy comm server, so one thread
/// is enough. Everything else keeps the multi-thread runtime so parallel
/// downloads and hashing are not serialized.
fn uses_current_thread_runtime(command: &Commands) -> bool {
    matches!(command, Commands::Play { .. } | Commands::Daemon { .. })
}

/// Whether the command connects to GOG friends services.
fn uses_social(command: &Commands) -> bool {
    match command {
        Commands::Play {
            offline, no_social, ..
        } => !offline && !no_social,
        Commands::Daemon { no_social, .. } => !no_social,
        _ => false,
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .with_target(false)
        // It would report them on stderr, and panic once the terminal is closed.
        .log_internal_errors(false)
        .try_init();
}

/// Sets `writes_files` before the files of a game are changed.
async fn run(cli: Cli, writes_files: &Cell<bool>) -> Result<i32, NebulaError> {
    let config_dir = cli.config_dir.unwrap_or_else(default_config_dir);
    let cfg_path = config_file_path(&config_dir);
    let auth_path = auth_file_path(&config_dir);
    let cache_path = library_cache_path(&config_dir);

    let social = uses_social(&cli.command);
    // One for the whole command: a Ctrl+C between two steps is not missed.
    let mut shutdown = pin!(async {
        tokio::select! {
            () = shutdown_signal() => {}
            () = terminal_closed() => {}
        }
    });
    match cli.command {
        Commands::Login { code } => {
            let raw_input = match code {
                Some(c) => c,
                None => {
                    println!("Open this URL in your browser and sign in to GOG:");
                    println!("  {}\n", authorization_url());
                    print!("Paste the redirected URL (or authorization code): ");
                    io::stdout().flush()?;
                    let mut line = String::new();
                    io::stdin().read_line(&mut line)?;
                    line
                }
            };

            let auth_code = extract_auth_code(&raw_input)?;
            let client = AuthClient::new()?;
            let tokens = client.exchange_code(&auth_code).await?;
            save_tokens_atomic(&auth_path, &tokens)?;
            println!(
                "Logged in as {} (user_id: {})",
                tokens.username, tokens.user_id
            );
            println!("Saved credentials to {}", auth_path.display());
            Ok(0)
        }
        Commands::Status => {
            println!("Config dir: {}", config_dir.display());
            match load_tokens(&auth_path) {
                Ok(tokens) => {
                    let now = current_unix_secs();
                    let validity = if tokens.is_expired_or_near(now) {
                        "expired/near-expiry (will auto-refresh on launch)"
                    } else {
                        "valid"
                    };
                    println!(
                        "Account:    {} (user_id: {})",
                        tokens.username, tokens.user_id
                    );
                    println!("Token:      {validity}");
                }
                Err(NebulaError::NotLoggedIn) => {
                    println!("Status:     Not logged in (run `gog-nebula login`)");
                }
                Err(e) => return Err(e),
            }
            Ok(0)
        }
        Commands::Games => {
            let cfg = AppConfig::load_or_init(&cfg_path)?;
            if cfg.games.is_empty() {
                println!("No games configured in {}", cfg_path.display());
            } else {
                for (slug, game) in &cfg.games {
                    println!("{slug}\t{} ({})", game.name, game.os.as_gog_os());
                    println!("  exe:    {}", game.exe.display());
                    if game.os == GameOs::Windows {
                        println!("  prefix: {}", game.prefix.display());
                    }
                }
            }
            Ok(0)
        }
        Commands::Add(add_args) => {
            // Validate paths and resolve metadata before acquiring the config
            // lock so invalid inputs on a fresh config dir never create files.
            let preview = resolve_add_args(&config_dir, add_args.clone(), || {
                if cfg_path.exists() {
                    AppConfig::load_or_init(&cfg_path)
                } else {
                    Ok(AppConfig::default_for_host())
                }
            });
            let (_, preview_slug, preview_game) = preview?;
            let mut probe = AppConfig::default_for_host();
            probe.add_game(preview_slug.clone(), preview_game);
            probe.validate_game(&preview_slug)?;

            let (_, (resolved_slug, resolved_name, resolved_os, resolved_gog_id)) =
                AppConfig::update_locked(&cfg_path, |cfg| {
                    let (_, slug, game) =
                        resolve_add_args(&config_dir, add_args, || Ok(cfg.clone()))?;
                    let name = game.name.clone();
                    let os = game.os;
                    let gog_id = game.gog_id.clone();
                    cfg.add_game(slug.clone(), game);
                    cfg.validate_game(&slug)?;
                    Ok((slug, name, os, gog_id))
                })?;
            // The ownership check guarantees a GOG ID.
            println!(
                "Saved game `{resolved_slug}` ({resolved_name}, {}, gog_id: {}) to {}",
                resolved_os.as_gog_os(),
                resolved_gog_id.unwrap_or_default(),
                cfg_path.display()
            );
            Ok(0)
        }
        Commands::Play { game, offline, .. } => {
            let cfg = AppConfig::load_or_init(&cfg_path)?;
            let client = AuthClient::new()?;
            let options = LaunchOptions {
                offline,
                ..LaunchOptions::default()
            };
            let deps = if social {
                let config = Ok(cfg.social);
                Some(SessionDeps::new(&client, &auth_path, &cfg_path, config)?)
            } else {
                None
            };
            let (stop, closed) = (shutdown_signal(), terminal_closed());
            play(
                &cfg, &game, &client, &auth_path, options, deps, stop, closed,
            )
            .await
        }
        Commands::Daemon { port, .. } => {
            let client = AuthClient::new()?;
            let work = client.ensure_fresh_tokens(&auth_path);
            let tokens = until_stopped(&client, shutdown.as_mut(), work).await?;
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            let server =
                CommServer::bind(addr, client.clone(), tokens, Some(auth_path.clone())).await?;
            info!(
                addr = %server.local_addr(),
                "gog-nebula daemon ready (press Ctrl+C to stop)"
            );
            let deps = if social {
                let path = cfg_path.clone();
                let config = tokio::task::spawn_blocking(move || load_social_config(&path)).await;
                let config = config.unwrap_or_else(|e| Err(io::Error::other(e).into()));
                Some(SessionDeps::new(&client, &auth_path, &cfg_path, config)?)
            } else {
                None
            };
            serve(server, &client, deps, shutdown).await?;
            Ok(0)
        }
        Commands::Library {
            refresh,
            search,
            installed,
        } => {
            let client = AuthClient::new()?;
            let search = search.as_deref();
            let work = library(&config_dir, &client, refresh, search, installed);
            until_stopped(&client, shutdown, work).await
        }
        Commands::Friends { command } => {
            let client = AuthClient::new()?;
            let work = friends::run(command, &config_dir, &client);
            until_stopped(&client, shutdown, work).await
        }
        Commands::Updates { game } => {
            let client = AuthClient::new()?;
            let work = updates(&config_dir, &client, game);
            until_stopped(&client, shutdown, work).await
        }
        Commands::Install {
            game,
            os,
            lang,
            dir,
            no_dlcs,
            concurrency,
            in_place,
        } => {
            let mut ctx =
                download_context(&cfg_path, &auth_path, &cache_path, shutdown.as_mut()).await?;
            writes_files.set(true);
            let options = DownloadOptions {
                lang,
                include_dlcs: !no_dlcs,
                concurrency: concurrency_mode(concurrency),
                os: os.into(),
                in_place,
            };

            let res = install_game(
                &mut ctx.cfg,
                &cfg_path,
                &ctx.lib_client,
                &ctx.cache,
                &ctx.tokens,
                Some((&ctx.auth_client, Some(auth_path.as_path()))),
                &game,
                dir.as_deref(),
                options,
                Some(ctx.progress_tx),
                shutdown,
            )
            .await;
            let _ = ctx.printer.await;
            finish_auth_shutdown(&ctx.auth_client).await;
            let summary = res?;

            println!(
                "Installed `{}` ({}, build {}) into {}",
                summary.slug,
                summary.version_name,
                summary.build_id,
                summary.install_dir.display()
            );
            println!(
                "  exe: {} (downloaded {}, reused {})",
                summary.exe.display(),
                format_bytes(summary.bytes_downloaded),
                format_bytes(summary.bytes_reused)
            );
            Ok(0)
        }
        Commands::Update {
            game,
            lang,
            no_dlcs,
            with_dlcs,
            concurrency,
            in_place,
        } => {
            let ctx =
                download_context(&cfg_path, &auth_path, &cache_path, shutdown.as_mut()).await?;
            writes_files.set(true);
            let owned_ids = ctx.cache.owned_id_set();
            let include_dlcs = if no_dlcs {
                Some(false)
            } else if with_dlcs {
                Some(true)
            } else {
                None
            };
            let options = UpdateOptions {
                lang,
                include_dlcs,
                concurrency: concurrency_mode(concurrency),
                in_place,
            };

            let res = update_game(
                &ctx.cfg,
                &game,
                &ctx.lib_client,
                &owned_ids,
                &ctx.tokens,
                Some((&ctx.auth_client, Some(auth_path.as_path()))),
                options,
                Some(ctx.progress_tx),
                shutdown,
            )
            .await;
            let _ = ctx.printer.await;
            finish_auth_shutdown(&ctx.auth_client).await;
            let summary = res?;

            println!(
                "Updated `{}` to build {} ({}) — downloaded {}, reused {}, removed {} obsolete files",
                summary.slug,
                summary.build_id,
                summary.version_name,
                format_bytes(summary.bytes_downloaded),
                format_bytes(summary.bytes_reused),
                summary.files_removed
            );
            Ok(0)
        }
        Commands::Verify { game, concurrency } => {
            let ctx =
                download_context(&cfg_path, &auth_path, &cache_path, shutdown.as_mut()).await?;
            writes_files.set(true);
            let owned_ids = ctx.cache.owned_id_set();

            let res = verify_game(
                &ctx.cfg,
                &game,
                &ctx.lib_client,
                &owned_ids,
                &ctx.tokens,
                Some((&ctx.auth_client, Some(auth_path.as_path()))),
                concurrency_mode(concurrency),
                Some(ctx.progress_tx),
                shutdown,
            )
            .await;
            let _ = ctx.printer.await;
            finish_auth_shutdown(&ctx.auth_client).await;
            let summary = res?;

            println!(
                "Verified `{}` (build {}) — repaired {}, verified {}",
                summary.slug,
                summary.build_id,
                format_bytes(summary.bytes_downloaded),
                format_bytes(summary.bytes_reused)
            );
            Ok(0)
        }
    }
}

/// Runs `work` until `shutdown`. A sign-in being renewed at that moment is still
/// saved: GOG may have replaced the saved one already.
async fn until_stopped<T>(
    client: &AuthClient,
    shutdown: impl Future<Output = ()>,
    work: impl Future<Output = Result<T, NebulaError>>,
) -> Result<T, NebulaError> {
    tokio::select! {
        result = work => result,
        () = shutdown => {
            finish_auth_shutdown(client).await;
            Err(NebulaError::Cancelled)
        }
    }
}

async fn library(
    config_dir: &Path,
    auth_client: &AuthClient,
    refresh: bool,
    search: Option<&str>,
    installed: bool,
) -> Result<i32, NebulaError> {
    let cfg = AppConfig::load_or_init(&config_file_path(config_dir))?;
    let cache = load_or_sync_library(
        auth_client,
        &auth_file_path(config_dir),
        &library_cache_path(config_dir),
        refresh,
    )
    .await?;

    let installed_ids: HashSet<String> = cfg
        .games
        .values()
        .filter_map(|g| g.gog_id.clone())
        .collect();

    let matched = match search {
        Some(q) => cache.search(q),
        None => cache.games.iter().collect(),
    };

    let mut shown = 0usize;
    for g in matched {
        let is_inst = installed_ids.contains(&g.id.to_string());
        if installed && !is_inst {
            continue;
        }
        let mut os_tags = Vec::new();
        if g.works_on.windows {
            os_tags.push("win");
        }
        if g.works_on.linux {
            os_tags.push("linux");
        }
        let os_label = os_tags.join("/");
        let marker = if is_inst { " [installed]" } else { "" };
        println!(
            "{}\t{}\t{}\t[{}]{}",
            g.id, g.slug, g.title, os_label, marker
        );
        shown += 1;
    }
    if shown == 0 {
        println!("No matching games found.");
    }
    Ok(0)
}

async fn updates(
    config_dir: &Path,
    auth_client: &AuthClient,
    game: Option<String>,
) -> Result<i32, NebulaError> {
    let cfg = AppConfig::load_or_init(&config_file_path(config_dir))?;
    let lib_client = LibraryClient::new()?;
    let slugs: Vec<String> = match game {
        Some(s) => {
            let _ = cfg.get_game(&s)?;
            vec![s]
        }
        None => cfg
            .games
            .iter()
            .filter(|(_, g)| g.gog_id.is_some())
            .map(|(s, _)| s.clone())
            .collect(),
    };

    if slugs.is_empty() {
        println!("No configured games with a `gog_id` to check.");
        return Ok(0);
    }

    let auth_path = &auth_file_path(config_dir);
    let mut linux_token_cache: Option<Option<String>> = None;
    let mut had_error = false;
    for slug in slugs {
        let g = cfg.get_game(&slug)?;
        let token_slot = &mut linux_token_cache;
        match lib_client
            .check_update_with_token_provider(g, || async move {
                if let Some(cached) = token_slot.as_ref() {
                    return cached.clone();
                }
                let fetched = auth_client
                    .ensure_fresh_tokens(auth_path)
                    .await
                    .ok()
                    .map(|t| t.access_token);
                *token_slot = Some(fetched.clone());
                fetched
            })
            .await
        {
            Ok(UpdateCheckStatus::UpToDate {
                build_id,
                version_name,
            }) => {
                println!("{slug}\tup to date (build {build_id}, {version_name})");
            }
            Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id,
                latest_build_id,
                latest_version_name,
            }) => {
                println!(
                "{slug}\tUPDATE AVAILABLE: {installed_build_id} -> {latest_build_id} ({latest_version_name})"
            );
            }
            Ok(UpdateCheckStatus::UnknownLocalBuild {
                latest_build_id,
                latest_version_name,
            }) => {
                println!(
                "{slug}\tunknown local build (latest: {latest_build_id}, {latest_version_name})"
            );
            }
            Err(e) => {
                eprintln!(
                    "{slug}\tupdate check failed: {e}{}",
                    cli_error_hint(&e).unwrap_or_default()
                );
                had_error = true;
            }
        }
    }
    Ok(if had_error { 1 } else { 0 })
}

/// Prevent new refreshes and wait up to the auth HTTP timeout for any already
/// in-flight shielded token refresh to persist its rotated token before exit.
async fn finish_auth_shutdown(client: &AuthClient) {
    client
        .shutdown_and_wait(AuthClient::SHUTDOWN_WAIT_TIMEOUT)
        .await;
}

struct DownloadContext {
    cfg: AppConfig,
    auth_client: AuthClient,
    tokens: nebula_core::auth::AuthTokens,
    lib_client: LibraryClient,
    cache: nebula_core::library::LibraryCache,
    progress_tx: watch::Sender<DownloadProgress>,
    printer: tokio::task::JoinHandle<()>,
}

async fn download_context(
    cfg_path: &std::path::Path,
    auth_path: &std::path::Path,
    cache_path: &std::path::Path,
    shutdown: impl Future<Output = ()>,
) -> Result<DownloadContext, NebulaError> {
    let cfg = AppConfig::load_or_init(cfg_path)?;
    let auth_client = AuthClient::new()?;
    let work = async {
        let tokens = auth_client.ensure_fresh_tokens(auth_path).await?;
        let cache = load_or_sync_library(&auth_client, auth_path, cache_path, false).await?;
        Ok((tokens, cache))
    };
    let (tokens, cache) = until_stopped(&auth_client, shutdown, work).await?;
    let lib_client = LibraryClient::new()?;
    let (progress_tx, rx) = watch::channel(DownloadProgress::default());
    let printer = spawn_progress_printer(rx);
    Ok(DownloadContext {
        cfg,
        auth_client,
        tokens,
        lib_client,
        cache,
        progress_tx,
        printer,
    })
}

fn concurrency_mode(concurrency: Option<usize>) -> ConcurrencyMode {
    concurrency.map(ConcurrencyMode::Fixed).unwrap_or_default()
}

/// How to fix an ownership refusal from `add`, appended to its message.
/// The CLI command that fixes an error. Core error text names none, because
/// the GUI shows it too.
fn cli_error_hint(e: &NebulaError) -> Option<String> {
    Some(match e {
        NebulaError::NotLoggedIn
        | NebulaError::CorruptAuthFile { .. }
        | NebulaError::SocialHttp { status: 401 } => {
            " — run `gog-nebula login`".into()
        }
        // GOG no longer accepts the saved sign-in.
        NebulaError::AuthHttp {
            status: 400,
            message,
        } if message == "invalid_grant" => " — run `gog-nebula login`".into(),
        NebulaError::InstallDirNotFound { slug, .. } => format!(
            " — run `gog-nebula add --slug {slug} --dir <game folder>` or set `install_dir` in config.toml"
        ),
        NebulaError::LibraryNotSynced => {
            ": run `gog-nebula login`, then `gog-nebula library --refresh`.".into()
        }
        NebulaError::NotOwned { .. } => {
            ". If you bought it recently, run `gog-nebula library --refresh` and try again.".into()
        }
        NebulaError::UpdateUnfinished { slug, .. } => {
            format!(" — run `gog-nebula update {slug}`")
        }
        NebulaError::NoRoomToDownloadFirst {
            download,
            available,
        } => format!(
            ". It is about {}, and {} are free. Run the command again with `--in-place` to change the game's files directly. This can't be cancelled, and the game can't be played until it is finished.",
            format_bytes(*download),
            format_bytes(*available)
        ),
        _ => return None,
    })
}

fn resolve_add_args(
    config_dir: &Path,
    add_args: AddArgs,
    load_cfg: impl FnOnce() -> Result<AppConfig, NebulaError>,
) -> Result<(AppConfig, String, GameConfig), NebulaError> {
    let AddArgs {
        slug,
        name,
        exe,
        dir,
        prefix,
        os,
        working_dir,
        args,
    } = add_args;

    if let Some(ref d) = dir {
        if !d.is_dir() {
            return Err(NebulaError::InvalidPath {
                field: "dir",
                path: d.clone(),
            });
        }
    }

    // GOG games owned by the signed-in account only: GOG metadata in --dir (or
    // next to --exe), and its game in this account's synced library.
    let detected = require_addable_gog_game(config_dir, dir.as_deref(), exe.as_deref())?;

    let exe_was_explicit = exe.is_some();
    // Store paths given on the command line as absolute: `play` may run from any cwd
    let prefix = prefix.map(absolutize);
    let working_dir = working_dir.map(absolutize);
    let resolved_exe = match exe {
        Some(e) => absolutize(e),
        None => detected.primary_exe.clone().ok_or_else(|| {
            NebulaError::Config(
                "could not auto-detect primary executable from --dir; pass --exe explicitly".into(),
            )
        })?,
    };

    let cfg = load_cfg()?;
    let existing_by_slug = slug.as_ref().and_then(|s| cfg.games.get(s).cloned());

    let resolved_name = name
        .or_else(|| existing_by_slug.as_ref().map(|g| g.name.clone()))
        .or_else(|| detected.name.clone())
        .ok_or_else(|| {
            NebulaError::Config("--name is required: the game's GOG metadata has no name".into())
        })?;

    let resolved_slug = match slug {
        Some(s) => s,
        None => {
            let s = slugify_game_name(&resolved_name);
            if s.is_empty() {
                return Err(NebulaError::Config(
                    "could not derive slug from game name; pass --slug explicitly".into(),
                ));
            }
            s
        }
    };
    let existing = existing_by_slug.or_else(|| cfg.games.get(&resolved_slug).cloned());
    // Settings carried over from the entry (OS, prefix, args…) belong to its
    // game: refuse to save another game under the slug. A legacy entry without
    // a GOG ID may still be updated.
    if let Some(stored) = existing.as_ref().and_then(|g| g.gog_id.as_deref()) {
        if detected.gog_id.as_deref() != Some(stored) {
            return Err(NebulaError::Config(format!(
                "`{resolved_slug}` is another game in config.toml; pass a different --slug"
            )));
        }
    }

    let detected_prefix =
        detect_wine_prefix(&resolved_exe).or_else(|| dir.as_deref().and_then(detect_wine_prefix));

    let resolved_os = os
        .map(GameOs::from)
        .or_else(|| existing.as_ref().map(|g| g.os))
        .or(detected.os)
        .unwrap_or_else(|| {
            let looks_windows = prefix.is_some()
                || detected_prefix.is_some()
                || resolved_exe
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e.eq_ignore_ascii_case("exe"))
                    .unwrap_or(false);
            if looks_windows {
                GameOs::Windows
            } else {
                GameOs::Linux
            }
        });

    let install_dir_changed = existing
        .as_ref()
        .is_some_and(|g| match g.resolve_install_dir() {
            Some(old) => old != detected.install_dir,
            None => !g.exe.starts_with(&detected.install_dir),
        });

    let existing_prefix = existing
        .as_ref()
        .filter(|g| !g.prefix.as_os_str().is_empty())
        .map(|g| g.prefix.clone());

    let resolved_prefix = match resolved_os {
        GameOs::Windows => {
            let auto_prefix = if install_dir_changed {
                detected_prefix.or(existing_prefix)
            } else {
                existing_prefix.or(detected_prefix)
            };
            prefix.or(auto_prefix).ok_or_else(|| {
                NebulaError::Config(
                    "--prefix is required for Windows games outside a Wine drive_c directory"
                        .into(),
                )
            })?
        }
        GameOs::Linux => prefix
            .or_else(|| existing.as_ref().map(|g| g.prefix.clone()))
            .unwrap_or_default(),
    };

    // The GOG ID always comes from the detected metadata.
    let resolved_gog_id = detected.gog_id.clone();

    // The folder the game was found in (--dir when given, made absolute): a
    // moved game saves its new folder.
    let resolved_install_dir = Some(detected.install_dir.clone());

    let detected_working_dir = if exe_was_explicit {
        None
    } else {
        detected.working_dir.clone()
    };
    let resolved_working_dir = if install_dir_changed {
        working_dir.or(detected_working_dir)
    } else {
        working_dir
            .or_else(|| existing.as_ref().and_then(|g| g.working_dir.clone()))
            .or(detected_working_dir)
    };

    let game = GameConfig {
        name: resolved_name,
        gog_id: resolved_gog_id,
        os: resolved_os,
        exe: resolved_exe,
        prefix: resolved_prefix,
        install_dir: resolved_install_dir,
        working_dir: resolved_working_dir,
        use_wayland: existing.as_ref().and_then(|g| g.use_wayland),
        // Keep previously configured args unless new ones were passed
        args: if args.is_empty() {
            existing
                .as_ref()
                .map(|g| g.args.clone())
                .unwrap_or_default()
        } else {
            args
        },
        env: existing.map(|g| g.env).unwrap_or_default(),
    };

    Ok((cfg, resolved_slug, game))
}

fn absolutize(path: PathBuf) -> PathBuf {
    if path.is_relative() {
        std::path::absolute(&path).unwrap_or(path)
    } else {
        path
    }
}

async fn load_or_sync_library(
    auth_client: &AuthClient,
    auth_path: &std::path::Path,
    cache_path: &std::path::Path,
    force_refresh: bool,
) -> Result<nebula_core::library::LibraryCache, NebulaError> {
    if !force_refresh {
        if let Some(cached) = load_library_cache(cache_path)? {
            let owner_mismatch = load_tokens(auth_path)
                .ok()
                .is_some_and(|tokens| cached.owned_by_other(&tokens.user_id));
            if !owner_mismatch {
                return Ok(cached);
            }
        }
    }
    let tokens = auth_client.ensure_fresh_tokens(auth_path).await?;
    let lib_client = LibraryClient::new()?;
    let cache = lib_client.sync_library_for(&tokens).await?;
    save_library_cache_atomic(cache_path, &cache)?;
    Ok(cache)
}

fn spawn_progress_printer(
    mut rx: watch::Receiver<DownloadProgress>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut printed_line = false;
        while rx.changed().await.is_ok() {
            let p = rx.borrow().clone();
            let label = match p.phase {
                DownloadPhase::FetchingManifest => "Fetching manifests...".to_string(),
                DownloadPhase::PlanningDelta => format!(
                    "Checking installed files: {}/{}",
                    format_bytes(p.bytes_checked),
                    format_bytes(p.bytes_to_check)
                ),
                DownloadPhase::Downloading => format!(
                    "Downloading: {}/{} ({}/{} chunks, {} workers, reused {})",
                    format_bytes(p.bytes_downloaded),
                    format_bytes(p.bytes_to_download),
                    p.chunks_completed,
                    p.chunks_total,
                    p.active_concurrency,
                    format_bytes(p.bytes_reused)
                ),
                DownloadPhase::ExtractingSmallFiles => format!(
                    "Extracting small files ({}/{} chunks)...",
                    p.chunks_completed, p.chunks_total
                ),
                DownloadPhase::Installing => format!(
                    "Installing update: {}/{}",
                    format_bytes(p.bytes_installed),
                    format_bytes(p.bytes_to_install)
                ),
                DownloadPhase::Finalizing => "Finalizing metadata...".to_string(),
                DownloadPhase::Completed => "Done.".to_string(),
            };
            let suffix = if p.in_critical_phase {
                " (can't be cancelled)"
            } else {
                ""
            };
            eprint!("\r\x1b[2K{label}{suffix}");
            let _ = io::stderr().flush();
            printed_line = true;
        }
        if printed_line {
            eprintln!();
        }
    })
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

/// Waits until the terminal window is closed. Never returns under `nohup`, which
/// is there to keep a command running then.
async fn terminal_closed() {
    #[cfg(unix)]
    if !ignores_hangup() {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut hangup) = signal(SignalKind::hangup()) {
            hangup.recv().await;
            return;
        }
    }
    std::future::pending().await
}

/// Whether whoever started this program had it ignore `SIGHUP`.
#[cfg(unix)]
fn ignores_hangup() -> bool {
    let mut action = std::mem::MaybeUninit::<libc::sigaction>::uninit();
    // SAFETY: only reads the current setting, into memory that is large enough.
    let read = unsafe { libc::sigaction(libc::SIGHUP, std::ptr::null(), action.as_mut_ptr()) };
    // SAFETY: filled in by the successful call.
    read == 0 && unsafe { action.assume_init() }.sa_sigaction == libc::SIG_IGN
}

/// Waits for Ctrl+C, or for the system asking the program to end.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn test_cli_error_hint_names_the_command_core_errors_leave_out() {
        let cases = [
            (NebulaError::NotLoggedIn, "gog-nebula login"),
            (NebulaError::SocialHttp { status: 401 }, "gog-nebula login"),
            (
                NebulaError::AuthHttp {
                    status: 400,
                    message: "invalid_grant".into(),
                },
                "gog-nebula login",
            ),
            (
                NebulaError::CorruptAuthFile {
                    path: "/cfg/auth.json".into(),
                    reason: "EOF".into(),
                },
                "gog-nebula login",
            ),
            (
                NebulaError::InstallDirNotFound {
                    slug: "foo".into(),
                    depth: 5,
                    exe: "/games/foo/foo.sh".into(),
                },
                "gog-nebula add --slug foo --dir",
            ),
            (
                NebulaError::LibraryNotSynced,
                "gog-nebula library --refresh",
            ),
            (
                NebulaError::NotOwned { name: "Foo".into() },
                "gog-nebula library --refresh",
            ),
            (
                NebulaError::UpdateUnfinished {
                    slug: "foo".into(),
                    name: "Foo".into(),
                },
                "gog-nebula update foo",
            ),
        ];
        for (e, cmd) in cases {
            assert!(!e.to_string().contains("gog-nebula"), "{e}");
            let hint = cli_error_hint(&e).unwrap_or_default();
            assert!(hint.contains(cmd), "{e}: {hint}");
        }
    }
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_cli_unit_{label}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Signs the config in `dir` in with a library cache owning `owned` (offline).
    fn sign_in_owning(dir: &Path, owned: &[u64]) {
        std::fs::write(
            auth_file_path(dir),
            r#"{"user_id":"111","username":"u","access_token":"a","refresh_token":"r","expires_at":0}"#,
        )
        .unwrap();
        let cache = nebula_core::library::LibraryCache {
            synced_at: 1,
            user_id: Some("111".into()),
            games: Vec::new(),
            owned_ids: owned.to_vec(),
        };
        save_library_cache_atomic(&library_cache_path(dir), &cache).unwrap();
    }

    #[test]
    fn test_long_lived_commands_use_current_thread_runtime() {
        let play = Cli::parse_from(["gog-nebula", "play", "some-game"]);
        let daemon = Cli::parse_from(["gog-nebula", "daemon"]);
        assert!(uses_current_thread_runtime(&play.command));
        assert!(uses_current_thread_runtime(&daemon.command));
    }

    #[test]
    fn test_no_social_and_offline_turn_friends_services_off() {
        for (line, social) in [
            ("play some-game", true),
            ("play some-game --no-social", false),
            ("play some-game --offline", false),
            ("play some-game --offline --no-social", false),
            ("daemon", true),
            ("daemon --no-social", false),
            ("games", false),
        ] {
            let args = ["gog-nebula"].into_iter().chain(line.split(' '));
            let cli = Cli::try_parse_from(args).unwrap();
            assert_eq!(uses_social(&cli.command), social, "{line}");
        }
    }

    #[test]
    fn test_no_room_names_the_in_place_option() {
        let no_room = NebulaError::NoRoomToDownloadFirst {
            download: 3 << 30,
            available: 1 << 30,
        };
        assert_eq!(
            format!("{no_room}{}", cli_error_hint(&no_room).unwrap_or_default()),
            "There is not enough free disk space to download this version first. \
             It is about 3.00 GiB, and 1.00 GiB are free. \
             Run the command again with `--in-place` to change the game's files directly. \
             This can't be cancelled, and the game can't be played until it is finished."
        );
        for command in ["update", "install"] {
            let args = ["gog-nebula", command, "bg3", "--in-place"];
            assert!(Cli::try_parse_from(args).is_ok(), "{command}");
        }
    }

    #[tokio::test]
    async fn test_a_stopped_command_still_saves_a_renewed_sign_in() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = temp_dir("stopped_renewal");
        sign_in_owning(&dir, &[]);
        let path = auth_file_path(&dir);
        let gog = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", gog.local_addr().unwrap());
        let client = AuthClient::with_base_urls(url.clone(), url).unwrap();

        let (stop, stopped) = tokio::sync::oneshot::channel();
        let answer = async {
            let (mut stream, _) = gog.accept().await.unwrap();
            let _ = stream.read(&mut [0; 4096]).await.unwrap();
            stop.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            let body =
                r#"{"access_token":"a2","refresh_token":"r2","expires_in":3600,"user_id":"111"}"#;
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            let _ = stream.write_all((head + body).as_bytes()).await;
        };
        let command = async {
            let shutdown = async { stopped.await.unwrap() };
            let result = until_stopped(&client, shutdown, client.ensure_fresh_tokens(&path)).await;
            (result, load_tokens(&path).unwrap().refresh_token)
        };
        let ((), (result, saved)) = tokio::join!(answer, command);
        assert!(matches!(result, Err(NebulaError::Cancelled)));
        assert_eq!(saved, "r2");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A lookup of a host name can block for much longer than anyone wants to
    /// wait after Ctrl+C.
    #[test]
    fn test_commands_do_not_wait_long_for_blocked_threads() {
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        let runtime = runtime.unwrap();
        runtime.block_on(async {
            tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_secs(20)));
        });
        let started = std::time::Instant::now();
        shut_down(runtime, false);
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn test_download_commands_use_multi_thread_runtime() {
        for args in [
            vec!["gog-nebula", "install", "some-game"],
            vec!["gog-nebula", "update", "some-game"],
            vec!["gog-nebula", "verify", "some-game"],
            vec!["gog-nebula", "status"],
        ] {
            let cli = Cli::parse_from(&args);
            assert!(
                !uses_current_thread_runtime(&cli.command),
                "expected multi-thread runtime for {args:?}"
            );
        }
    }

    #[test]
    fn test_resolve_add_args_detects_linux_and_preserves_existing_overrides() {
        let dir = temp_dir("linux_preserve");
        let exe = dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        std::fs::write(
            dir.join("gameinfo"),
            "Hollow Knight\n1.5.78\n100\nen-US\n1207658924\n",
        )
        .unwrap();
        sign_in_owning(&dir, &[1207658924]);

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();

        // First add: auto-detects name, slug, os, gog_id, exe from --dir
        let (_, slug, game) = resolve_add_args(
            &dir,
            AddArgs {
                dir: Some(dir.clone()),
                args: vec!["--fullscreen".into()],
                ..Default::default()
            },
            || Ok(cfg.clone()),
        )
        .unwrap();
        assert_eq!(slug, "hollow-knight");
        assert_eq!(game.name, "Hollow Knight");
        assert_eq!(game.gog_id.as_deref(), Some("1207658924"));
        assert_eq!(game.os, GameOs::Linux);
        assert_eq!(game.exe, exe);
        assert_eq!(game.args, vec!["--fullscreen"]);

        // Second add: keeps existing env & args when omitted
        let mut stored = game;
        stored.env = BTreeMap::from([("SDL_VIDEODRIVER".into(), "wayland".into())]);
        cfg.add_game(slug.clone(), stored);

        let (_, slug2, updated) = resolve_add_args(
            &dir,
            AddArgs {
                slug: Some(slug.clone()),
                exe: Some(exe.clone()),
                ..Default::default()
            },
            || Ok(cfg.clone()),
        )
        .unwrap();
        assert_eq!(slug2, slug);
        assert_eq!(updated.args, vec!["--fullscreen"]);
        assert_eq!(
            updated.env.get("SDL_VIDEODRIVER").map(String::as_str),
            Some("wayland")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_resolve_add_args_refuses_another_game_under_an_existing_slug() {
        // Slug `foo` is game A (Windows, with its own prefix and args). Adding
        // game B's executable under `foo` would save B's GOG ID and folder with
        // A's settings, so a later `update foo` would download B's Windows build
        // into B's folder. Refuse; a re-add of the same game is fine and saves
        // the folder it was found in (the game may have moved).
        let dir = temp_dir("other_game_same_slug");
        let game_a = dir.join("a");
        let game_b = dir.join("b");
        let moved_a = dir.join("moved_a");
        for (folder, id) in [(&game_a, "111"), (&game_b, "222"), (&moved_a, "111")] {
            std::fs::create_dir_all(folder).unwrap();
            std::fs::write(
                folder.join(format!("goggame-{id}.info")),
                format!(r#"{{"gameId":"{id}","rootGameId":"{id}","name":"Game {id}"}}"#),
            )
            .unwrap();
        }
        let exe_b = game_b.join("b.sh");
        std::fs::write(&exe_b, "#!/bin/sh\n").unwrap();
        let exe_moved = moved_a.join("a.sh");
        std::fs::write(&exe_moved, "#!/bin/sh\n").unwrap();
        sign_in_owning(&dir, &[111, 222]);
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "foo".into(),
            GameConfig {
                name: "Game 111".into(),
                gog_id: Some("111".into()),
                os: GameOs::Linux,
                exe: game_a.join("a.sh"),
                prefix: PathBuf::new(),
                install_dir: Some(game_a.clone()),
                working_dir: None,
                use_wayland: None,
                args: vec!["--windowed".into()],
                env: BTreeMap::new(),
            },
        );

        let err = resolve_add_args(
            &dir,
            AddArgs {
                slug: Some("foo".into()),
                exe: Some(exe_b),
                ..Default::default()
            },
            || Ok(cfg.clone()),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("`foo` is another game"), "{err}");
        assert!(!err.contains("111") && !err.contains("222"), "{err}");

        let (_, _, game) = resolve_add_args(
            &dir,
            AddArgs {
                slug: Some("foo".into()),
                exe: Some(exe_moved),
                ..Default::default()
            },
            || Ok(cfg.clone()),
        )
        .unwrap();
        assert_eq!(game.install_dir.as_deref(), Some(moved_a.as_path()));
        assert_eq!(game.args, vec!["--windowed"]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_resolve_add_args_rejects_missing_dir_and_missing_windows_prefix() {
        let dir = temp_dir("errors");
        let cfg = AppConfig::default_for_host();

        let missing_dir = resolve_add_args(
            &dir,
            AddArgs {
                dir: Some(dir.join("does_not_exist")),
                ..Default::default()
            },
            || Ok(cfg.clone()),
        );
        assert!(matches!(
            missing_dir,
            Err(NebulaError::InvalidPath { field: "dir", .. })
        ));

        let win_exe = dir.join("game.exe");
        std::fs::write(&win_exe, "MZ").unwrap();
        // A GOG game (metadata next to the exe) without a known OS: guessed Windows.
        std::fs::write(
            dir.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Win Game"}"#,
        )
        .unwrap();
        sign_in_owning(&dir, &[1207658924]);
        let missing_prefix = resolve_add_args(
            &dir,
            AddArgs {
                name: Some("Win Game".into()),
                exe: Some(win_exe),
                ..Default::default()
            },
            || Ok(cfg.clone()),
        );
        assert!(matches!(missing_prefix, Err(NebulaError::Config(_))));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_resolve_add_args_prefers_detected_prefix_and_working_dir_when_moved() {
        let dir = temp_dir("moved_game");
        let old_pfx = dir.join("old_pfx");
        let old_game = old_pfx.join("drive_c/Games/MyGame");
        let old_bin = old_game.join("bin");
        let new_pfx = dir.join("new_pfx");
        let new_game = new_pfx.join("drive_c/Games/MyGame");
        let new_bin = new_game.join("bin");
        std::fs::create_dir_all(&old_bin).unwrap();
        std::fs::create_dir_all(&new_bin).unwrap();
        let info = r#"{"gameId":"111","rootGameId":"111","name":"My Game","playTasks":[{"category":"game","isPrimary":true,"path":"bin/game.exe","workingDir":"bin","type":"FileTask"}]}"#;
        std::fs::write(old_game.join("goggame-111.info"), info).unwrap();
        std::fs::write(old_bin.join("game.exe"), "MZ").unwrap();
        std::fs::write(new_game.join("goggame-111.info"), info).unwrap();
        std::fs::write(new_bin.join("game.exe"), "MZ").unwrap();
        sign_in_owning(&dir, &[111]);

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "my-game".into(),
            GameConfig {
                name: "My Game".into(),
                gog_id: Some("111".into()),
                os: GameOs::Windows,
                exe: old_bin.join("game.exe"),
                prefix: old_pfx.clone(),
                install_dir: Some(old_game.clone()),
                working_dir: Some(old_bin.clone()),
                use_wayland: Some(false),
                args: vec!["--windowed".into()],
                env: BTreeMap::new(),
            },
        );

        // Re-adding in the same folder still keeps custom existing prefix/working_dir.
        let custom_pfx = dir.join("custom_pfx");
        let custom_wd = old_game.clone();
        std::fs::create_dir_all(&custom_pfx).unwrap();
        let mut same_cfg = cfg.clone();
        same_cfg.games.get_mut("my-game").unwrap().prefix = custom_pfx.clone();
        same_cfg.games.get_mut("my-game").unwrap().working_dir = Some(custom_wd.clone());
        let (_, _, same) = resolve_add_args(
            &dir,
            AddArgs {
                slug: Some("my-game".into()),
                dir: Some(old_game.clone()),
                ..Default::default()
            },
            || Ok(same_cfg.clone()),
        )
        .unwrap();
        assert_eq!(same.prefix, custom_pfx);
        assert_eq!(same.working_dir.as_deref(), Some(custom_wd.as_path()));

        // Moving the game to a new prefix/folder must prefer the detected prefix & working_dir.
        std::fs::remove_dir_all(&old_pfx).unwrap();
        let (mut updated_cfg, slug, moved) = resolve_add_args(
            &dir,
            AddArgs {
                slug: Some("my-game".into()),
                dir: Some(new_game.clone()),
                ..Default::default()
            },
            || Ok(cfg.clone()),
        )
        .unwrap();
        assert_eq!(slug, "my-game");
        assert_eq!(moved.prefix, new_pfx);
        assert_eq!(moved.install_dir.as_deref(), Some(new_game.as_path()));
        assert_eq!(moved.working_dir.as_deref(), Some(new_bin.as_path()));
        assert_eq!(moved.args, vec!["--windowed"]);
        assert_eq!(moved.use_wayland, Some(false));
        updated_cfg.add_game(slug.clone(), moved);
        updated_cfg.validate_game(&slug).unwrap();

        let _ = std::fs::remove_dir_all(&dir);
    }
}
