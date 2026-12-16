use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use nebula_core::auth::{
    authorization_url, current_unix_secs, extract_auth_code, load_tokens, save_tokens_atomic,
    AuthClient,
};
use nebula_core::comm::CommServer;
use nebula_core::config::{
    auth_file_path, config_file_path, default_config_dir, AppConfig, GameConfig,
};
use nebula_core::error::NebulaError;
use nebula_core::launcher::{launch_game, LaunchOptions};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "gog-nebula",
    version,
    about = "Minimalist native Linux GOG launcher with local Galaxy communication service"
)]
struct Cli {
    /// Override configuration directory (defaults to $XDG_CONFIG_HOME/gog-nebula)
    #[arg(long, global = true)]
    config_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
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
    /// Add or update a game in config.toml
    Add {
        #[arg(long)]
        slug: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        exe: PathBuf,
        #[arg(long)]
        prefix: PathBuf,
        #[arg(long)]
        gog_id: Option<String>,
        #[arg(long)]
        working_dir: Option<PathBuf>,
        #[arg(long = "arg")]
        args: Vec<String>,
    },
    /// Launch a configured game (with local 127.0.0.1:9977 Galaxy service unless --offline)
    Play {
        /// Game slug from config.toml (e.g. `bg3`)
        game: String,
        /// Skip GOG auth and local 127.0.0.1:9977 server for offline single-player
        #[arg(long)]
        offline: bool,
    },
    /// Run the standalone local Galaxy communication service
    Daemon {
        /// Local TCP port to listen on
        #[arg(long, default_value_t = 9977)]
        port: u16,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let cli = Cli::parse();

    match run(cli).await {
        Ok(code) => ExitCode::from(code.clamp(0, 255) as u8),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .with_target(false)
        .try_init();
}

async fn run(cli: Cli) -> Result<i32, NebulaError> {
    let config_dir = cli.config_dir.unwrap_or_else(default_config_dir);
    let cfg_path = config_file_path(&config_dir);
    let auth_path = auth_file_path(&config_dir);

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
                    println!("Account:    {} (user_id: {})", tokens.username, tokens.user_id);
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
                    println!("{slug}\t{}", game.name);
                    println!("  exe:    {}", game.exe.display());
                    println!("  prefix: {}", game.prefix.display());
                }
            }
            Ok(0)
        }
        Commands::Add {
            slug,
            name,
            exe,
            prefix,
            gog_id,
            working_dir,
            args,
        } => {
            let mut cfg = AppConfig::load_or_init(&cfg_path)?;
            let existing = cfg.games.get(&slug).cloned();
            cfg.add_game(
                slug.clone(),
                GameConfig {
                    name,
                    gog_id: gog_id.or_else(|| existing.as_ref().and_then(|g| g.gog_id.clone())),
                    os: existing
                        .as_ref()
                        .map(|g| g.os)
                        .unwrap_or(nebula_core::config::GameOs::Windows),
                    exe,
                    prefix,
                    install_dir: existing.as_ref().and_then(|g| g.install_dir.clone()),
                    working_dir: working_dir
                        .or_else(|| existing.as_ref().and_then(|g| g.working_dir.clone())),
                    args,
                    env: existing.map(|g| g.env).unwrap_or_default(),
                },
            );
            cfg.validate_game(&slug)?;
            cfg.save_atomic(&cfg_path)?;
            println!("Saved game `{slug}` to {}", cfg_path.display());
            Ok(0)
        }
        Commands::Play { game, offline } => {
            let cfg = AppConfig::load_or_init(&cfg_path)?;
            let client = AuthClient::new()?;
            let options = LaunchOptions {
                offline,
                ..LaunchOptions::default()
            };
            let code = launch_game(
                &cfg,
                &game,
                &client,
                &auth_path,
                options,
                shutdown_signal(),
            )
            .await?;
            Ok(code)
        }
        Commands::Daemon { port } => {
            let client = AuthClient::new()?;
            let tokens = client.ensure_fresh_tokens(&auth_path).await?;
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            let server = CommServer::bind(addr, client, tokens, Some(auth_path)).await?;
            info!(
                addr = %server.local_addr(),
                "gog-nebula daemon ready (press Ctrl+C to stop)"
            );
            server.run_until(shutdown_signal()).await?;
            Ok(0)
        }
    }
}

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
