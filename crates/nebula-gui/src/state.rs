use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use nebula_core::auth::{current_unix_secs, AuthTokens};
use nebula_core::config::{
    AppConfig, GameConfig, GameOs, MAX_IPV4_TIMEOUT_MS, MAX_PARALLEL_UPDATE_CHECKS,
    MIN_IPV4_TIMEOUT_MS, MIN_PARALLEL_UPDATE_CHECKS,
};
use nebula_core::downloader::{DownloadPhase, DownloadProgress};
use nebula_core::error::NebulaError;
use nebula_core::launcher::{LaunchPhase, RuntimeStep};
use nebula_core::library::{LibraryCache, OwnedGame, UpdateCheckStatus, WorksOn};
use nebula_core::manifest::{
    detect_wine_prefix, require_addable_gog_game, slugify_game_name, DetectedGogInstall,
    LocalBuildInfo,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateCheckRecord {
    Checked(UpdateCheckStatus),
    Failed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TabKind {
    Installed,
    Library,
    Friends,
}

/// The tabs that list games.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameTab {
    Installed,
    Library,
}

impl From<GameTab> for TabKind {
    fn from(tab: GameTab) -> Self {
        match tab {
            GameTab::Installed => Self::Installed,
            GameTab::Library => Self::Library,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobKind {
    Install,
    Update,
    Verify,
}

impl JobKind {
    pub fn verb(self) -> &'static str {
        match self {
            JobKind::Install => "Installing",
            JobKind::Update => "Updating",
            JobKind::Verify => "Verifying",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRef {
    pub slug: String,
    pub gog_id: Option<String>,
    pub title: String,
    pub kind: JobKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GameKey {
    Installed(String),
    Library(String),
}

impl GameKey {
    pub fn encode(&self) -> String {
        match self {
            GameKey::Installed(slug) => format!("cfg:{slug}"),
            GameKey::Library(id) => format!("lib:{id}"),
        }
    }

    pub fn decode(raw: &str) -> Option<Self> {
        if let Some(slug) = raw.strip_prefix("cfg:") {
            Some(GameKey::Installed(slug.to_string()))
        } else {
            raw.strip_prefix("lib:")
                .map(|id| GameKey::Library(id.to_string()))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameRowView {
    pub key: GameKey,
    pub title: String,
    pub slug: String,
    pub os_badge: String,
    pub is_installed: bool,
    pub is_running: bool,
    pub has_update: bool,
    pub update_failed: bool,
    pub status_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionGuards {
    pub can_play_online: bool,
    pub can_play_offline: bool,
    pub can_stop: bool,
    pub can_update: bool,
    pub can_verify: bool,
    pub can_install: bool,
    pub can_edit_launch_options: bool,
    pub can_remove: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameDetailView {
    pub key: GameKey,
    pub title: String,
    pub monogram: String,
    pub slug: String,
    pub gog_id: String,
    pub image_prefix: Option<String>,
    pub is_installed: bool,
    pub is_running: bool,
    pub running_online: bool,
    pub is_launching: bool,
    pub launch_phase_label: String,
    pub launch_progress_milli: i32,
    /// Empty while nobody knows how much is done.
    pub launch_percent_label: String,
    pub os: GameOs,
    pub supports_windows: bool,
    pub supports_linux: bool,
    pub runner_label: String,
    pub build_label: String,
    pub update_label: String,
    pub has_update: bool,
    pub update_failed: bool,
    pub install_dir_display: String,
    pub default_install_dir: String,
    pub guards: ActionGuards,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobView {
    pub job: JobRef,
    pub phase_label: String,
    pub progress_fraction_milli: i32,
    pub bytes_label: String,
    pub speed_label: String,
    pub eta_label: String,
    pub concurrency_label: String,
    pub can_cancel: bool,
}

impl JobView {
    pub fn from_progress(job: JobRef, prog: &DownloadProgress, speed_bps: u64) -> Self {
        let (done, total, reused) = match prog.phase {
            DownloadPhase::PlanningDelta => (prog.bytes_checked, prog.bytes_to_check, 0),
            DownloadPhase::Installing => (prog.bytes_installed, prog.bytes_to_install, 0),
            _ => (
                prog.bytes_downloaded,
                prog.bytes_to_download,
                prog.bytes_reused,
            ),
        };
        let fraction = if total > 0 {
            ((done.min(total) as f64 / total as f64) * 1000.0).round() as i32
        } else if prog.phase == DownloadPhase::Completed {
            1000
        } else {
            0
        };
        let remaining = prog.bytes_to_download.saturating_sub(prog.bytes_downloaded);
        let bytes_label = if total > 0 {
            let progress = format!("{} / {}", format_bytes(done), format_bytes(total));
            if reused > 0 {
                format!("{progress} (reused {})", format_bytes(reused))
            } else {
                progress
            }
        } else if prog.bytes_reused > 0 {
            format!("Verified {} locally", format_bytes(prog.bytes_reused))
        } else {
            String::new()
        };
        let concurrency_label = if prog.active_concurrency > 0 {
            format!("{}w", prog.active_concurrency)
        } else {
            String::new()
        };
        Self {
            job,
            phase_label: phase_label(prog.phase).to_string(),
            progress_fraction_milli: fraction.clamp(0, 1000),
            bytes_label,
            speed_label: if speed_bps > 0 {
                format_speed(speed_bps)
            } else {
                String::new()
            },
            eta_label: format_eta(remaining, speed_bps),
            concurrency_label,
            can_cancel: !prog.in_critical_phase && prog.phase != DownloadPhase::Completed,
        }
    }

    pub fn percent(&self) -> i32 {
        self.progress_fraction_milli / 10
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AddExistingDraft {
    pub slug: String,
    pub name: String,
    pub os: GameOs,
    pub dir: String,
    pub exe: String,
    pub prefix: String,
    pub working_dir: String,
    pub args: String,
    pub detected_summary: String,
}

impl AddExistingDraft {
    pub fn to_game_config(
        &self,
        gog_id: Option<String>,
        install_dir: Option<PathBuf>,
    ) -> Result<(String, GameConfig), String> {
        let name = self.name.trim().to_string();
        if name.is_empty() {
            return Err("Game name is required.".into());
        }
        let slug = if self.slug.trim().is_empty() {
            slugify_game_name(&name)
        } else {
            self.slug.trim().to_string()
        };
        if slug.is_empty() {
            return Err("Game slug is required.".into());
        }
        Ok((
            slug,
            GameConfig {
                name,
                gog_id,
                os: self.os,
                exe: PathBuf::from(self.exe.trim()),
                prefix: PathBuf::from(self.prefix.trim()),
                install_dir,
                working_dir: (!self.working_dir.trim().is_empty())
                    .then(|| PathBuf::from(self.working_dir.trim())),
                use_wayland: None,
                args: parse_args_lines(&self.args),
                env: BTreeMap::new(),
            },
        ))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
/// The Launch Options form. The game's GOG ID and install folder aren't editable
/// here, so saving keeps the stored values from disk.
pub struct LaunchOptionsDraft {
    pub slug: String,
    pub name: String,
    pub os: GameOs,
    pub exe: String,
    pub prefix: String,
    pub working_dir: String,
    pub use_wayland: Option<bool>,
    pub global_use_wayland: bool,
    pub args: String,
    pub env: String,
}

pub fn wayland_mode_from_override(use_wayland: Option<bool>) -> i32 {
    match use_wayland {
        None => 0,
        Some(true) => 1,
        Some(false) => 2,
    }
}

pub fn wayland_override_from_mode(mode: i32) -> Option<bool> {
    match mode {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    }
}

impl LaunchOptionsDraft {
    pub fn from_game(slug: &str, game: &GameConfig, global_use_wayland: bool) -> Self {
        Self {
            slug: slug.to_string(),
            name: game.name.clone(),
            os: game.os,
            exe: game.exe.to_string_lossy().into_owned(),
            prefix: game.prefix.to_string_lossy().into_owned(),
            working_dir: game
                .working_dir
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default(),
            use_wayland: game.use_wayland,
            global_use_wayland,
            args: format_args_lines(&game.args),
            env: format_env_lines(&game.env),
        }
    }

    pub fn to_game_config(&self, existing: &GameConfig) -> Result<GameConfig, String> {
        let name = self.name.trim().to_string();
        if name.is_empty() {
            return Err("Game name cannot be empty.".into());
        }
        let args = if self.args == format_args_lines(&existing.args) {
            existing.args.clone()
        } else {
            parse_args_lines(&self.args)
        };
        let env = if self.env == format_env_lines(&existing.env) {
            existing.env.clone()
        } else {
            parse_env_lines(&self.env)?
        };
        Ok(GameConfig {
            name,
            // Neither GOG ID nor install_dir is editable in Launch Options: keep the stored ones.
            gog_id: existing.gog_id.clone(),
            os: self.os,
            exe: PathBuf::from(self.exe.trim()),
            prefix: PathBuf::from(self.prefix.trim()),
            install_dir: existing.install_dir.clone(),
            working_dir: (!self.working_dir.trim().is_empty())
                .then(|| PathBuf::from(self.working_dir.trim())),
            use_wayland: self.use_wayland,
            args,
            env,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunnerSettingsDraft {
    pub umu_path: String,
    pub proton_path: String,
    pub install_root: String,
    pub use_wayland: bool,
    pub env: String,
    pub auto_check_updates: bool,
    pub max_parallel_update_checks: String,
    pub appear_online: bool,
    pub desktop_notifications: bool,
    pub prefer_ipv4: bool,
    pub ipv4_timeout_ms: String,
}

impl RunnerSettingsDraft {
    pub fn from_config(cfg: &AppConfig) -> Self {
        Self {
            umu_path: cfg.runner.umu_path.to_string_lossy().into_owned(),
            proton_path: cfg.runner.proton_path.clone(),
            install_root: cfg.runner.install_root.to_string_lossy().into_owned(),
            use_wayland: cfg.runner.use_wayland,
            env: format_env_lines(&cfg.runner.env),
            auto_check_updates: cfg.updates.auto_check_updates,
            max_parallel_update_checks: cfg.updates.effective_max_parallel_checks().to_string(),
            appear_online: cfg.social.appear_online,
            desktop_notifications: cfg.social.desktop_notifications,
            prefer_ipv4: cfg.network.prefer_ipv4,
            ipv4_timeout_ms: cfg.network.effective_ipv4_timeout().as_millis().to_string(),
        }
    }
}

pub fn parse_parallel_update_checks(raw: &str) -> Result<usize, String> {
    let trimmed = raw.trim();
    let parsed = trimmed.parse::<usize>().map_err(|_| {
        format!(
            "Max parallel update checks must be a whole number ({MIN_PARALLEL_UPDATE_CHECKS}–{MAX_PARALLEL_UPDATE_CHECKS})."
        )
    })?;
    if !(MIN_PARALLEL_UPDATE_CHECKS..=MAX_PARALLEL_UPDATE_CHECKS).contains(&parsed) {
        return Err(format!(
            "Max parallel update checks must be between {MIN_PARALLEL_UPDATE_CHECKS} and {MAX_PARALLEL_UPDATE_CHECKS}."
        ));
    }
    Ok(parsed)
}

pub fn parse_ipv4_timeout_ms(raw: &str) -> Result<u64, String> {
    let (min, max) = (MIN_IPV4_TIMEOUT_MS, MAX_IPV4_TIMEOUT_MS);
    let parsed = raw.trim().parse().ok();
    parsed
        .filter(|ms| (min..=max).contains(ms))
        .ok_or_else(|| format!("The wait for IPv4 must be a whole number from {min} to {max}."))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthView {
    pub logged_in: bool,
    pub username: String,
    pub user_id: String,
    pub token_status: String,
    /// GOG refuses the account; only a new sign-in helps.
    pub expired: bool,
}

impl AuthView {
    pub fn of(tokens: &AuthTokens) -> Self {
        let token_status = if tokens.is_expired_or_near(current_unix_secs()) {
            "Expired/near-expiry (auto-refreshes)"
        } else {
            "Valid"
        };
        Self {
            logged_in: true,
            username: tokens.username.clone(),
            user_id: tokens.user_id.clone(),
            token_status: token_status.to_string(),
            expired: false,
        }
    }
}

impl Default for AuthView {
    fn default() -> Self {
        Self {
            logged_in: false,
            username: String::new(),
            user_id: String::new(),
            token_status: "Not signed in".to_string(),
            expired: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BannerMessage {
    pub is_error: bool,
    pub text: String,
}

pub fn default_tab(config: &AppConfig) -> GameTab {
    let any_existing = config
        .games
        .values()
        .any(|g| g.exe.is_file() || g.resolve_install_dir().is_some_and(|d| d.is_dir()));
    if any_existing {
        GameTab::Installed
    } else {
        GameTab::Library
    }
}

pub fn format_works_on(w: &WorksOn) -> String {
    let mut parts = Vec::new();
    if w.windows {
        parts.push("Win");
    }
    if w.linux {
        parts.push("Linux");
    }
    if parts.is_empty() {
        "Win".to_string()
    } else {
        parts.join("/")
    }
}

pub fn title_monogram(title: &str) -> String {
    let initials: String = title
        .split_whitespace()
        .filter_map(|w| w.chars().find(|c| c.is_ascii_alphanumeric()))
        .take(3)
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if initials.is_empty() {
        "GOG".to_string()
    } else {
        initials
    }
}

pub(crate) fn job_matches_game(job: &JobRef, slug: Option<&str>, gog_id: Option<&str>) -> bool {
    slug == Some(job.slug.as_str())
        || gog_id.is_some_and(|id| !id.is_empty() && job.gog_id.as_deref() == Some(id))
}

pub fn launch_phase_progress_milli(phase: &LaunchPhase) -> i32 {
    match phase {
        LaunchPhase::Validating => 100,
        LaunchPhase::Authenticating => 200,
        LaunchPhase::StartingGalaxyService => 300,
        LaunchPhase::PreparingRuntime(_) => 450,
        LaunchPhase::StartingProton => 600,
        LaunchPhase::LaunchingExecutable => 750,
        LaunchPhase::ConnectingGalaxy => 900,
        LaunchPhase::Running => 1000,
    }
}

/// Empty while nobody knows how much is done.
pub fn launch_percent_label(phase: &LaunchPhase) -> String {
    if phase.fetching().is_some() {
        String::new()
    } else {
        format!("{}%", launch_phase_progress_milli(phase) / 10)
    }
}

fn launching_status_label(phase: &LaunchPhase) -> String {
    match launch_percent_label(phase).as_str() {
        "" => "Starting...".to_string(),
        percent => format!("Starting {percent}"),
    }
}

/// The way download pages give the size of a file.
pub fn megabytes(bytes: u64) -> u64 {
    (bytes + 500_000) / 1_000_000
}

/// Offers a newer Proton, or shows how far its download is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtonBannerView {
    pub text: String,
    pub installing: bool,
    pub fraction_milli: i32,
}

pub fn launch_phase_label(phase: &LaunchPhase, proton_path: &str) -> String {
    match phase {
        LaunchPhase::Validating => "Validating game configuration...".to_string(),
        LaunchPhase::Authenticating => "Authenticating with GOG...".to_string(),
        LaunchPhase::StartingGalaxyService => "Starting Galaxy service...".to_string(),
        LaunchPhase::PreparingRuntime(RuntimeStep::Downloading(name)) => {
            format!("Downloading {name}...")
        }
        LaunchPhase::PreparingRuntime(RuntimeStep::Installing(name)) => {
            format!("Installing {name}...")
        }
        LaunchPhase::PreparingRuntime(RuntimeStep::Unknown | RuntimeStep::Checking) => {
            if proton_path.is_empty() {
                "Preparing Proton runtime...".to_string()
            } else {
                format!("Preparing {proton_path}...")
            }
        }
        LaunchPhase::StartingProton => "Starting Proton environment...".to_string(),
        LaunchPhase::LaunchingExecutable => "Launching game executable...".to_string(),
        LaunchPhase::ConnectingGalaxy => "Connecting to GOG Galaxy...".to_string(),
        LaunchPhase::Running => "Running".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningGameStatus {
    pub online: bool,
    pub launch_phase: LaunchPhase,
}

impl RunningGameStatus {
    #[cfg(test)]
    pub fn running(online: bool) -> Self {
        Self {
            online,
            launch_phase: LaunchPhase::Running,
        }
    }
}

pub struct ProjectionContext<'a> {
    pub config: &'a AppConfig,
    pub cache: Option<&'a LibraryCache>,
    pub updates: &'a HashMap<String, UpdateCheckRecord>,
    pub running: &'a HashMap<String, RunningGameStatus>,
    /// Show only the percent of its progress: nothing else of it pushes a new snapshot.
    pub active_job: Option<&'a JobView>,
    pub logged_in: bool,
}

impl ProjectionContext<'_> {
    fn job_status(&self, slug: &str, gog_id: Option<&str>) -> Option<String> {
        let view = self.active_job?;
        job_matches_game(&view.job, Some(slug), gog_id)
            .then(|| format!("{} {}%", view.job.kind.verb(), view.percent()))
    }
}

pub fn compute_action_guards(
    slug: Option<&str>,
    gog_id: Option<&str>,
    is_installed: bool,
    logged_in: bool,
    running_games: &HashMap<String, RunningGameStatus>,
    active_job: Option<&JobRef>,
) -> ActionGuards {
    let is_this_running = slug.is_some_and(|s| running_games.contains_key(s));
    let any_online_running = running_games.values().any(|s| s.online);
    let any_job_active = active_job.is_some();
    let is_this_job = active_job.is_some_and(|j| job_matches_game(j, slug, gog_id));

    ActionGuards {
        can_play_online: is_installed
            && logged_in
            && !is_this_running
            && !is_this_job
            && !any_online_running,
        can_play_offline: is_installed && !is_this_running && !is_this_job,
        can_stop: is_this_running,
        can_update: is_installed && logged_in && !is_this_running && !any_job_active,
        can_verify: is_installed && logged_in && !is_this_running && !any_job_active,
        can_install: !is_installed && logged_in && !is_this_running && !any_job_active,
        can_edit_launch_options: is_installed && !is_this_running && !is_this_job,
        can_remove: is_installed && !is_this_running && !is_this_job,
    }
}

/// Search matches the title or slug; the GOG ID is never shown, so not it.
fn matches_search(query: &str, title: &str, slug: &str) -> bool {
    let q = query.trim().to_ascii_lowercase();
    if q.is_empty() {
        return true;
    }
    title.to_ascii_lowercase().contains(&q) || slug.to_ascii_lowercase().contains(&q)
}

fn find_configured_by_gog_id<'a>(
    config: &'a AppConfig,
    gog_id: &str,
) -> Option<(&'a str, &'a GameConfig)> {
    config
        .games
        .iter()
        .find(|(_, g)| g.gog_id.as_deref() == Some(gog_id))
        .map(|(s, g)| (s.as_str(), g))
}

pub fn find_owned_by_gog_id<'a>(
    cache: Option<&'a LibraryCache>,
    gog_id: &str,
) -> Option<&'a OwnedGame> {
    let id = gog_id.parse::<u64>().ok()?;
    cache?.games.iter().find(|g| g.id == id)
}

pub fn project_rows(tab: GameTab, search: &str, ctx: &ProjectionContext<'_>) -> Vec<GameRowView> {
    let mut rows = Vec::new();

    match tab {
        GameTab::Installed => {
            for (slug, game) in &ctx.config.games {
                if !matches_search(search, &game.name, slug) {
                    continue;
                }
                let run_state = ctx.running.get(slug);
                let is_running = run_state.is_some();
                let has_update = matches!(
                    ctx.updates.get(slug),
                    Some(UpdateCheckRecord::Checked(
                        UpdateCheckStatus::UpdateAvailable { .. }
                    ))
                );
                let update_failed =
                    matches!(ctx.updates.get(slug), Some(UpdateCheckRecord::Failed(_)));
                let job_status = ctx.job_status(slug, game.gog_id.as_deref());
                let status_label = if let Some(status) = job_status {
                    status
                } else if let Some(rs) = run_state {
                    if !rs.launch_phase.is_running() {
                        launching_status_label(&rs.launch_phase)
                    } else if rs.online {
                        "Running (Online)".to_string()
                    } else {
                        "Running (Offline)".to_string()
                    }
                } else if has_update {
                    "Update available".to_string()
                } else if update_failed {
                    "Update check failed".to_string()
                } else if matches!(
                    ctx.updates.get(slug),
                    Some(UpdateCheckRecord::Checked(
                        UpdateCheckStatus::UpToDate { .. }
                    ))
                ) {
                    "Up to date".to_string()
                } else {
                    "Installed".to_string()
                };
                let os_badge = match game.os {
                    GameOs::Windows => "Win".to_string(),
                    GameOs::Linux => "Linux".to_string(),
                };
                rows.push(GameRowView {
                    key: GameKey::Installed(slug.clone()),
                    title: game.name.clone(),
                    slug: slug.clone(),
                    os_badge,
                    is_installed: true,
                    is_running,
                    has_update,
                    update_failed,
                    status_label,
                });
            }
        }
        GameTab::Library => {
            if let Some(lib) = ctx.cache {
                for owned in &lib.games {
                    let id_str = owned.id.to_string();
                    if !matches_search(search, &owned.title, &owned.slug) {
                        continue;
                    }
                    let configured = find_configured_by_gog_id(ctx.config, &id_str);
                    let cfg_slug = configured.map(|(s, _)| s);
                    let is_installed = configured.is_some();
                    let run_state = cfg_slug.and_then(|s| ctx.running.get(s));
                    let is_running = run_state.is_some();
                    let has_update = cfg_slug.is_some_and(|s| {
                        matches!(
                            ctx.updates.get(s),
                            Some(UpdateCheckRecord::Checked(
                                UpdateCheckStatus::UpdateAvailable { .. }
                            ))
                        )
                    });
                    let update_failed = cfg_slug.is_some_and(|s| {
                        matches!(ctx.updates.get(s), Some(UpdateCheckRecord::Failed(_)))
                    });
                    let listed_slug = cfg_slug.unwrap_or(&owned.slug);
                    let job_status = ctx.job_status(listed_slug, Some(&id_str));
                    let status_label = if let Some(status) = job_status {
                        status
                    } else if let Some(rs) = run_state {
                        if !rs.launch_phase.is_running() {
                            launching_status_label(&rs.launch_phase)
                        } else {
                            "Running".to_string()
                        }
                    } else if has_update {
                        "Update available".to_string()
                    } else if update_failed {
                        "Update check failed".to_string()
                    } else if is_installed {
                        "Installed".to_string()
                    } else {
                        "Not installed".to_string()
                    };
                    let key = match cfg_slug {
                        Some(s) => GameKey::Installed(s.to_string()),
                        None => GameKey::Library(id_str.clone()),
                    };
                    rows.push(GameRowView {
                        key,
                        title: owned.title.clone(),
                        slug: listed_slug.to_string(),
                        os_badge: format_works_on(&owned.works_on),
                        is_installed,
                        is_running,
                        has_update,
                        update_failed,
                        status_label,
                    });
                }
            }
        }
    }

    rows.sort_by(|a, b| {
        a.title
            .to_ascii_lowercase()
            .cmp(&b.title.to_ascii_lowercase())
            .then_with(|| a.slug.cmp(&b.slug))
    });
    rows
}

pub fn project_detail(
    selected: Option<&GameKey>,
    local_build: Option<&LocalBuildInfo>,
    ctx: &ProjectionContext<'_>,
) -> Option<GameDetailView> {
    let key = selected?;
    let job = ctx.active_job.map(|view| &view.job);

    match key {
        GameKey::Installed(slug) => {
            let game = ctx.config.games.get(slug)?;
            let owned = game
                .gog_id
                .as_deref()
                .and_then(|id| find_owned_by_gog_id(ctx.cache, id));
            let run_state = ctx.running.get(slug);
            let is_running = run_state.is_some();
            let running_online = run_state.is_some_and(|rs| rs.online);
            let active_launch = run_state.filter(|rs| !rs.launch_phase.is_running());
            let (is_launching, launch_phase_label, launch_progress_milli, launch_percent_label) =
                match active_launch {
                    Some(rs) => (
                        true,
                        launch_phase_label(&rs.launch_phase, &ctx.config.runner.proton_path),
                        launch_phase_progress_milli(&rs.launch_phase),
                        launch_percent_label(&rs.launch_phase),
                    ),
                    None => (false, String::new(), 0, String::new()),
                };
            let guards = compute_action_guards(
                Some(slug),
                game.gog_id.as_deref(),
                true,
                ctx.logged_in,
                ctx.running,
                job,
            );
            let (update_label, has_update, update_failed) = match ctx.updates.get(slug) {
                Some(UpdateCheckRecord::Checked(UpdateCheckStatus::UpToDate {
                    version_name,
                    ..
                })) => (format!("Up to date ({version_name})"), false, false),
                Some(UpdateCheckRecord::Checked(UpdateCheckStatus::UpdateAvailable {
                    installed_build_id,
                    latest_version_name,
                    ..
                })) => (
                    format!("Update available: {installed_build_id} -> {latest_version_name}"),
                    true,
                    false,
                ),
                Some(UpdateCheckRecord::Checked(UpdateCheckStatus::UnknownLocalBuild {
                    latest_version_name,
                    ..
                })) => (
                    format!("Latest on GOG: {latest_version_name}"),
                    false,
                    false,
                ),
                Some(UpdateCheckRecord::Failed(err)) => {
                    (format!("Update check failed: {err}"), false, true)
                }
                None => (String::new(), false, false),
            };
            let build_label = match local_build {
                Some(lb) => match lb.version_name.as_deref() {
                    Some(v) if !v.is_empty() && v != lb.build_id => {
                        format!("Version {v} (build {})", lb.build_id)
                    }
                    _ => format!("Build {}", lb.build_id),
                },
                None => String::new(),
            };
            let runner_label = match game.os {
                GameOs::Windows => format!("Windows • {}", ctx.config.runner.proton_path),
                GameOs::Linux => "Linux Native".to_string(),
            };
            let install_dir_display = game
                .resolve_install_dir()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|| game.exe.to_string_lossy().into_owned());

            Some(GameDetailView {
                key: key.clone(),
                title: game.name.clone(),
                monogram: title_monogram(&game.name),
                slug: slug.clone(),
                gog_id: game.gog_id.clone().unwrap_or_default(),
                image_prefix: owned.and_then(|o| o.image.clone()),
                is_installed: true,
                is_running,
                running_online,
                is_launching,
                launch_phase_label,
                launch_progress_milli,
                launch_percent_label,
                os: game.os,
                supports_windows: owned.map(|o| o.works_on.windows).unwrap_or(true),
                supports_linux: owned
                    .map(|o| o.works_on.linux)
                    .unwrap_or(game.os == GameOs::Linux),
                runner_label,
                build_label,
                update_label,
                has_update,
                update_failed,
                install_dir_display,
                default_install_dir: ctx
                    .config
                    .resolve_install_container(slug, None)
                    .to_string_lossy()
                    .into_owned(),
                guards,
            })
        }
        GameKey::Library(id_str) => {
            let owned = find_owned_by_gog_id(ctx.cache, id_str)?;
            if let Some((slug, _)) = find_configured_by_gog_id(ctx.config, id_str) {
                return project_detail(
                    Some(&GameKey::Installed(slug.to_string())),
                    local_build,
                    ctx,
                );
            }
            let preferred_os = if owned.works_on.windows || !owned.works_on.linux {
                GameOs::Windows
            } else {
                GameOs::Linux
            };
            let guards = compute_action_guards(
                Some(&owned.slug),
                Some(id_str),
                false,
                ctx.logged_in,
                ctx.running,
                job,
            );
            Some(GameDetailView {
                key: key.clone(),
                title: owned.title.clone(),
                monogram: title_monogram(&owned.title),
                slug: owned.slug.clone(),
                gog_id: id_str.clone(),
                image_prefix: owned.image.clone(),
                is_installed: false,
                is_running: false,
                running_online: false,
                is_launching: false,
                launch_phase_label: String::new(),
                launch_progress_milli: 0,
                launch_percent_label: String::new(),
                os: preferred_os,
                supports_windows: owned.works_on.windows,
                supports_linux: owned.works_on.linux,
                runner_label: format_works_on(&owned.works_on),
                build_label: if owned.dlc_count > 0 {
                    format!("{} owned DLC(s) available", owned.dlc_count)
                } else {
                    "Not installed".to_string()
                },
                update_label: String::new(),
                has_update: false,
                update_failed: false,
                install_dir_display: String::new(),
                default_install_dir: ctx
                    .config
                    .resolve_install_container(&owned.slug, None)
                    .to_string_lossy()
                    .into_owned(),
                guards,
            })
        }
    }
}

pub fn parse_env_lines(text: &str) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    for (idx, raw_line) in text.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            return Err(format!(
                "invalid env line {}: expected KEY=VALUE, got '{line}'",
                idx + 1
            ));
        };
        let key = k.trim();
        if key.is_empty() {
            return Err(format!("invalid env line {}: empty variable name", idx + 1));
        }
        map.insert(key.to_string(), v.to_string());
    }
    Ok(map)
}

pub fn format_env_lines(env: &BTreeMap<String, String>) -> String {
    env.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn parse_args_lines(text: &str) -> Vec<String> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(ToString::to_string)
        .collect()
}

pub fn format_args_lines(args: &[String]) -> String {
    args.join("\n")
}

pub fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

pub fn format_speed(bps: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    let b = bps as f64;
    if b >= MIB {
        format!("{:.1} MiB/s", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB/s", b / KIB)
    } else {
        format!("{bps} B/s")
    }
}

pub fn format_eta(remaining_bytes: u64, bps: u64) -> String {
    if bps == 0 || remaining_bytes == 0 {
        return String::new();
    }
    let secs = remaining_bytes / bps;
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}h {m:02}m")
    } else if m > 0 {
        format!("{m}m {s:02}s")
    } else {
        format!("{s}s")
    }
}

pub fn phase_label(phase: DownloadPhase) -> &'static str {
    match phase {
        DownloadPhase::FetchingManifest => "Fetching manifest",
        DownloadPhase::PlanningDelta => "Checking installed files",
        DownloadPhase::Downloading => "Downloading",
        DownloadPhase::ExtractingSmallFiles => "Extracting files",
        DownloadPhase::Installing => "Installing update",
        DownloadPhase::Finalizing => "Finalizing",
        DownloadPhase::Completed => "Completed",
    }
}

/// Which Add Existing field a detection started from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetectSource {
    Dir,
    Exe,
}

/// Guesses the game OS when no metadata says it: a Wine prefix or a `.exe`
/// executable means Windows.
fn guess_os(has_prefix: bool, exe: Option<&Path>) -> GameOs {
    let is_exe = exe
        .and_then(|p| p.extension())
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("exe"));
    if has_prefix || is_exe {
        GameOs::Windows
    } else {
        GameOs::Linux
    }
}

/// An Add Existing detection result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddDetection {
    /// A GOG game the signed-in account owns: the draft to merge into the form.
    Found { draft: AddExistingDraft },
    /// Refused by the shared check, with the message to show.
    /// `exe_without_metadata`: an executable without GOG metadata, which may be
    /// a wrapper script for a game an earlier detection found.
    Refused {
        message: String,
        exe_without_metadata: bool,
    },
}

/// The Add Existing message for a refusal from the shared `nebula-core` check,
/// with how to fix it in the GUI.
pub fn add_refusal_text(e: &NebulaError) -> String {
    match e {
        NebulaError::LibraryNotSynced => format!("{e}: use Sign In, then Sync Library."),
        NebulaError::NotOwned { .. } => {
            format!("{e}. If you bought it recently, use Sync Library and try again.")
        }
        _ => e.to_string(),
    }
}

/// Add Existing auto-detection for a folder or an executable. Blocking (reads the
/// filesystem). Every entry point (Detect buttons and both Browse pickers) uses
/// this, so they produce the same result. It runs the shared check Save and CLI
/// `add` run (`require_addable_gog_game`, offline against `config_dir`'s auth
/// and library cache), so detection and Save can't disagree.
pub fn detect_add_existing(config_dir: &Path, source: DetectSource, path: &Path) -> AddDetection {
    let (dir, exe) = match source {
        DetectSource::Dir => (Some(path), None),
        DetectSource::Exe => (None, Some(path)),
    };
    match require_addable_gog_game(config_dir, dir, exe) {
        Ok(mut det) => {
            if source == DetectSource::Exe {
                det.primary_exe = Some(path.to_path_buf());
            }
            AddDetection::Found {
                draft: draft_from_detected(&det, detect_wine_prefix(path)),
            }
        }
        Err(e) => AddDetection::Refused {
            exe_without_metadata: source == DetectSource::Exe
                && matches!(e, NebulaError::NotAGogGame { .. }),
            message: add_refusal_text(&e),
        },
    }
}

fn draft_from_detected(
    detected: &DetectedGogInstall,
    detected_prefix: Option<PathBuf>,
) -> AddExistingDraft {
    let name = detected.name.clone().unwrap_or_default();
    let slug = if !name.is_empty() {
        slugify_game_name(&name)
    } else {
        String::new()
    };
    let exe_path = detected.primary_exe.clone();
    let os = detected
        .os
        .unwrap_or_else(|| guess_os(detected_prefix.is_some(), exe_path.as_deref()));
    let os_label = match os {
        GameOs::Windows => "Windows",
        GameOs::Linux => "Linux",
    };
    // The GOG ID is never shown: name the game instead.
    let summary = if !name.is_empty() {
        format!("Detected {name} ({os_label})")
    } else {
        format!("Detected a GOG game ({os_label})")
    };
    AddExistingDraft {
        slug,
        name,
        os,
        dir: detected.install_dir.to_string_lossy().into_owned(),
        exe: exe_path
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default(),
        prefix: detected_prefix
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default(),
        working_dir: detected
            .working_dir
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default(),
        args: String::new(),
        detected_summary: summary,
    }
}

#[cfg(test)]
pub(crate) fn sample_game(
    name: &str,
    gog_id: Option<&str>,
    os: GameOs,
    exe: PathBuf,
) -> GameConfig {
    GameConfig {
        name: name.into(),
        gog_id: gog_id.map(str::to_string),
        os,
        exe,
        prefix: PathBuf::new(),
        install_dir: None,
        working_dir: None,
        use_wayland: None,
        args: vec![],
        env: BTreeMap::new(),
    }
}

#[cfg(test)]
pub(crate) fn sample_job(slug: &str, kind: JobKind) -> JobRef {
    JobRef {
        slug: slug.into(),
        gog_id: Some("1456460669".into()),
        title: "Baldur's Gate 3".into(),
        kind,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;

    use nebula_core::config::{AppConfig, GameOs};
    use nebula_core::downloader::DownloadPhase;
    use nebula_core::library::{LibraryCache, OwnedGame, UpdateCheckStatus, WorksOn};
    use nebula_core::manifest::DetectedGogInstall;

    use super::*;

    fn sample_cache() -> LibraryCache {
        LibraryCache {
            synced_at: 1000,
            user_id: None,
            games: vec![
                OwnedGame {
                    id: 1456460669,
                    title: "Baldur's Gate 3".into(),
                    slug: "baldurs_gate_iii".into(),
                    image: Some("//images-1.gog-statics.com/bg3".into()),
                    works_on: WorksOn {
                        windows: true,
                        mac: true,
                        linux: false,
                    },
                    dlc_count: 1,
                },
                OwnedGame {
                    id: 1207666373,
                    title: "Baldur's Gate II: Enhanced Edition".into(),
                    slug: "baldurs_gate_2_ee".into(),
                    image: Some("//images-2.gog-statics.com/bg2".into()),
                    works_on: WorksOn {
                        windows: true,
                        mac: true,
                        linux: true,
                    },
                    dlc_count: 0,
                },
            ],
            owned_ids: vec![1456460669, 1207666373],
        }
    }

    #[test]
    fn test_default_tab_selects_installed_only_when_configured_game_exists_on_disk() {
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        assert_eq!(default_tab(&cfg), GameTab::Library);

        cfg.add_game(
            "missing".into(),
            sample_game(
                "Missing Game",
                Some("999"),
                GameOs::Windows,
                PathBuf::from("/nonexistent/path/game.exe"),
            ),
        );
        assert_eq!(default_tab(&cfg), GameTab::Library);

        let tmp = std::env::temp_dir().join(format!("nebula_gui_tab_{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let exe = tmp.join("real.exe");
        std::fs::write(&exe, b"ok").unwrap();
        cfg.add_game(
            "real".into(),
            sample_game("Real Game", None, GameOs::Linux, exe),
        );
        assert_eq!(default_tab(&cfg), GameTab::Installed);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_project_rows_merges_filters_sorts_and_marks_badges() {
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Windows,
                PathBuf::from("/games/bg3.exe"),
            ),
        );
        cfg.add_game(
            "local".into(),
            sample_game(
                "AAA Non-GOG",
                None,
                GameOs::Linux,
                PathBuf::from("/games/local"),
            ),
        );
        let cache = sample_cache();
        let mut updates = HashMap::new();
        updates.insert(
            "bg3".to_string(),
            UpdateCheckRecord::Checked(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "100".into(),
                latest_build_id: "200".into(),
                latest_version_name: "Patch9".into(),
            }),
        );
        let mut running = HashMap::new();
        running.insert("local".to_string(), RunningGameStatus::running(false));
        let ctx = ProjectionContext {
            config: &cfg,
            cache: Some(&cache),
            updates: &updates,
            running: &running,
            active_job: None,
            logged_in: true,
        };

        let inst_rows = project_rows(GameTab::Installed, "", &ctx);
        assert_eq!(inst_rows.len(), 2);
        assert_eq!(inst_rows[0].title, "AAA Non-GOG");
        assert!(inst_rows[0].is_running);
        assert_eq!(inst_rows[1].title, "Baldur's Gate 3");
        assert!(inst_rows[1].has_update);

        let lib_rows = project_rows(GameTab::Library, "", &ctx);
        assert_eq!(lib_rows.len(), 2);
        let bg3_lib = lib_rows
            .iter()
            .find(|r| r.title == "Baldur's Gate 3")
            .unwrap();
        assert!(bg3_lib.is_installed);
        assert!(bg3_lib.has_update);
        let bg2_lib = lib_rows
            .iter()
            .find(|r| r.title == "Baldur's Gate II: Enhanced Edition")
            .unwrap();
        assert!(!bg2_lib.is_installed);
        assert_eq!(bg2_lib.os_badge, "Win/Linux");

        let search = |query: &str| project_rows(GameTab::Library, query, &ctx);
        let search_rows = search("enhanced");
        assert_eq!(search_rows.len(), 1);
        assert_eq!(search_rows[0].title, "Baldur's Gate II: Enhanced Edition");
        // The GOG ID is never shown, so search doesn't match it either.
        assert!(search("1207666373").is_empty());
    }

    #[test]
    fn test_launch_progress_projects_while_starting_and_clears_when_running() {
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Windows,
                PathBuf::from("/games/bg3.exe"),
            ),
        );
        let updates = HashMap::new();
        let mut running = HashMap::new();
        running.insert(
            "bg3".to_string(),
            RunningGameStatus {
                online: true,
                launch_phase: LaunchPhase::StartingProton,
            },
        );
        let ctx = ProjectionContext {
            config: &cfg,
            cache: None,
            updates: &updates,
            running: &running,
            active_job: None,
            logged_in: true,
        };

        let rows = project_rows(GameTab::Installed, "", &ctx);
        assert_eq!(rows[0].status_label, "Starting 60%");

        let detail = project_detail(Some(&GameKey::Installed("bg3".into())), None, &ctx).unwrap();
        assert!(detail.is_running);
        assert!(detail.is_launching);
        assert_eq!(detail.launch_progress_milli, 600);
        assert_eq!(detail.launch_percent_label, "60%");
        assert_eq!(detail.launch_phase_label, "Starting Proton environment...");

        // Once Running is reached, is_launching clears cleanly
        running.insert("bg3".to_string(), RunningGameStatus::running(true));
        let ctx_live = ProjectionContext {
            config: &cfg,
            cache: None,
            updates: &updates,
            running: &running,
            active_job: None,
            logged_in: true,
        };
        let rows_live = project_rows(GameTab::Installed, "", &ctx_live);
        assert_eq!(rows_live[0].status_label, "Running (Online)");

        let detail_live =
            project_detail(Some(&GameKey::Installed("bg3".into())), None, &ctx_live).unwrap();
        assert!(detail_live.is_running);
        assert!(!detail_live.is_launching);
        assert_eq!(detail_live.launch_progress_milli, 0);
    }

    #[test]
    fn test_a_job_shows_on_its_game_and_blocks_other_jobs() {
        let mut config = AppConfig::default_for_host();
        config.games.clear();
        for (slug, gog_id) in [("bg3", "1456460669"), ("other", "42")] {
            let game = sample_game(slug, Some(gog_id), GameOs::Linux, "/none".into());
            config.add_game(slug.into(), game);
        }
        let progress = DownloadProgress {
            phase: DownloadPhase::Downloading,
            bytes_downloaded: 129,
            bytes_to_download: 1000,
            ..DownloadProgress::default()
        };
        let job = JobView::from_progress(sample_job("bg3", JobKind::Update), &progress, 0);
        let cache = sample_cache();
        let ctx = ProjectionContext {
            config: &config,
            cache: Some(&cache),
            updates: &HashMap::new(),
            running: &HashMap::new(),
            active_job: Some(&job),
            logged_in: true,
        };

        let labels = |tab| -> Vec<String> {
            let rows = project_rows(tab, "", &ctx);
            rows.into_iter().map(|row| row.status_label).collect()
        };
        assert_eq!(labels(GameTab::Installed), ["Updating 12%", "Installed"]);
        assert_eq!(labels(GameTab::Library), ["Updating 12%", "Not installed"]);

        let guards = |key| project_detail(Some(&key), None, &ctx).unwrap().guards;
        assert!(!guards(GameKey::Installed("bg3".into())).can_play_offline);
        let other = guards(GameKey::Installed("other".into()));
        assert!(other.can_play_offline && !other.can_update);
        assert!(!guards(GameKey::Library("1207666373".into())).can_install);
    }

    #[test]
    fn test_launch_names_the_download_and_shows_no_percentage() {
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Windows,
                PathBuf::from("/games/bg3.exe"),
            ),
        );
        let updates = HashMap::new();
        for (step, label) in [
            (
                RuntimeStep::Downloading("GE-Proton11-20".into()),
                "Downloading GE-Proton11-20...",
            ),
            (
                RuntimeStep::Installing("GE-Proton11-20".into()),
                "Installing GE-Proton11-20...",
            ),
        ] {
            let running = HashMap::from([(
                "bg3".to_string(),
                RunningGameStatus {
                    online: true,
                    launch_phase: LaunchPhase::PreparingRuntime(step),
                },
            )]);
            let ctx = ProjectionContext {
                config: &cfg,
                cache: None,
                updates: &updates,
                running: &running,
                active_job: None,
                logged_in: true,
            };
            let detail =
                project_detail(Some(&GameKey::Installed("bg3".into())), None, &ctx).unwrap();
            assert!(detail.is_launching);
            assert_eq!(detail.launch_phase_label, label);
            assert_eq!(detail.launch_percent_label, "");
            let rows = project_rows(GameTab::Installed, "", &ctx);
            assert_eq!(rows[0].status_label, "Starting...");
        }
    }

    #[test]
    fn test_update_failed_badge_and_parallel_setting_validation() {
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Windows,
                PathBuf::from("/games/bg3.exe"),
            ),
        );
        let mut updates = HashMap::new();
        updates.insert(
            "bg3".to_string(),
            UpdateCheckRecord::Failed("network unreachable".into()),
        );
        let running = HashMap::new();
        let ctx = ProjectionContext {
            config: &cfg,
            cache: None,
            updates: &updates,
            running: &running,
            active_job: None,
            logged_in: true,
        };
        let rows = project_rows(GameTab::Installed, "", &ctx);
        assert!(rows[0].update_failed);
        assert!(!rows[0].has_update);
        assert_eq!(rows[0].status_label, "Update check failed");

        let detail = project_detail(Some(&GameKey::Installed("bg3".into())), None, &ctx).unwrap();
        assert!(detail.update_failed);
        assert!(!detail.has_update);
        assert!(detail.update_label.contains("network unreachable"));

        assert_eq!(parse_parallel_update_checks("4"), Ok(4));
        assert_eq!(parse_parallel_update_checks("16"), Ok(16));
        assert!(parse_parallel_update_checks("0").is_err());
        assert!(parse_parallel_update_checks("17").is_err());
        assert!(parse_parallel_update_checks("abc").is_err());
    }

    #[test]
    fn test_parse_ipv4_timeout() {
        for (raw, ms) in [("100", 100), (" 1000 ", 1000), ("5000", 5000)] {
            assert_eq!(parse_ipv4_timeout_ms(raw), Ok(ms));
        }
        for raw in ["99", "5001", "", "-1", "1.5", "1s"] {
            let error = parse_ipv4_timeout_ms(raw).unwrap_err();
            assert!(error.contains("100") && error.contains("5000"), "{error}");
        }
    }

    #[test]
    fn test_bidirectional_action_guards() {
        let mut running: HashMap<String, RunningGameStatus> = HashMap::new();
        running.insert("bg3".into(), RunningGameStatus::running(true));

        let g_running =
            compute_action_guards(Some("bg3"), Some("1456460669"), true, true, &running, None);
        assert!(!g_running.can_play_online);
        assert!(!g_running.can_play_offline);
        assert!(g_running.can_stop);
        assert!(!g_running.can_update);
        assert!(!g_running.can_verify);
        assert!(!g_running.can_install);
        assert!(!g_running.can_edit_launch_options);
        assert!(!g_running.can_remove);

        let g_other = compute_action_guards(Some("bg2"), None, true, true, &running, None);
        assert!(!g_other.can_play_online);
        assert!(g_other.can_play_offline);
        assert!(g_other.can_update);
        assert!(g_other.can_edit_launch_options);

        let job = sample_job("bg3", JobKind::Update);
        let empty_running = HashMap::new();
        let g_busy = compute_action_guards(
            Some("bg3"),
            Some("1456460669"),
            true,
            true,
            &empty_running,
            Some(&job),
        );
        assert!(!g_busy.can_play_online);
        assert!(!g_busy.can_play_offline);
        assert!(!g_busy.can_update);
        assert!(!g_busy.can_verify);
        assert!(!g_busy.can_edit_launch_options);
        assert!(!g_busy.can_remove);

        let g_other_busy =
            compute_action_guards(Some("bg2"), None, true, true, &empty_running, Some(&job));
        assert!(g_other_busy.can_play_online);
        assert!(g_other_busy.can_play_offline);
        assert!(!g_other_busy.can_update);
        assert!(!g_other_busy.can_verify);
        assert!(!g_other_busy.can_install);
        assert!(g_other_busy.can_edit_launch_options);

        // Signed out: Play (online), Install, Update, and Verify are disabled while offline play & options stay enabled
        let g_signed_out_inst = compute_action_guards(
            Some("bg3"),
            Some("1456460669"),
            true,
            false,
            &empty_running,
            None,
        );
        assert!(!g_signed_out_inst.can_play_online);
        assert!(!g_signed_out_inst.can_update);
        assert!(!g_signed_out_inst.can_verify);
        assert!(g_signed_out_inst.can_play_offline);
        assert!(g_signed_out_inst.can_edit_launch_options);

        let g_signed_out_lib = compute_action_guards(
            Some("bg2"),
            Some("1207666373"),
            false,
            false,
            &empty_running,
            None,
        );
        assert!(!g_signed_out_lib.can_install);
    }

    #[test]
    fn test_env_and_args_parsing_rejects_malformed_lines() {
        let env = parse_env_lines("# comment\n\nMANGOHUD=1\nFOO=bar=baz\n").unwrap();
        assert_eq!(env.get("MANGOHUD").map(String::as_str), Some("1"));
        assert_eq!(env.get("FOO").map(String::as_str), Some("bar=baz"));
        assert_eq!(format_env_lines(&env), "FOO=bar=baz\nMANGOHUD=1");

        assert!(parse_env_lines("NO_EQUALS_HERE").is_err());
        assert!(parse_env_lines("=empty_key").is_err());

        let args = parse_args_lines("--skip-launcher\n  -vulkan  \n\n");
        assert_eq!(args, vec!["--skip-launcher", "-vulkan"]);
        assert_eq!(format_args_lines(&args), "--skip-launcher\n-vulkan");
    }

    #[test]
    fn test_job_view_shows_checked_bytes() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let view = JobView::from_progress(
            sample_job("bg3", JobKind::Update),
            &DownloadProgress {
                phase: DownloadPhase::PlanningDelta,
                bytes_checked: 25 * GIB,
                bytes_to_check: 100 * GIB,
                ..DownloadProgress::default()
            },
            0,
        );
        assert_eq!(view.phase_label, "Checking installed files");
        assert_eq!(view.progress_fraction_milli, 250);
        assert_eq!(view.bytes_label, "25.00 GiB / 100.00 GiB");
        assert!(view.can_cancel);
    }

    #[test]
    fn test_job_view_shows_how_far_installing_an_update_is() {
        let view = JobView::from_progress(
            sample_job("bg3", JobKind::Update),
            &DownloadProgress {
                phase: DownloadPhase::Installing,
                in_critical_phase: true,
                bytes_downloaded: 1000,
                bytes_to_download: 1000,
                bytes_installed: 512,
                bytes_to_install: 2048,
                ..DownloadProgress::default()
            },
            0,
        );
        assert_eq!(view.phase_label, "Installing update");
        assert_eq!(view.progress_fraction_milli, 250);
        assert_eq!(
            view.bytes_label,
            format!("{} / {}", format_bytes(512), format_bytes(2048))
        );
        assert!(!view.can_cancel);
    }

    #[test]
    fn test_format_bytes_speed_eta_and_draft_from_detected() {
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024 * 1024 * 2), "2.00 MiB");
        assert_eq!(format_speed(1024 * 1024 * 15), "15.0 MiB/s");
        assert_eq!(format_eta(1000, 0), "");
        assert_eq!(format_eta(125 * 1024, 1024), "2m 05s");
        assert_eq!(phase_label(DownloadPhase::Downloading), "Downloading");

        let detected = DetectedGogInstall {
            gog_id: Some("1456460669".into()),
            name: Some("Baldur's Gate 3".into()),
            install_dir: PathBuf::from("/pfx/drive_c/Games/BG3"),
            os: Some(GameOs::Windows),
            primary_exe: Some(PathBuf::from("/pfx/drive_c/Games/BG3/bin/bg3_dx11.exe")),
            working_dir: Some(PathBuf::from("/pfx/drive_c/Games/BG3/bin")),
        };
        let draft = draft_from_detected(&detected, Some(PathBuf::from("/pfx")));
        assert_eq!(draft.slug, "baldurs-gate-3");
        assert_eq!(draft.name, "Baldur's Gate 3");
        assert_eq!(draft.prefix, "/pfx");
        // The GOG ID is never shown: the summary names the game instead, with display OS labels.
        assert_eq!(draft.detected_summary, "Detected Baldur's Gate 3 (Windows)");
        assert_eq!(draft.os, GameOs::Windows);

        let linux_detected = DetectedGogInstall {
            gog_id: Some("1207658924".into()),
            name: Some("Test Quest".into()),
            install_dir: PathBuf::from("/games/test-quest"),
            os: Some(GameOs::Linux),
            primary_exe: Some(PathBuf::from("/games/test-quest/start.sh")),
            working_dir: Some(PathBuf::from("/games/test-quest")),
        };
        let linux_draft = draft_from_detected(&linux_detected, None);
        assert_eq!(linux_draft.detected_summary, "Detected Test Quest (Linux)");
        assert_eq!(linux_draft.os, GameOs::Linux);
    }

    #[test]
    fn test_add_existing_and_launch_options_draft_to_game_config() {
        let add_draft = AddExistingDraft {
            slug: String::new(),
            name: "  Baldur's Gate 3  ".into(),
            os: GameOs::Windows,
            dir: "/games/bg3".into(),
            exe: " /games/bg3/bin/bg3.exe ".into(),
            prefix: " /pfx ".into(),
            working_dir: " /games/bg3/bin ".into(),
            args: "--skip-launcher\n-vulkan\n".into(),
            detected_summary: String::new(),
        };
        let (slug, cfg) = add_draft
            .to_game_config(Some("1456460669".into()), Some(PathBuf::from("/games/bg3")))
            .unwrap();
        assert_eq!(slug, "baldurs-gate-3");
        assert_eq!(cfg.name, "Baldur's Gate 3");
        assert_eq!(cfg.gog_id.as_deref(), Some("1456460669"));
        assert_eq!(cfg.install_dir, Some(PathBuf::from("/games/bg3")));
        assert_eq!(cfg.args, vec!["--skip-launcher", "-vulkan"]);

        let empty_name = AddExistingDraft {
            name: "   ".into(),
            ..add_draft.clone()
        };
        assert_eq!(
            empty_name.to_game_config(None, None).unwrap_err(),
            "Game name is required."
        );

        // LaunchOptionsDraft preserves unchanged args/env verbatim (including whitespace/empty
        // elements) and preserves the stored GOG ID.
        let mut existing_env = BTreeMap::new();
        existing_env.insert("TRAIL".into(), "val_with_space  ".into());
        let existing = GameConfig {
            install_dir: Some(PathBuf::from("/games/bg3")),
            args: vec!["--flag".into(), String::new(), " spaced ".into()],
            env: existing_env.clone(),
            ..sample_game(
                "Old Name",
                Some("1456460669"),
                GameOs::Linux,
                PathBuf::from("/games/bg3/start.sh"),
            )
        };
        let mut edit = LaunchOptionsDraft::from_game("bg3", &existing, true);
        edit.name = "Renamed".into();
        let mut moved_on_disk = existing.clone();
        moved_on_disk.install_dir = Some(PathBuf::from("/games/bg3-moved"));
        let updated = edit.to_game_config(&moved_on_disk).unwrap();
        assert_eq!(updated.name, "Renamed");
        assert_eq!(updated.gog_id.as_deref(), Some("1456460669"));
        assert_eq!(
            updated.install_dir.as_deref(),
            Some(Path::new("/games/bg3-moved"))
        );
        assert_eq!(updated.args, existing.args);
        assert_eq!(updated.env, existing_env);

        // Changing args/env re-parses them and validates malformed env lines.
        edit.args = "--new-flag\n".into();
        edit.env = "MANGOHUD=1\n".into();
        let reparsed = edit.to_game_config(&existing).unwrap();
        assert_eq!(reparsed.args, vec!["--new-flag"]);
        assert_eq!(reparsed.env.get("MANGOHUD").map(String::as_str), Some("1"));

        edit.env = "BROKEN_LINE".into();
        assert!(edit.to_game_config(&existing).is_err());

        edit.name = "  ".into();
        assert_eq!(
            edit.to_game_config(&existing).unwrap_err(),
            "Game name cannot be empty."
        );
    }

    #[test]
    fn test_wayland_draft_fields_and_mode_mapping() {
        assert_eq!(wayland_mode_from_override(None), 0);
        assert_eq!(wayland_mode_from_override(Some(true)), 1);
        assert_eq!(wayland_mode_from_override(Some(false)), 2);
        assert_eq!(wayland_override_from_mode(0), None);
        assert_eq!(wayland_override_from_mode(1), Some(true));
        assert_eq!(wayland_override_from_mode(2), Some(false));
        assert_eq!(wayland_override_from_mode(99), None);

        let mut cfg = AppConfig::default_for_host();
        assert!(!RunnerSettingsDraft::from_config(&cfg).use_wayland);
        cfg.runner.use_wayland = true;
        assert!(RunnerSettingsDraft::from_config(&cfg).use_wayland);

        let existing = GameConfig {
            use_wayland: Some(false),
            ..sample_game(
                "BG3",
                Some("1456460669"),
                GameOs::Windows,
                PathBuf::from("/games/bg3/bin/bg3_dx11.exe"),
            )
        };
        let mut draft = LaunchOptionsDraft::from_game("bg3", &existing, cfg.runner.use_wayland);
        assert_eq!(draft.use_wayland, Some(false));
        assert!(draft.global_use_wayland);

        draft.use_wayland = Some(true);
        let updated = draft.to_game_config(&existing).unwrap();
        assert_eq!(updated.use_wayland, Some(true));

        draft.use_wayland = None;
        let cleared = draft.to_game_config(&existing).unwrap();
        assert_eq!(cleared.use_wayland, None);
    }
}
