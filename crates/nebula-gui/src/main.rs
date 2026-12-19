mod covers;
mod state;
mod worker;

use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use clap::Parser;
use nebula_core::auth::authorization_url;
use nebula_core::config::{default_cache_dir, default_config_dir, GameOs};
use slint::{
    CloseRequestResponse, ComponentHandle, Image, Model, ModelRc, Rgba8Pixel, SharedPixelBuffer,
    SharedString, VecModel,
};
use tracing_subscriber::EnvFilter;

use crate::covers::DecodedCover;
use crate::state::{
    AddExistingDraft, BannerMessage, GameKey, JobView, LaunchOptionsDraft, RunnerSettingsDraft,
    TabKind,
};
use crate::worker::{spawn_worker, ModalKind, PickerTarget, UiCommand, UiSink, UiSnapshot};

slint::include_modules!();

#[derive(Parser)]
#[command(
    name = "gog-nebula-gui",
    version,
    about = "Minimalist native Linux GOG desktop launcher (Slint software renderer)"
)]
struct GuiCli {
    /// Override configuration directory (defaults to $XDG_CONFIG_HOME/gog-nebula)
    #[arg(long)]
    config_dir: Option<PathBuf>,
}

fn reconcile_install_dir_override(
    selection_changed: bool,
    current_input: &str,
    prev_default: Option<&str>,
    new_default: &str,
) -> Option<String> {
    if selection_changed {
        return Some(new_default.to_string());
    }
    if prev_default != Some(new_default) {
        let still_using_default = current_input.is_empty() || prev_default == Some(current_input);
        if still_using_default {
            return Some(new_default.to_string());
        }
    }
    None
}

struct SlintUiSink {
    weak: slint::Weak<MainWindow>,
    last_cover_gen: Arc<AtomicU64>,
    last_selected_key: Arc<Mutex<Option<String>>>,
    last_default_install_dir: Arc<Mutex<Option<String>>>,
}

impl SlintUiSink {
    fn new(weak: slint::Weak<MainWindow>) -> Self {
        Self {
            weak,
            last_cover_gen: Arc::new(AtomicU64::new(0)),
            last_selected_key: Arc::new(Mutex::new(None)),
            last_default_install_dir: Arc::new(Mutex::new(None)),
        }
    }
}

impl UiSink for SlintUiSink {
    fn push_snapshot(&self, snap: UiSnapshot) {
        let weak = self.weak.clone();
        let last_sel = self.last_selected_key.clone();
        let last_default_dir = self.last_default_install_dir.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            ui.set_active_tab(match snap.tab {
                TabKind::Installed => 0,
                TabKind::Library => 1,
            });
            ui.set_installed_count(snap.installed_count as i32);
            ui.set_library_count(snap.library_count as i32);

            let rows: Vec<SlintGameRow> = snap
                .rows
                .into_iter()
                .map(|r| SlintGameRow {
                    key: SharedString::from(r.key.encode()),
                    title: SharedString::from(r.title),
                    slug: SharedString::from(r.slug),
                    gog_id: SharedString::from(r.gog_id),
                    os_badge: SharedString::from(r.os_badge),
                    is_installed: r.is_installed,
                    is_running: r.is_running,
                    has_update: r.has_update,
                    update_failed: r.update_failed,
                    status_label: SharedString::from(r.status_label),
                })
                .collect();
            let existing = ui.get_game_rows();
            if let Some(vec_model) = existing.as_any().downcast_ref::<VecModel<SlintGameRow>>() {
                vec_model.set_vec(rows);
            } else {
                let model = Rc::new(VecModel::from(rows));
                ui.set_game_rows(ModelRc::from(model));
            }

            let sel_encoded = snap.selected_key.as_ref().map(GameKey::encode);
            ui.set_selected_key(SharedString::from(sel_encoded.as_deref().unwrap_or("")));

            let selection_changed = {
                let mut guard = last_sel.lock().unwrap();
                if *guard != sel_encoded {
                    *guard = sel_encoded;
                    true
                } else {
                    false
                }
            };

            ui.set_logged_in(snap.auth.logged_in);
            ui.set_auth_username(SharedString::from(snap.auth.username));
            ui.set_auth_user_id(SharedString::from(snap.auth.user_id));
            ui.set_auth_token_status(SharedString::from(snap.auth.token_status));
            ui.set_syncing_library(snap.syncing_library);
            ui.set_checking_updates(snap.checking_updates);
            ui.set_has_active_work(snap.has_active_work);
            ui.set_footer_status(SharedString::from(snap.footer_status));

            if let Some(d) = snap.detail {
                ui.set_has_selection(true);
                ui.set_detail_title(SharedString::from(d.title));
                ui.set_detail_monogram(SharedString::from(d.monogram));
                ui.set_detail_slug(SharedString::from(d.slug));
                ui.set_detail_gog_id(SharedString::from(d.gog_id));
                ui.set_detail_is_installed(d.is_installed);
                ui.set_detail_is_running(d.is_running);
                ui.set_detail_running_online(d.running_online);
                ui.set_detail_is_launching(d.is_launching);
                ui.set_detail_launch_phase(SharedString::from(d.launch_phase_label));
                ui.set_detail_launch_fraction_milli(d.launch_progress_milli);
                ui.set_detail_runner_label(SharedString::from(d.runner_label));
                ui.set_detail_build_label(SharedString::from(d.build_label));
                ui.set_detail_update_label(SharedString::from(d.update_label));
                ui.set_detail_has_update(d.has_update);
                ui.set_detail_update_failed(d.update_failed);
                ui.set_detail_install_dir(SharedString::from(d.install_dir_display));
                ui.set_detail_supports_windows(d.supports_windows);
                ui.set_detail_supports_linux(d.supports_linux);

                ui.set_can_play_online(d.guards.can_play_online);
                ui.set_can_play_offline(d.guards.can_play_offline);
                ui.set_can_stop(d.guards.can_stop);
                ui.set_can_update(d.guards.can_update);
                ui.set_can_verify(d.guards.can_verify);
                ui.set_can_install(d.guards.can_install);
                ui.set_can_edit_launch_options(d.guards.can_edit_launch_options);

                if !d.is_installed {
                    let mut prev_default = last_default_dir.lock().unwrap();
                    if selection_changed {
                        ui.set_install_is_linux(d.os == GameOs::Linux);
                    }
                    let current_input = ui.get_install_dir_override().to_string();
                    if let Some(updated) = reconcile_install_dir_override(
                        selection_changed,
                        &current_input,
                        prev_default.as_deref(),
                        &d.default_install_dir,
                    ) {
                        ui.set_install_dir_override(SharedString::from(updated));
                    }
                    *prev_default = Some(d.default_install_dir);
                } else {
                    *last_default_dir.lock().unwrap() = None;
                }
            } else {
                *last_default_dir.lock().unwrap() = None;
                ui.set_has_selection(false);
                ui.set_detail_is_launching(false);
                ui.set_has_cover(false);
                ui.set_cover_image(Image::default());
            }
        });
    }

    fn push_cover(&self, generation: u64, cover: Option<DecodedCover>) {
        let prev = self.last_cover_gen.fetch_max(generation, Ordering::SeqCst);
        if generation < prev {
            return;
        }
        let weak = self.weak.clone();
        let gen_tracker = self.last_cover_gen.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if generation < gen_tracker.load(Ordering::SeqCst) {
                return;
            }
            let Some(ui) = weak.upgrade() else {
                return;
            };
            match cover {
                Some(c) => {
                    let buffer = SharedPixelBuffer::<Rgba8Pixel>::clone_from_slice(
                        &c.rgba, c.width, c.height,
                    );
                    ui.set_cover_image(Image::from_rgba8(buffer));
                    ui.set_has_cover(true);
                }
                None => {
                    ui.set_has_cover(false);
                    ui.set_cover_image(Image::default());
                }
            }
        });
    }

    fn push_job(&self, job: Option<JobView>) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            match job {
                Some(j) => {
                    ui.set_has_active_job(true);
                    ui.set_job_heading(SharedString::from(format!(
                        "{} {}",
                        j.kind.verb(),
                        j.title
                    )));
                    ui.set_job_phase(SharedString::from(j.phase_label));
                    ui.set_job_fraction_milli(j.progress_fraction_milli);
                    ui.set_job_bytes_label(SharedString::from(j.bytes_label));
                    ui.set_job_speed_label(SharedString::from(j.speed_label));
                    ui.set_job_eta_label(SharedString::from(j.eta_label));
                    ui.set_job_concurrency_label(SharedString::from(j.concurrency_label));
                }
                None => {
                    ui.set_has_active_job(false);
                }
            }
        });
    }

    fn push_banner(&self, banner: BannerMessage) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            ui.set_banner_is_error(banner.is_error);
            ui.set_banner_text(SharedString::from(banner.text));
            ui.set_banner_visible(true);
        });
    }

    fn push_add_draft(&self, draft: AddExistingDraft) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            ui.set_add_dir(SharedString::from(draft.dir));
            ui.set_add_exe(SharedString::from(draft.exe));
            ui.set_add_slug(SharedString::from(draft.slug));
            ui.set_add_name(SharedString::from(draft.name));
            ui.set_add_gog_id(SharedString::from(draft.gog_id));
            ui.set_add_is_linux(draft.os == GameOs::Linux);
            ui.set_add_prefix(SharedString::from(draft.prefix));
            ui.set_add_working_dir(SharedString::from(draft.working_dir));
            ui.set_add_detected_summary(SharedString::from(draft.detected_summary));
        });
    }

    fn push_launch_options(&self, draft: LaunchOptionsDraft) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            ui.set_launch_slug(SharedString::from(draft.slug));
            ui.set_launch_name(SharedString::from(draft.name));
            ui.set_launch_gog_id(SharedString::from(draft.gog_id));
            ui.set_launch_is_linux(draft.os == GameOs::Linux);
            ui.set_launch_exe(SharedString::from(draft.exe));
            ui.set_launch_prefix(SharedString::from(draft.prefix));
            ui.set_launch_install_dir(SharedString::from(draft.install_dir));
            ui.set_launch_working_dir(SharedString::from(draft.working_dir));
            ui.set_launch_args(SharedString::from(draft.args));
            ui.set_launch_env(SharedString::from(draft.env));
            ui.set_launch_error_text(SharedString::new());
            ui.set_launch_modal_open(true);
        });
    }

    fn push_runner_settings(&self, draft: RunnerSettingsDraft) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            ui.set_runner_umu_path(SharedString::from(draft.umu_path));
            ui.set_runner_proton_path(SharedString::from(draft.proton_path));
            ui.set_runner_install_root(SharedString::from(draft.install_root));
            ui.set_runner_env(SharedString::from(draft.env));
            ui.set_runner_auto_check_updates(draft.auto_check_updates);
            ui.set_runner_max_parallel_update_checks(SharedString::from(
                draft.max_parallel_update_checks,
            ));
            ui.set_runner_error_text(SharedString::new());
            ui.set_runner_modal_open(true);
        });
    }

    fn push_picked_path(&self, target: PickerTarget, path: String) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let s = SharedString::from(path);
            match target {
                PickerTarget::InstallDir => ui.set_install_dir_override(s),
                PickerTarget::AddDir => ui.set_add_dir(s),
                PickerTarget::AddExe => ui.set_add_exe(s),
                PickerTarget::AddPrefix => ui.set_add_prefix(s),
                PickerTarget::LaunchExe => ui.set_launch_exe(s),
                PickerTarget::LaunchWorkingDir => ui.set_launch_working_dir(s),
                PickerTarget::LaunchPrefix => ui.set_launch_prefix(s),
                PickerTarget::RunnerUmuPath => ui.set_runner_umu_path(s),
                PickerTarget::RunnerInstallRoot => ui.set_runner_install_root(s),
            }
        });
    }

    fn push_modal_error(&self, modal: ModalKind, message: String) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let s = SharedString::from(message);
            match modal {
                ModalKind::Login => ui.set_login_error_text(s),
                ModalKind::AddExisting => ui.set_add_error_text(s),
                ModalKind::LaunchOptions => ui.set_launch_error_text(s),
                ModalKind::RunnerSettings => ui.set_runner_error_text(s),
            }
        });
    }

    fn push_modal_closed(&self, modal: ModalKind) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            match modal {
                ModalKind::Login => {
                    ui.set_login_modal_open(false);
                    ui.set_login_code_input(SharedString::new());
                    ui.set_login_error_text(SharedString::new());
                }
                ModalKind::AddExisting => {
                    ui.set_add_modal_open(false);
                    ui.set_add_error_text(SharedString::new());
                }
                ModalKind::LaunchOptions => {
                    ui.set_launch_modal_open(false);
                    ui.set_launch_error_text(SharedString::new());
                }
                ModalKind::RunnerSettings => {
                    ui.set_runner_modal_open(false);
                    ui.set_runner_error_text(SharedString::new());
                }
            }
        });
    }

    fn push_login_busy(&self, busy: bool) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                ui.set_login_submitting(busy);
            }
        });
    }

    fn push_confirm_close(&self) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                ui.set_shutting_down(false);
                ui.set_confirm_close_open(true);
            }
        });
    }

    fn push_quit_ready(&self) {
        let _ = slint::invoke_from_event_loop(|| {
            let _ = slint::quit_event_loop();
        });
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

fn main() {
    init_tracing();
    let cli = GuiCli::parse();
    let config_dir = cli.config_dir.unwrap_or_else(default_config_dir);
    let cache_dir = default_cache_dir();

    let ui = MainWindow::new().expect("failed to initialize Slint MainWindow");
    ui.set_auth_url(SharedString::from(authorization_url()));

    let sink: Arc<dyn UiSink> = Arc::new(SlintUiSink::new(ui.as_weak()));
    let cmd_tx = spawn_worker(config_dir, cache_dir, sink);

    // Wire UI callbacks -> worker commands
    {
        let tx = cmd_tx.clone();
        ui.on_tab_changed(move |idx| {
            let tab = if idx == 0 {
                TabKind::Installed
            } else {
                TabKind::Library
            };
            let _ = tx.send(UiCommand::SetTab(tab));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_search_changed(move |q| {
            let _ = tx.send(UiCommand::SetSearch(q.to_string()));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_game_selected(move |key| {
            if let Some(decoded) = GameKey::decode(&key) {
                let _ = tx.send(UiCommand::SelectGame(decoded));
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_sync_library(move || {
            let _ = tx.send(UiCommand::SyncLibrary);
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_check_updates_all(move || {
            let _ = tx.send(UiCommand::CheckUpdatesAll);
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_check_update_selected(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::CheckUpdatesOne(slug));
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_open_browser_login(move || {
            let _ = tx.send(UiCommand::OpenBrowserLogin);
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_submit_login_code(move |code| {
            let _ = tx.send(UiCommand::SubmitLoginCode(code.to_string()));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_sign_out(move |remove_library| {
            let _ = tx.send(UiCommand::SignOut { remove_library });
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_play_game(move |offline| {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::LaunchGame { slug, offline });
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_stop_game(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::StopGame { slug });
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_update_game(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::UpdateGame { slug });
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_verify_game(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::VerifyGame { slug });
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_install_game(move || {
            if let Some(u) = weak.upgrade() {
                let id_or_slug = {
                    let gid = u.get_detail_gog_id().to_string();
                    if !gid.is_empty() {
                        gid
                    } else {
                        u.get_detail_slug().to_string()
                    }
                };
                if !id_or_slug.is_empty() {
                    let os = if u.get_install_is_linux() {
                        GameOs::Linux
                    } else {
                        GameOs::Windows
                    };
                    let lang = {
                        let l = u.get_install_lang().trim().to_string();
                        if l.is_empty() {
                            "en-US".to_string()
                        } else {
                            l
                        }
                    };
                    let dir_str = u.get_install_dir_override().trim().to_string();
                    let dir_override = (!dir_str.is_empty()).then(|| PathBuf::from(dir_str));
                    let _ = tx.send(UiCommand::InstallGame {
                        id_or_slug,
                        os,
                        lang,
                        include_dlcs: u.get_install_include_dlcs(),
                        dir_override,
                    });
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_cancel_job(move || {
            let _ = tx.send(UiCommand::CancelActiveJob);
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_install_dir(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::InstallDir));
        });
    }
    {
        let weak = ui.as_weak();
        ui.on_open_add_existing(move || {
            if let Some(u) = weak.upgrade() {
                u.set_add_dir(SharedString::new());
                u.set_add_exe(SharedString::new());
                u.set_add_slug(SharedString::new());
                u.set_add_name(SharedString::new());
                u.set_add_gog_id(SharedString::new());
                u.set_add_is_linux(false);
                u.set_add_prefix(SharedString::new());
                u.set_add_working_dir(SharedString::new());
                u.set_add_args(SharedString::new());
                u.set_add_detected_summary(SharedString::new());
                u.set_add_error_text(SharedString::new());
                u.set_add_modal_open(true);
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_add_dir(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::AddDir));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_add_exe(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::AddExe));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_add_prefix(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::AddPrefix));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_detect_add_dir(move |d| {
            let trimmed = d.trim();
            if !trimmed.is_empty() {
                let _ = tx.send(UiCommand::DetectExistingDir(PathBuf::from(trimmed)));
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_detect_add_exe(move |e| {
            let trimmed = e.trim();
            if !trimmed.is_empty() {
                let _ = tx.send(UiCommand::DetectExistingExe(PathBuf::from(trimmed)));
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_save_added_game(move || {
            if let Some(u) = weak.upgrade() {
                let draft = AddExistingDraft {
                    slug: u.get_add_slug().to_string(),
                    name: u.get_add_name().to_string(),
                    gog_id: u.get_add_gog_id().to_string(),
                    os: if u.get_add_is_linux() {
                        GameOs::Linux
                    } else {
                        GameOs::Windows
                    },
                    dir: u.get_add_dir().to_string(),
                    exe: u.get_add_exe().to_string(),
                    prefix: u.get_add_prefix().to_string(),
                    working_dir: u.get_add_working_dir().to_string(),
                    args: u.get_add_args().to_string(),
                    detected_summary: String::new(),
                };
                let _ = tx.send(UiCommand::SaveAddedGame(draft));
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_open_launch_options(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::OpenLaunchOptions(slug));
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_launch_exe(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::LaunchExe));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_launch_prefix(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::LaunchPrefix));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_launch_working_dir(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::LaunchWorkingDir));
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_save_launch_options(move || {
            if let Some(u) = weak.upgrade() {
                let draft = LaunchOptionsDraft {
                    slug: u.get_launch_slug().to_string(),
                    name: u.get_launch_name().to_string(),
                    gog_id: u.get_launch_gog_id().to_string(),
                    os: if u.get_launch_is_linux() {
                        GameOs::Linux
                    } else {
                        GameOs::Windows
                    },
                    exe: u.get_launch_exe().to_string(),
                    prefix: u.get_launch_prefix().to_string(),
                    install_dir: u.get_launch_install_dir().to_string(),
                    working_dir: u.get_launch_working_dir().to_string(),
                    args: u.get_launch_args().to_string(),
                    env: u.get_launch_env().to_string(),
                };
                let _ = tx.send(UiCommand::SaveLaunchOptions(draft));
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_remove_game(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_launch_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::RemoveGame { slug });
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_open_runner_settings(move || {
            let _ = tx.send(UiCommand::OpenRunnerSettings);
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_runner_umu(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::RunnerUmuPath));
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_runner_install_root(move || {
            let _ = tx.send(UiCommand::PickPath(PickerTarget::RunnerInstallRoot));
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_save_runner_settings(move || {
            if let Some(u) = weak.upgrade() {
                let draft = RunnerSettingsDraft {
                    umu_path: u.get_runner_umu_path().to_string(),
                    proton_path: u.get_runner_proton_path().to_string(),
                    install_root: u.get_runner_install_root().to_string(),
                    env: u.get_runner_env().to_string(),
                    auto_check_updates: u.get_runner_auto_check_updates(),
                    max_parallel_update_checks: u
                        .get_runner_max_parallel_update_checks()
                        .to_string(),
                };
                let _ = tx.send(UiCommand::SaveRunnerSettings(draft));
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_confirm_stop_and_quit(move || {
            if let Some(u) = weak.upgrade() {
                u.set_confirm_close_open(false);
                u.set_shutting_down(true);
            }
            if tx
                .send(UiCommand::RequestQuit { force_stop: true })
                .is_err()
            {
                let _ = slint::quit_event_loop();
            }
        });
    }

    // Window close guard: always keep the window shown until the worker
    // completes shutdown (including awaiting any in-flight token refresh) and
    // exits the Slint event loop via `push_quit_ready`.
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.window().on_close_requested(move || {
            if let Some(u) = weak.upgrade() {
                if u.get_shutting_down() {
                    return CloseRequestResponse::KeepWindowShown;
                }
                if u.get_has_active_work() {
                    u.set_confirm_close_open(true);
                    return CloseRequestResponse::KeepWindowShown;
                }
                u.set_shutting_down(true);
            }
            if tx
                .send(UiCommand::RequestQuit { force_stop: false })
                .is_err()
            {
                return CloseRequestResponse::HideWindow;
            }
            CloseRequestResponse::KeepWindowShown
        });
    }

    let _ = cmd_tx.send(UiCommand::Init);
    ui.run().expect("Slint event loop failed");
}

#[cfg(test)]
mod tests {
    use super::reconcile_install_dir_override;

    #[test]
    fn test_reconcile_install_dir_override_updates_when_install_root_changes() {
        // Initial selection populates default
        assert_eq!(
            reconcile_install_dir_override(true, "", None, "/old/bg3"),
            Some("/old/bg3".into())
        );
        // Same selection, Install Root changed in Settings, user kept old default -> updates!
        assert_eq!(
            reconcile_install_dir_override(false, "/old/bg3", Some("/old/bg3"), "/new/bg3"),
            Some("/new/bg3".into())
        );
        // Same selection, Install Root changed, user had manually chosen a custom path -> preserves custom!
        assert_eq!(
            reconcile_install_dir_override(false, "/custom/dir", Some("/old/bg3"), "/new/bg3"),
            None
        );
        // Unchanged default -> no overwrite
        assert_eq!(
            reconcile_install_dir_override(false, "/new/bg3", Some("/new/bg3"), "/new/bg3"),
            None
        );
    }
}
