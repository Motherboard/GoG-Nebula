mod covers;
mod in_place_question;
mod join_state;
mod panel;
mod play_state;
mod play_window;
mod program;
mod shortcut;
mod social_state;
mod state;
mod ui_model;
mod ui_social;
#[cfg(test)]
mod ui_test;
mod worker;

use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use clap::{Parser, Subcommand};
use nebula_core::auth::authorization_url;
use nebula_core::config::{default_cache_dir, default_config_dir, default_data_home, GameOs};
use nebula_core::launcher::is_wayland_session;
use slint::{
    CloseRequestResponse, ComponentHandle, Image, Model, ModelRc, Rgba8Pixel, SharedPixelBuffer,
    SharedString, VecModel,
};
use tracing_subscriber::EnvFilter;

use crate::covers::DecodedCover;
use crate::panel::PanelHandle;
use crate::play_state::PlayView;
use crate::program::own_program;
use crate::shortcut::{app, app::APP_ID, custom_dir, ShortcutError};
use crate::social_state::SocialSnapshot;
use crate::state::{
    wayland_mode_from_override, wayland_override_from_mode, AddDetection, AddExistingDraft,
    BannerMessage, GameKey, JobView, LaunchOptionsDraft, ProtonBannerView, RunnerSettingsDraft,
    TabKind,
};
use crate::ui_model::sync_vec_model;
use crate::worker::{
    spawn_worker, InPlaceQuestion, ModalKind, PickContext, PickerTarget, UiCommand, UiSink,
    UiSnapshot,
};

slint::include_modules!();

#[derive(Parser)]
#[command(
    name = "gog-nebula-gui",
    version = nebula_version::VERSION,
    about = "Minimalist native Linux GOG desktop launcher (Slint software renderer)"
)]
struct GuiCli {
    /// Override configuration directory (defaults to $XDG_CONFIG_HOME/gog-nebula)
    #[arg(long, global = true)]
    config_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<GuiCommand>,
}

#[derive(Debug, PartialEq, Eq, Subcommand)]
enum GuiCommand {
    /// Play one game in a small window, which offers an update first
    Play {
        /// The game's name in config.toml, as shown by `gog-nebula games`
        slug: String,
    },
    /// Put Nebula in the application menu of your desktop
    AddToMenu,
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

/// Merges one Add Existing field and returns `(value, auto_filled)`.
///
/// `prev_auto` is what the previous detection auto-filled into this field ("" if
/// nothing). A detected value replaces the field. A field still holding the value a
/// previous detection set is cleared when the new detection has nothing for it,
/// while a value the user entered is kept. `auto_filled` records the value only if
/// detection set it: a detection that echoes back the user's own path (a GOG
/// executable's detection returns the path it was given) does not make it
/// auto-filled, so a later detection doesn't clear it. Detect sends the trimmed
/// path, so the echo is compared with the trimmed field.
fn merge_add_field(current: &str, prev_auto: &str, incoming: &str) -> (String, String) {
    let was_auto = !prev_auto.is_empty() && current == prev_auto;
    if !incoming.is_empty() {
        let auto = if incoming != current.trim() || was_auto {
            incoming.to_string()
        } else {
            String::new()
        };
        (incoming.to_string(), auto)
    } else if was_auto {
        (String::new(), String::new())
    } else {
        (current.to_string(), String::new())
    }
}

/// What detection auto-filled into the Add Existing form ("" for a field it
/// didn't fill), so a later detection can tell values it may replace from the
/// user's own input.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct AddAutoFill {
    exe: String,
    slug: String,
    name: String,
    prefix: String,
    working_dir: String,
    /// The last detection found the game's GOG metadata, or was a wrapper
    /// executable accepted on the strength of an earlier one.
    identity_from_metadata: bool,
}

/// Merges a detection result into the Add Existing form. Returns the merged form,
/// the new auto-fill record to pass as `prev` next time, and the error to show,
/// or an empty one.
///
/// Owned GOG games only: a detection that found one merges into every field. Any
/// other changes no field, and its refusal ("isn't a GOG game", "isn't in your
/// GOG library", ...) is the error, except for an executable without GOG metadata
/// after a detection that found the game, while the game folder is still set
/// (e.g. a wrapper script outside the game folder): the field already holds it,
/// so the form, summary included, stays.
fn reconcile_add_draft(
    current: &AddExistingDraft,
    prev: &AddAutoFill,
    detection: &AddDetection,
) -> (AddExistingDraft, AddAutoFill, String) {
    let incoming = match detection {
        AddDetection::Found { draft } => draft,
        AddDetection::Refused {
            message,
            exe_without_metadata,
        } => {
            // A wrapper goes with the game folder: without one, Save refuses it.
            let wrapper = *exe_without_metadata
                && prev.identity_from_metadata
                && !current.dir.trim().is_empty();
            let mut merged = current.clone();
            let mut error = String::new();
            if !wrapper {
                merged.detected_summary.clear();
                error = message.clone();
            }
            let auto_filled = AddAutoFill {
                identity_from_metadata: wrapper,
                ..prev.clone()
            };
            return (merged, auto_filled, error);
        }
    };
    // A found game always has its folder, which replaces the field.
    let dir = incoming.dir.clone();
    let (exe, exe_auto) = merge_add_field(&current.exe, &prev.exe, &incoming.exe);
    let (slug, slug_auto) = merge_add_field(&current.slug, &prev.slug, &incoming.slug);
    let (name, name_auto) = merge_add_field(&current.name, &prev.name, &incoming.name);
    let (prefix, prefix_auto) = merge_add_field(&current.prefix, &prev.prefix, &incoming.prefix);
    let (working_dir, working_dir_auto) = merge_add_field(
        &current.working_dir,
        &prev.working_dir,
        &incoming.working_dir,
    );
    let merged = AddExistingDraft {
        dir,
        exe,
        slug,
        name,
        os: incoming.os,
        prefix,
        working_dir,
        args: current.args.clone(),
        detected_summary: incoming.detected_summary.clone(),
    };
    let auto_filled = AddAutoFill {
        exe: exe_auto,
        slug: slug_auto,
        name: name_auto,
        prefix: prefix_auto,
        working_dir: working_dir_auto,
        identity_from_metadata: true,
    };
    (merged, auto_filled, String::new())
}

/// Returns whether opening a base modal (`LaunchOptions`, `RunnerSettings`, `AddExisting`)
/// is allowed. Refusing when another modal or shutdown overlay is already open prevents an
/// in-flight async open reply from stacking a second base modal over (or under) another.
fn should_open_base_modal(any_modal_open: bool) -> bool {
    !any_modal_open
}

fn should_apply_add_draft(modal_open: bool, generation: u64, latest_generation: u64) -> bool {
    modal_open && generation == latest_generation
}

/// The UI state a picked path is checked against when the dialog returns.
#[derive(Debug, Clone)]
struct PickState {
    selected_key: String,
    add_modal_open: bool,
    add_session: u64,
    add_generation: u64,
    launch_modal_open: bool,
    launch_slug: String,
    runner_modal_open: bool,
}

/// Whether a path picked for `context` still belongs in the form that is open now.
fn should_apply_picked_path(context: &PickContext, now: &PickState) -> bool {
    match context {
        PickContext::InstallDir { selected_key } => *selected_key == now.selected_key,
        PickContext::AddExisting {
            session,
            generation,
        } => {
            now.add_modal_open
                && *session == now.add_session
                && generation.is_none_or(|g| g == now.add_generation)
        }
        PickContext::LaunchOptions { slug } => now.launch_modal_open && *slug == now.launch_slug,
        PickContext::RunnerSettings => now.runner_modal_open,
    }
}

struct SlintUiSink {
    /// Missing on desktops that cannot show it.
    panel: Option<PanelHandle>,
    weak: slint::Weak<MainWindow>,
    last_cover_gen: Arc<AtomicU64>,
    last_selected_key: Arc<Mutex<Option<String>>>,
    last_default_install_dir: Arc<Mutex<Option<String>>>,
    add_detect_gen: Arc<AtomicU64>,
    add_session: Arc<AtomicU64>,
    add_auto_filled: Arc<Mutex<AddAutoFill>>,
}

impl SlintUiSink {
    fn new(
        weak: slint::Weak<MainWindow>,
        add_detect_gen: Arc<AtomicU64>,
        add_session: Arc<AtomicU64>,
        add_auto_filled: Arc<Mutex<AddAutoFill>>,
        panel: Option<PanelHandle>,
    ) -> Self {
        Self {
            panel,
            weak,
            last_cover_gen: Arc::new(AtomicU64::new(0)),
            last_selected_key: Arc::new(Mutex::new(None)),
            last_default_install_dir: Arc::new(Mutex::new(None)),
            add_detect_gen,
            add_session,
            add_auto_filled,
        }
    }
}

impl UiSink for SlintUiSink {
    /// This window shows all games.
    fn push_play(&self, _view: PlayView) {}

    fn push_social(&self, mut snapshot: SocialSnapshot) {
        let over_game = std::mem::take(&mut snapshot.over_game);
        if let Some(panel) = &self.panel {
            panel.show(over_game);
        }
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                ui_social::apply(&ui, &snapshot);
            }
        });
    }

    fn shows_over_games(&self) -> bool {
        self.panel.as_ref().is_some_and(PanelHandle::is_running)
    }

    fn clear_search(&self) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                ui.set_search_query(SharedString::new());
            }
        });
    }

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
                TabKind::Friends => 2,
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
                sync_vec_model(vec_model, rows, |r| r.key.clone());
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
            ui.set_auth_expired(snap.auth.expired);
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
                ui.set_detail_launch_percent(SharedString::from(d.launch_percent_label));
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
                        j.job.kind.verb(),
                        j.job.title
                    )));
                    ui.set_job_phase(SharedString::from(j.phase_label));
                    ui.set_job_fraction_milli(j.progress_fraction_milli);
                    ui.set_job_bytes_label(SharedString::from(j.bytes_label));
                    ui.set_job_speed_label(SharedString::from(j.speed_label));
                    ui.set_job_eta_label(SharedString::from(j.eta_label));
                    ui.set_job_concurrency_label(SharedString::from(j.concurrency_label));
                    ui.set_job_can_cancel(j.can_cancel);
                }
                None => {
                    ui.set_has_active_job(false);
                    ui.set_job_can_cancel(false);
                }
            }
        });
    }

    fn push_proton(&self, banner: Option<ProtonBannerView>) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            ui.set_proton(match banner {
                Some(banner) => SlintProtonBanner {
                    visible: true,
                    text: banner.text.into(),
                    installing: banner.installing,
                    fraction_milli: banner.fraction_milli,
                },
                None => SlintProtonBanner::default(),
            });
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

    fn push_add_draft(&self, generation: u64, detection: AddDetection) {
        let weak = self.weak.clone();
        let add_detect_gen = self.add_detect_gen.clone();
        let add_auto_filled = self.add_auto_filled.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let latest_gen = add_detect_gen.load(Ordering::SeqCst);
            if !should_apply_add_draft(ui.get_add_modal_open(), generation, latest_gen) {
                return;
            }
            let current = AddExistingDraft {
                slug: ui.get_add_slug().to_string(),
                name: ui.get_add_name().to_string(),
                os: if ui.get_add_is_linux() {
                    GameOs::Linux
                } else {
                    GameOs::Windows
                },
                dir: ui.get_add_dir().to_string(),
                exe: ui.get_add_exe().to_string(),
                prefix: ui.get_add_prefix().to_string(),
                working_dir: ui.get_add_working_dir().to_string(),
                args: ui.get_add_args().to_string(),
                detected_summary: ui.get_add_detected_summary().to_string(),
            };
            let (merged, error) = {
                let mut auto_filled = add_auto_filled.lock().unwrap();
                let (merged, new_auto_filled, error) =
                    reconcile_add_draft(&current, &auto_filled, &detection);
                *auto_filled = new_auto_filled;
                (merged, error)
            };
            ui.set_add_dir(SharedString::from(merged.dir));
            ui.set_add_exe(SharedString::from(merged.exe));
            ui.set_add_slug(SharedString::from(merged.slug));
            ui.set_add_name(SharedString::from(merged.name));
            ui.set_add_is_linux(merged.os == GameOs::Linux);
            ui.set_add_prefix(SharedString::from(merged.prefix));
            ui.set_add_working_dir(SharedString::from(merged.working_dir));
            ui.set_add_detected_summary(SharedString::from(merged.detected_summary));
            // Also without an error: an earlier one, such as a refused Save, no longer applies.
            ui.set_add_error_text(SharedString::from(error));
        });
    }

    fn push_launch_options(&self, draft: LaunchOptionsDraft) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            if !should_open_base_modal(ui.get_any_modal_open()) {
                return;
            }
            ui.set_launch_slug(SharedString::from(draft.slug));
            ui.set_launch_name(SharedString::from(draft.name));
            ui.set_launch_is_linux(draft.os == GameOs::Linux);
            ui.set_launch_exe(SharedString::from(draft.exe));
            ui.set_launch_prefix(SharedString::from(draft.prefix));
            ui.set_launch_working_dir(SharedString::from(draft.working_dir));
            ui.set_launch_wayland_mode(wayland_mode_from_override(draft.use_wayland));
            ui.set_launch_global_use_wayland(draft.global_use_wayland);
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
            if !should_open_base_modal(ui.get_any_modal_open()) {
                return;
            }
            ui.set_runner_umu_path(SharedString::from(draft.umu_path));
            ui.set_runner_proton_path(SharedString::from(draft.proton_path));
            ui.set_runner_install_root(SharedString::from(draft.install_root));
            ui.set_runner_use_wayland(draft.use_wayland);
            ui.set_runner_env(SharedString::from(draft.env));
            ui.set_runner_auto_check_updates(draft.auto_check_updates);
            ui.set_runner_max_parallel_update_checks(SharedString::from(
                draft.max_parallel_update_checks,
            ));
            ui.set_runner_appear_online(draft.appear_online);
            ui.set_runner_desktop_notifications(draft.desktop_notifications);
            ui.set_runner_prefer_ipv4(draft.prefer_ipv4);
            ui.set_runner_ipv4_timeout_ms(SharedString::from(draft.ipv4_timeout_ms));
            ui.set_runner_error_text(SharedString::new());
            ui.set_runner_modal_open(true);
        });
    }

    fn push_picked_path(&self, target: PickerTarget, context: PickContext, path: String) {
        let weak = self.weak.clone();
        let add_detect_gen = self.add_detect_gen.clone();
        let add_session = self.add_session.clone();
        let _ = slint::invoke_from_event_loop(move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let now = PickState {
                selected_key: ui.get_selected_key().to_string(),
                add_modal_open: ui.get_add_modal_open(),
                add_session: add_session.load(Ordering::SeqCst),
                add_generation: add_detect_gen.load(Ordering::SeqCst),
                launch_modal_open: ui.get_launch_modal_open(),
                launch_slug: ui.get_launch_slug().to_string(),
                runner_modal_open: ui.get_runner_modal_open(),
            };
            if !should_apply_picked_path(&context, &now) {
                return;
            }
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
                // These show no errors of their own.
                ModalKind::Account | ModalKind::SignOut => {}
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
                ModalKind::Account => ui.set_account_modal_open(false),
                ModalKind::SignOut => ui.set_sign_out_modal_open(false),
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

    fn push_in_place_question(&self, question: InPlaceQuestion) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                in_place_question::show(&ui, &question);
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

    fn push_shutting_down(&self) {
        let weak = self.weak.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = weak.upgrade() {
                ui.set_confirm_close_open(false);
                ui.set_shutting_down(true);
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

fn add_to_menu(config_dir: &Path) {
    let added = own_program().map_err(Into::into).and_then(|program| {
        let config_dir = custom_dir(config_dir, &default_config_dir())?;
        app::add_to_menu(&default_data_home(), &program, config_dir.as_deref())
    });
    let problem = match added {
        Ok(entry) => return println!("Created {}", entry.display()),
        Err(ShortcutError::NameTaken) => {
            format!("{APP_ID}.desktop already exists and is not from Nebula")
        }
        Err(ShortcutError::Io(e)) => e.to_string(),
    };
    eprintln!("Nebula could not be added to the application menu: {problem}");
    std::process::exit(1);
}

fn main() {
    init_tracing();
    let cli = GuiCli::parse();
    let config_dir = cli.config_dir.unwrap_or_else(default_config_dir);
    match cli.command {
        Some(GuiCommand::Play { slug }) => return play_window::run(config_dir, slug),
        Some(GuiCommand::AddToMenu) => return add_to_menu(&config_dir),
        None => {}
    }
    let cache_dir = default_cache_dir();

    let ui = MainWindow::new().expect("failed to initialize Slint MainWindow");
    // Wayland takes the icon from the menu entry of this name.
    let _ = slint::set_xdg_app_id(APP_ID);
    ui.set_auth_url(SharedString::from(authorization_url()));
    ui.set_wayland_session(is_wayland_session());
    ui.set_version(nebula_version::VERSION.into());

    let add_detect_gen = Arc::new(AtomicU64::new(0));
    let add_auto_filled = Arc::new(Mutex::new(AddAutoFill::default()));
    let add_session = Arc::new(AtomicU64::new(0));
    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let sink: Arc<dyn UiSink> = Arc::new(SlintUiSink::new(
        ui.as_weak(),
        add_detect_gen.clone(),
        add_session.clone(),
        add_auto_filled.clone(),
        panel::start(cmd_tx.clone()),
    ));
    spawn_worker(config_dir, cache_dir, sink, cmd_rx);

    // Wire UI callbacks -> worker commands
    ui_social::bind(&ui, cmd_tx.clone());
    {
        let tx = cmd_tx.clone();
        ui.on_tab_changed(move |idx| {
            let tab = match idx {
                0 => TabKind::Installed,
                1 => TabKind::Library,
                _ => TabKind::Friends,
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
        ui.on_download_proton(move || {
            let _ = tx.send(UiCommand::DownloadProton);
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_cancel_proton(move || {
            let _ = tx.send(UiCommand::CancelProton);
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_dismiss_proton(move || {
            let _ = tx.send(UiCommand::DismissProton);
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
        ui.on_sign_out(move |user_id, remove_library| {
            let _ = tx.send(UiCommand::SignOut {
                expected_user_id: user_id.to_string(),
                remove_library,
            });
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
                    let _ = tx.send(UiCommand::UpdateGame {
                        slug,
                        in_place: false,
                    });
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
                        in_place: false,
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
        let weak = ui.as_weak();
        ui.on_browse_install_dir(move || {
            if let Some(u) = weak.upgrade() {
                let _ = tx.send(UiCommand::PickPath {
                    target: PickerTarget::InstallDir,
                    context: PickContext::InstallDir {
                        selected_key: u.get_selected_key().to_string(),
                    },
                });
            }
        });
    }
    {
        let weak = ui.as_weak();
        let detect_gen = add_detect_gen.clone();
        let session = add_session.clone();
        let auto_filled = add_auto_filled.clone();
        ui.on_open_add_existing(move || {
            if let Some(u) = weak.upgrade() {
                if !should_open_base_modal(u.get_any_modal_open()) {
                    return;
                }
                detect_gen.fetch_add(1, Ordering::SeqCst);
                session.fetch_add(1, Ordering::SeqCst);
                *auto_filled.lock().unwrap() = AddAutoFill::default();
                u.set_add_dir(SharedString::new());
                u.set_add_exe(SharedString::new());
                u.set_add_slug(SharedString::new());
                u.set_add_name(SharedString::new());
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
        let detect_gen = add_detect_gen.clone();
        let session = add_session.clone();
        ui.on_browse_add_dir(move || {
            let generation = detect_gen.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = tx.send(UiCommand::PickPath {
                target: PickerTarget::AddDir,
                context: PickContext::AddExisting {
                    session: session.load(Ordering::SeqCst),
                    generation: Some(generation),
                },
            });
        });
    }
    {
        let tx = cmd_tx.clone();
        let detect_gen = add_detect_gen.clone();
        let session = add_session.clone();
        ui.on_browse_add_exe(move || {
            let generation = detect_gen.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = tx.send(UiCommand::PickPath {
                target: PickerTarget::AddExe,
                context: PickContext::AddExisting {
                    session: session.load(Ordering::SeqCst),
                    generation: Some(generation),
                },
            });
        });
    }
    {
        let tx = cmd_tx.clone();
        let session = add_session.clone();
        ui.on_browse_add_prefix(move || {
            let _ = tx.send(UiCommand::PickPath {
                target: PickerTarget::AddPrefix,
                context: PickContext::AddExisting {
                    session: session.load(Ordering::SeqCst),
                    generation: None,
                },
            });
        });
    }
    {
        let tx = cmd_tx.clone();
        let detect_gen = add_detect_gen.clone();
        ui.on_detect_add_dir(move |d| {
            let trimmed = d.trim();
            if !trimmed.is_empty() {
                let generation = detect_gen.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = tx.send(UiCommand::DetectExistingDir {
                    generation,
                    path: PathBuf::from(trimmed),
                });
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let detect_gen = add_detect_gen.clone();
        ui.on_detect_add_exe(move |e| {
            let trimmed = e.trim();
            if !trimmed.is_empty() {
                let generation = detect_gen.fetch_add(1, Ordering::SeqCst) + 1;
                let _ = tx.send(UiCommand::DetectExistingExe {
                    generation,
                    path: PathBuf::from(trimmed),
                });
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
                if !should_open_base_modal(u.get_any_modal_open()) {
                    return;
                }
                let slug = u.get_detail_slug().to_string();
                if !slug.is_empty() {
                    let _ = tx.send(UiCommand::OpenLaunchOptions(slug));
                }
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_browse_launch_exe(move || {
            if let Some(u) = weak.upgrade() {
                let _ = tx.send(UiCommand::PickPath {
                    target: PickerTarget::LaunchExe,
                    context: PickContext::LaunchOptions {
                        slug: u.get_launch_slug().to_string(),
                    },
                });
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_browse_launch_prefix(move || {
            if let Some(u) = weak.upgrade() {
                let _ = tx.send(UiCommand::PickPath {
                    target: PickerTarget::LaunchPrefix,
                    context: PickContext::LaunchOptions {
                        slug: u.get_launch_slug().to_string(),
                    },
                });
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_browse_launch_working_dir(move || {
            if let Some(u) = weak.upgrade() {
                let _ = tx.send(UiCommand::PickPath {
                    target: PickerTarget::LaunchWorkingDir,
                    context: PickContext::LaunchOptions {
                        slug: u.get_launch_slug().to_string(),
                    },
                });
            }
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
                    os: if u.get_launch_is_linux() {
                        GameOs::Linux
                    } else {
                        GameOs::Windows
                    },
                    exe: u.get_launch_exe().to_string(),
                    prefix: u.get_launch_prefix().to_string(),
                    working_dir: u.get_launch_working_dir().to_string(),
                    use_wayland: wayland_override_from_mode(u.get_launch_wayland_mode()),
                    global_use_wayland: u.get_launch_global_use_wayland(),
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
        let weak = ui.as_weak();
        ui.on_create_shortcut(move || {
            if let Some(u) = weak.upgrade() {
                let slug = u.get_detail_slug().to_string();
                let _ = tx.send(UiCommand::CreateShortcut { slug });
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        let weak = ui.as_weak();
        ui.on_open_runner_settings(move || {
            if let Some(u) = weak.upgrade() {
                if !should_open_base_modal(u.get_any_modal_open()) {
                    return;
                }
                let _ = tx.send(UiCommand::OpenRunnerSettings);
            }
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_runner_umu(move || {
            let _ = tx.send(UiCommand::PickPath {
                target: PickerTarget::RunnerUmuPath,
                context: PickContext::RunnerSettings,
            });
        });
    }
    {
        let tx = cmd_tx.clone();
        ui.on_browse_runner_install_root(move || {
            let _ = tx.send(UiCommand::PickPath {
                target: PickerTarget::RunnerInstallRoot,
                context: PickContext::RunnerSettings,
            });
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
                    use_wayland: u.get_runner_use_wayland(),
                    env: u.get_runner_env().to_string(),
                    auto_check_updates: u.get_runner_auto_check_updates(),
                    max_parallel_update_checks: u
                        .get_runner_max_parallel_update_checks()
                        .to_string(),
                    appear_online: u.get_runner_appear_online(),
                    desktop_notifications: u.get_runner_desktop_notifications(),
                    prefer_ipv4: u.get_runner_prefer_ipv4(),
                    ipv4_timeout_ms: u.get_runner_ipv4_timeout_ms().to_string(),
                };
                let _ = tx.send(UiCommand::SaveRunnerSettings(draft));
            }
        });
    }
    in_place_question::bind(&ui, cmd_tx.clone());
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
    use clap::Parser;
    use nebula_core::config::GameOs;
    use slint::{ComponentHandle, LogicalSize};

    use super::{
        reconcile_add_draft, reconcile_install_dir_override, should_apply_add_draft,
        should_apply_picked_path, should_open_base_modal, AddAutoFill, GuiCli, GuiCommand,
        MainWindow, PickState,
    };
    use crate::state::{AddDetection, AddExistingDraft, DetectSource};
    use crate::ui_test::{draw, window_in_memory};
    use crate::worker::PickContext;

    #[test]
    fn test_settings_show_the_version() {
        let test = || {
            let window = window_in_memory();
            let ui = MainWindow::new().unwrap();
            ui.show().unwrap();
            window.set_size(LogicalSize::new(1000.0, 700.0));
            ui.set_runner_modal_open(true);
            let without = draw(&window);
            ui.set_version("1.2.3 (abcdef0)".into());
            assert!(draw(&window) != without);
        };
        std::thread::spawn(test).join().unwrap();
    }

    /// The list and the footer cut it off too.
    #[test]
    fn test_the_card_of_a_job_does_not_round_its_percent_up() {
        let test = || {
            let window = window_in_memory();
            let ui = MainWindow::new().unwrap();
            ui.show().unwrap();
            window.set_size(LogicalSize::new(1000.0, 700.0));
            ui.set_has_active_job(true);
            let [at_12_0, at_12_9] = [120, 129].map(|milli| {
                ui.set_job_fraction_milli(milli);
                draw(&window)
            });
            let width = window.size().width as usize;
            let rows = at_12_0.chunks(width).zip(at_12_9.chunks(width));
            let changed = rows.enumerate().filter(|(_, (a, b))| a != b);
            let changed: Vec<usize> = changed.map(|(y, _)| y).collect();
            let (top, bottom) = (changed[0], changed[changed.len() - 1]);
            assert!(bottom - top < 8, "more than the bar: {top} to {bottom}");
        };
        std::thread::spawn(test).join().unwrap();
    }

    #[test]
    fn test_add_to_menu_command_line() {
        let cli = GuiCli::try_parse_from(["gog-nebula-gui", "add-to-menu"]);
        assert_eq!(cli.unwrap().command, Some(GuiCommand::AddToMenu));
    }

    #[test]
    fn test_play_command_line() {
        let cases: &[(&[&str], Option<&str>, Option<&str>)] = &[
            (&[], None, None),
            (&["--config-dir", "/x"], Some("/x"), None),
            (&["play", "bg3"], None, Some("bg3")),
            (
                &["--config-dir", "/x", "play", "bg3"],
                Some("/x"),
                Some("bg3"),
            ),
            (
                &["play", "--config-dir", "/x", "bg3"],
                Some("/x"),
                Some("bg3"),
            ),
            (&["play", "--", "-odd"], None, Some("-odd")),
        ];
        for (args, config_dir, slug) in cases {
            let cli = GuiCli::try_parse_from([&["gog-nebula-gui"], *args].concat());
            let cli = cli.unwrap_or_else(|e| panic!("{args:?}: {e}"));
            assert_eq!(cli.config_dir, config_dir.map(Into::into), "{args:?}");
            let slug = slug.map(|slug| GuiCommand::Play { slug: slug.into() });
            assert_eq!(cli.command, slug, "{args:?}");
        }
    }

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

    const NOT_GOG: &str = "This isn't a GOG game: no GOG metadata found";

    fn no_meta(source: DetectSource) -> AddDetection {
        AddDetection::Refused {
            message: NOT_GOG.into(),
            exe_without_metadata: source == DetectSource::Exe,
        }
    }

    fn detected_bg3() -> AddDetection {
        AddDetection::Found {
            draft: AddExistingDraft {
                dir: "/games/bg3".into(),
                exe: "/games/bg3/bin/bg3.exe".into(),
                slug: "baldurs-gate-3".into(),
                name: "Baldur's Gate 3".into(),
                os: GameOs::Windows,
                prefix: "/pfx/bg3".into(),
                working_dir: "/games/bg3/bin".into(),
                args: String::new(),
                detected_summary: "Detected Baldur's Gate 3".into(),
            },
        }
    }

    /// A GOG folder whose primary executable couldn't be found.
    fn detected_gog_dir_without_exe(dir: &str) -> AddDetection {
        AddDetection::Found {
            draft: AddExistingDraft {
                dir: dir.into(),
                slug: "hollow-knight".into(),
                name: "Hollow Knight".into(),
                os: GameOs::Linux,
                detected_summary: "Detected Hollow Knight".into(),
                ..AddExistingDraft::default()
            },
        }
    }

    #[test]
    fn test_reconcile_add_draft_no_metadata_detection_fills_nothing() {
        // GOG games only: a folder or executable without metadata changes no
        // field (no OS or prefix guess) and shows the "isn't a GOG game" message.
        let typed = AddExistingDraft {
            dir: "/games/indie".into(),
            exe: "/games/indie/indie.exe".into(),
            name: "My Indie".into(),
            os: GameOs::Linux,
            args: "--windowed".into(),
            ..AddExistingDraft::default()
        };
        for source in [DetectSource::Dir, DetectSource::Exe] {
            let (merged, record, error) =
                reconcile_add_draft(&typed, &AddAutoFill::default(), &no_meta(source));
            assert_eq!(merged, typed, "{source:?}");
            assert_eq!(error, NOT_GOG, "{source:?}");
            assert_eq!(record, AddAutoFill::default(), "{source:?}");
        }
    }

    #[test]
    fn test_reconcile_add_draft_clears_values_set_by_previous_detection() {
        // The user types folder A and detects it, then detects GOG folder B whose
        // executable wasn't found: what detection filled in for A and B has no
        // value for is cleared; the user's own args stay.
        let typed_a = AddExistingDraft {
            dir: "/games/bg3".into(),
            args: "--skip-launcher".into(),
            ..AddExistingDraft::default()
        };
        let (merged_a, record_a, _) =
            reconcile_add_draft(&typed_a, &AddAutoFill::default(), &detected_bg3());
        assert_eq!(merged_a.name, "Baldur's Gate 3");
        let mut picked = merged_a.clone();
        picked.dir = "/games/hk".into();
        let (merged_b, _, _) = reconcile_add_draft(
            &picked,
            &record_a,
            &detected_gog_dir_without_exe("/games/hk"),
        );
        assert_eq!(merged_b.dir, "/games/hk");
        assert_eq!(merged_b.name, "Hollow Knight");
        assert_eq!(merged_b.exe, "");
        assert_eq!(merged_b.prefix, "");
        assert_eq!(merged_b.working_dir, "");
        assert_eq!(merged_b.args, "--skip-launcher");
        assert_eq!(merged_b.os, GameOs::Linux);
    }

    #[test]
    fn test_reconcile_add_draft_keeps_hand_edited_detected_field() {
        // Detect GOG folder A, edit the prefix by hand, then detect GOG folder B
        // with no prefix: the hand-edited prefix is kept while untouched detected
        // fields B has nothing for are cleared.
        let (mut merged_a, record_a, _) = reconcile_add_draft(
            &AddExistingDraft::default(),
            &AddAutoFill::default(),
            &detected_bg3(),
        );
        merged_a.prefix = "/pfx/mine".into();
        let (merged_b, _, _) = reconcile_add_draft(
            &merged_a,
            &record_a,
            &detected_gog_dir_without_exe("/games/hk"),
        );
        assert_eq!(merged_b.prefix, "/pfx/mine");
        assert_eq!(merged_b.working_dir, "");
        assert_eq!(merged_b.dir, "/games/hk");
    }

    #[test]
    fn test_reconcile_add_draft_no_metadata_exe_keeps_folder_identity() {
        // Detect a GOG folder, then browse to a wrapper script with no metadata
        // (e.g. ~/bin/bg3.sh): accepted as the executable, the folder's identity
        // and its summary stay.
        let (current, record, _) = reconcile_add_draft(
            &AddExistingDraft::default(),
            &AddAutoFill::default(),
            &detected_bg3(),
        );
        // Browse writes the picked path into the field, then detection runs.
        let mut picked = current.clone();
        picked.exe = "/home/u/bin/bg3.sh".into();
        let (merged, record2, error) =
            reconcile_add_draft(&picked, &record, &no_meta(DetectSource::Exe));
        assert_eq!(merged, picked);
        assert_eq!(merged.detected_summary, "Detected Baldur's Gate 3");
        assert_eq!(error, "");
        assert!(record2.identity_from_metadata);
    }

    #[test]
    fn test_reconcile_add_draft_unowned_exe_after_owned_folder_shows_its_refusal() {
        // Only an executable without GOG metadata can be a wrapper script: one
        // of a game the account doesn't own is refused, even after an owned folder.
        let (current, record, _) = reconcile_add_draft(
            &AddExistingDraft::default(),
            &AddAutoFill::default(),
            &detected_bg3(),
        );
        let mut picked = current.clone();
        picked.exe = "/games/other/other.exe".into();
        let not_owned = "Other isn't in your GOG library. If you bought it recently, use Sync Library and try again.";
        let refused = AddDetection::Refused {
            message: not_owned.into(),
            exe_without_metadata: false,
        };
        let (merged, record, error) = reconcile_add_draft(&picked, &record, &refused);
        assert_eq!(merged.detected_summary, "");
        assert_eq!(error, not_owned);
        assert!(!record.identity_from_metadata);
    }

    #[test]
    fn test_reconcile_add_draft_cleared_folder_ends_the_wrapper_exception() {
        // GOG folder found, then the user clears Game Folder and picks a script
        // without GOG metadata: nothing vouches for it (Save would refuse it),
        // so the "isn't a GOG game" message shows.
        let (current, record, _) = reconcile_add_draft(
            &AddExistingDraft::default(),
            &AddAutoFill::default(),
            &detected_bg3(),
        );
        let mut picked = current.clone();
        picked.dir = String::new();
        picked.exe = "/home/me/run.sh".into();
        let (merged, record, error) =
            reconcile_add_draft(&picked, &record, &no_meta(DetectSource::Exe));
        assert_eq!(merged.detected_summary, "");
        assert_eq!(error, NOT_GOG);
        assert!(!record.identity_from_metadata);
    }

    #[test]
    fn test_reconcile_add_draft_no_metadata_folder_ends_the_wrapper_exception() {
        // GOG folder A, then a folder without metadata (the message shows), then a
        // no-metadata script: no earlier detection vouches for the game any more,
        // so the script gets the message too.
        let (current, record, _) = reconcile_add_draft(
            &AddExistingDraft::default(),
            &AddAutoFill::default(),
            &detected_bg3(),
        );
        let mut picked = current.clone();
        picked.dir = "/games/other".into();
        let (current, record, error) =
            reconcile_add_draft(&picked, &record, &no_meta(DetectSource::Dir));
        assert_eq!(current.detected_summary, "");
        assert_eq!(error, NOT_GOG);
        assert!(!record.identity_from_metadata);
        let mut picked = current.clone();
        picked.exe = "/games/other/run.sh".into();
        let (merged, _, error) = reconcile_add_draft(&picked, &record, &no_meta(DetectSource::Exe));
        assert_eq!(merged.detected_summary, "");
        assert_eq!(error, NOT_GOG);
    }

    #[test]
    fn test_reconcile_add_draft_keeps_typed_exe_with_surrounding_spaces() {
        // Detect sends the trimmed path and a GOG executable detection echoes it
        // back; the field still holds the typed spaces. That echo must not count
        // as auto-filled, or a GOG folder detection that found no executable
        // would clear the user's executable.
        let typed = AddExistingDraft {
            exe: " /games/hk/hk.x86_64 ".into(),
            ..AddExistingDraft::default()
        };
        let mut exe = detected_gog_dir_without_exe("/games/hk");
        if let AddDetection::Found { draft } = &mut exe {
            draft.exe = "/games/hk/hk.x86_64".into();
        }
        let (current, record, _) = reconcile_add_draft(&typed, &AddAutoFill::default(), &exe);
        assert_eq!(current.exe, "/games/hk/hk.x86_64");
        let (merged, _, _) = reconcile_add_draft(
            &current,
            &record,
            &detected_gog_dir_without_exe("/games/hk"),
        );
        assert_eq!(merged.exe, "/games/hk/hk.x86_64");
    }

    #[test]
    fn test_should_apply_add_draft_filters_stale_generation_and_closed_modal() {
        assert!(should_apply_add_draft(true, 3, 3));
        assert!(!should_apply_add_draft(true, 2, 3));
        assert!(!should_apply_add_draft(false, 3, 3));
    }

    fn pick_state() -> PickState {
        PickState {
            selected_key: "library:111".into(),
            add_modal_open: false,
            add_session: 4,
            add_generation: 9,
            launch_modal_open: false,
            launch_slug: String::new(),
            runner_modal_open: false,
        }
    }

    #[test]
    fn test_picked_install_dir_applies_only_to_the_game_it_was_picked_for() {
        let ctx = PickContext::InstallDir {
            selected_key: "library:111".into(),
        };
        assert!(should_apply_picked_path(&ctx, &pick_state()));
        // Game B selected while the dialog was open.
        let now = PickState {
            selected_key: "library:222".into(),
            ..pick_state()
        };
        assert!(!should_apply_picked_path(&ctx, &now));
    }

    #[test]
    fn test_picked_launch_path_applies_only_to_the_same_open_game_form() {
        let ctx = PickContext::LaunchOptions { slug: "a".into() };
        let open_a = PickState {
            launch_modal_open: true,
            launch_slug: "a".into(),
            ..pick_state()
        };
        assert!(should_apply_picked_path(&ctx, &open_a));
        let open_b = PickState {
            launch_slug: "b".into(),
            ..open_a.clone()
        };
        assert!(!should_apply_picked_path(&ctx, &open_b));
        let closed = PickState {
            launch_modal_open: false,
            ..open_a
        };
        assert!(!should_apply_picked_path(&ctx, &closed));
    }

    #[test]
    fn test_picked_runner_path_needs_the_settings_modal_open() {
        let open = PickState {
            runner_modal_open: true,
            ..pick_state()
        };
        assert!(should_apply_picked_path(
            &PickContext::RunnerSettings,
            &open
        ));
        assert!(!should_apply_picked_path(
            &PickContext::RunnerSettings,
            &pick_state()
        ));
    }

    #[test]
    fn test_picked_add_path_dropped_after_a_newer_detection_or_reopen() {
        let open = PickState {
            add_modal_open: true,
            ..pick_state()
        };
        // Folder Browse started detection 9, still the latest.
        let folder = PickContext::AddExisting {
            session: 4,
            generation: Some(9),
        };
        assert!(should_apply_picked_path(&folder, &open));
        // The user typed a folder and clicked Detect (generation 10) meanwhile.
        let newer = PickState {
            add_generation: 10,
            ..open.clone()
        };
        assert!(!should_apply_picked_path(&folder, &newer));
        // A prefix pick starts no detection: only the dialog session matters.
        let prefix = PickContext::AddExisting {
            session: 4,
            generation: None,
        };
        assert!(should_apply_picked_path(&prefix, &newer));
        // Dialog closed, or closed and reopened.
        let closed = PickState {
            add_modal_open: false,
            ..open.clone()
        };
        assert!(!should_apply_picked_path(&prefix, &closed));
        let reopened = PickState {
            add_session: 5,
            ..open
        };
        assert!(!should_apply_picked_path(&prefix, &reopened));
    }

    #[test]
    fn test_should_open_base_modal_blocks_when_any_modal_is_already_open() {
        assert!(should_open_base_modal(false));
        assert!(!should_open_base_modal(true));
    }
}
