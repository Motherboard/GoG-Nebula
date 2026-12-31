//! The question whether to download a newer Proton before a game starts.

use std::path::PathBuf;

use nebula_core::config::{GameConfig, RunnerConfig};
use nebula_core::proton::{ProtonChoice, ProtonRelease, ProtonReleases};
use tokio::sync::{mpsc, oneshot};

use crate::state::{megabytes, ProtonQuestionView};

use super::events::InternalEvent;
use super::{RunningGameHandle, WorkerState};

/// Waits for the user while the launch is held.
#[derive(Debug)]
pub(super) struct ProtonQuestion {
    /// The Proton to play with instead.
    pub installed: String,
    /// Whether to download the newer one.
    pub answer_tx: oneshot::Sender<bool>,
}

/// The Proton to start the game `slug` with, or `None` for what is configured.
/// It may ask the user first.
pub(super) async fn choose_proton(
    releases: ProtonReleases,
    runner: &RunnerConfig,
    game: &GameConfig,
    slug: &str,
    ev_tx: &mpsc::UnboundedSender<InternalEvent>,
) -> Option<PathBuf> {
    let report = |release: ProtonRelease, question| {
        let _ = ev_tx.send(InternalEvent::ProtonFound {
            slug: slug.to_string(),
            release,
            question,
        });
    };
    match releases.choose(runner, game).await {
        ProtonChoice::AsConfigured => None,
        ProtonChoice::Installed(installed) => Some(installed.path),
        ProtonChoice::Download(release) => {
            report(release, None);
            None
        }
        ProtonChoice::Newer { release, installed } => {
            let (answer_tx, answer_rx) = oneshot::channel();
            let question = ProtonQuestion {
                installed: installed.name().to_string(),
                answer_tx,
            };
            report(release, Some(question));
            let download = answer_rx.await.unwrap_or(false);
            (!download).then_some(installed.path)
        }
    }
}

impl WorkerState {
    pub(super) fn answer_proton_question(&mut self, slug: &str, download: bool) {
        let question = self
            .running_games
            .get_mut(slug)
            .and_then(|game| game.proton_question.take());
        if let Some(question) = question {
            let _ = question.answer_tx.send(download);
            self.push_snapshot_and_maybe_cover();
        }
    }

    /// One at a time, if several games wait.
    pub(super) fn proton_question(&self) -> Option<ProtonQuestionView> {
        let view = |(slug, game): (&String, &RunningGameHandle)| {
            let question = game.proton_question.as_ref()?;
            let release = game.proton_download.as_ref()?;
            (!game.stop_requested).then(|| ProtonQuestionView {
                slug: slug.clone(),
                game: game.name.clone(),
                newer: release.name().to_string(),
                size: megabytes(release.size),
                installed: question.installed.clone(),
            })
        };
        self.running_games
            .iter()
            .filter_map(view)
            .min_by(|a, b| a.slug.cmp(&b.slug))
    }
}
