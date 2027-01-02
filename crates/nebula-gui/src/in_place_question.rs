//! Asks before an update or an installation changes a game's files directly, because
//! there is no room to download it first.

use tokio::sync::mpsc::UnboundedSender;

use crate::state::format_bytes;
use crate::worker::{InPlaceQuestion, UiCommand};
use crate::MainWindow;

pub(crate) fn bind(ui: &MainWindow, commands: UnboundedSender<UiCommand>) {
    ui.on_change_in_place(move || {
        let _ = commands.send(UiCommand::ChangeInPlace);
    });
}

pub(crate) fn show(ui: &MainWindow, question: &InPlaceQuestion) {
    ui.set_in_place_is_install(question.is_install);
    ui.set_in_place_title(question.title.as_str().into());
    ui.set_in_place_size(format_bytes(question.download).into());
    ui.set_in_place_free(format_bytes(question.available).into());
    ui.set_in_place_open(true);
}

#[cfg(test)]
mod tests {
    use slint::{ComponentHandle, LogicalSize};
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::ui_test::{click, draw, window_in_memory};

    #[test]
    fn test_in_place_question_changes_files_only_when_confirmed() {
        const NOT_NOW: (f32, f32) = (524.0, 418.0);
        const DIRECTLY: (f32, f32) = (637.0, 418.0);
        let test = || {
            let window = window_in_memory();
            let ui = MainWindow::new().unwrap();
            let (commands, mut sent) = unbounded_channel();
            bind(&ui, commands);
            ui.show().unwrap();
            window.set_size(LogicalSize::new(1000.0, 700.0));
            let question = |is_install| InPlaceQuestion {
                title: "Baldur's Gate 3".into(),
                is_install,
                download: 3 << 30,
                available: 1 << 30,
            };

            let pictures = [false, true].map(|is_install| {
                show(&ui, &question(is_install));
                let picture = draw(&window);
                assert!(ui.get_any_modal_open());
                click(&window, NOT_NOW);
                assert!(!ui.get_any_modal_open());
                assert!(sent.try_recv().is_err());

                show(&ui, &question(is_install));
                draw(&window);
                click(&window, DIRECTLY);
                assert!(!ui.get_any_modal_open());
                let command = sent.try_recv().unwrap();
                assert!(matches!(command, UiCommand::ChangeInPlace), "{command:?}");
                picture
            });
            assert!(pictures[0] != pictures[1], "an installation is no update");
        };
        std::thread::spawn(test).join().unwrap();
    }
}
