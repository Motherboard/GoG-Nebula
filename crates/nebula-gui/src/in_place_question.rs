//! Asks before an update changes a game's files directly, because there is no room
//! to download it first.

use slint::ComponentHandle;
use tokio::sync::mpsc::UnboundedSender;

use crate::state::format_bytes;
use crate::worker::{InPlaceQuestion, UiCommand};
use crate::MainWindow;

pub(crate) fn bind(ui: &MainWindow, commands: UnboundedSender<UiCommand>) {
    let weak = ui.as_weak();
    ui.on_update_in_place(move || {
        if let Some(ui) = weak.upgrade() {
            let slug = ui.get_in_place_slug().to_string();
            let _ = commands.send(UiCommand::UpdateGame {
                slug,
                in_place: true,
            });
        }
    });
}

pub(crate) fn show(ui: &MainWindow, question: &InPlaceQuestion) {
    ui.set_in_place_slug(question.slug.as_str().into());
    ui.set_in_place_title(question.title.as_str().into());
    ui.set_in_place_size(format_bytes(question.download).into());
    ui.set_in_place_free(format_bytes(question.available).into());
    ui.set_in_place_open(true);
}

#[cfg(test)]
mod tests {
    use slint::LogicalSize;
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::ui_test::{click, draw, window_in_memory};

    #[test]
    fn test_in_place_question_updates_only_when_confirmed() {
        const NOT_NOW: (f32, f32) = (524.0, 418.0);
        const UPDATE_DIRECTLY: (f32, f32) = (637.0, 418.0);
        let test = || {
            let window = window_in_memory();
            let ui = MainWindow::new().unwrap();
            let (commands, mut sent) = unbounded_channel();
            bind(&ui, commands);
            ui.show().unwrap();
            window.set_size(LogicalSize::new(1000.0, 700.0));
            let question = InPlaceQuestion {
                slug: "bg3".into(),
                title: "Baldur's Gate 3".into(),
                download: 3 << 30,
                available: 1 << 30,
            };

            show(&ui, &question);
            draw(&window);
            assert!(ui.get_any_modal_open());
            click(&window, NOT_NOW);
            assert!(!ui.get_any_modal_open());
            assert!(sent.try_recv().is_err());

            show(&ui, &question);
            draw(&window);
            click(&window, UPDATE_DIRECTLY);
            assert!(!ui.get_any_modal_open());
            match sent.try_recv().unwrap() {
                UiCommand::UpdateGame { slug, in_place } => {
                    assert_eq!((slug.as_str(), in_place), ("bg3", true));
                }
                other => panic!("{other:?}"),
            }
        };
        std::thread::spawn(test).join().unwrap();
    }
}
