//! Desktop notifications.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Command;
use tokio::sync::Semaphore;
use tracing::debug;

pub trait DesktopNotifier: Send + Sync {
    /// Shows a notification, if that is possible. Never waits for it.
    fn notify(&self, title: String, body: String);
}

pub fn notify_friend_request(n: &dyn DesktopNotifier, sender_name: &str) {
    n.notify(
        "Friend request".into(),
        format!("{} wants to be friends on GOG", known_sender(sender_name)),
    );
}

pub fn notify_game_invite(n: &dyn DesktopNotifier, sender_name: &str, game_title: &str) {
    let game = match game_title.trim() {
        "" => "a multiplayer game",
        title => title,
    };
    n.notify(
        "Game invite".into(),
        format!("{} invites you to play {game}", known_sender(sender_name)),
    );
}

/// For a player who clicked invite in a game, which may cover our window.
pub fn notify_lobby(n: &dyn DesktopNotifier, game_title: &str) {
    n.notify(
        "Invite friends".into(),
        format!("Choose a friend in GoG-Nebula to invite to {game_title}"),
    );
}

/// Like [`notify_lobby`], where nothing can show friends.
pub fn notify_lobby_needs_window(n: &dyn DesktopNotifier) {
    n.notify(
        "Invite friends".into(),
        "To invite friends, start the game from the GoG-Nebula window.".into(),
    );
}

fn known_sender(name: &str) -> &str {
    match name.trim() {
        "" => "A GOG friend",
        name => name,
    }
}

/// Shows notifications with the `notify-send` program. Must be used on a Tokio
/// runtime.
pub struct NotifySendNotifier {
    program: PathBuf,
    timeout: Duration,
    /// Limits how many run at once. More wait for their turn.
    slots: Arc<Semaphore>,
}

impl NotifySendNotifier {
    pub fn new() -> Self {
        Self {
            program: "notify-send".into(),
            timeout: Duration::from_secs(5),
            slots: Arc::new(Semaphore::new(4)),
        }
    }
}

impl Default for NotifySendNotifier {
    fn default() -> Self {
        Self::new()
    }
}

impl DesktopNotifier for NotifySendNotifier {
    fn notify(&self, title: String, body: String) {
        let mut command = Command::new(&self.program);
        command
            .args(["--app-name=GoG-Nebula", "--", &title, &escape_body(&body)])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let (slots, timeout) = (self.slots.clone(), self.timeout);
        tokio::spawn(async move {
            let _slot = slots.acquire_owned().await;
            match tokio::time::timeout(timeout, command.status()).await {
                Ok(Ok(status)) if status.success() => {
                    debug!(title, "the desktop accepted a notification");
                }
                Ok(Ok(status)) => debug!(title, "cannot show a notification: {status}"),
                Ok(Err(e)) => debug!("cannot show a notification: {e}"),
                Err(_) => debug!("showing a notification timed out"),
            }
        });
    }
}

/// `notify-send` reads the body as markup, and backslash escapes before that.
fn escape_body(body: &str) -> String {
    body.replace('\\', r"\\")
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Instant;

    use super::*;
    use crate::test_support::unique_test_dir;

    /// A stand-in for `notify-send`. A child writes it: if we held it open for
    /// writing ourselves, a program started by another test could inherit that,
    /// and the script could not be run.
    fn stub(dir: &Path, script: &str) -> PathBuf {
        let path = dir.join("notify-send");
        let written = std::process::Command::new("sh")
            .args(["-c", "printf '%s' \"$1\" > \"$2\" && chmod +x \"$2\"", "sh"])
            .arg(format!("#!/bin/sh\ncd '{}'\n{script}\n", dir.display()))
            .arg(&path)
            .status();
        assert!(written.unwrap().success());
        path
    }

    fn notifier(program: PathBuf, timeout: Duration) -> NotifySendNotifier {
        NotifySendNotifier {
            program,
            timeout,
            ..NotifySendNotifier::new()
        }
    }

    async fn wait_for(what: &str, done: impl Fn() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(started.elapsed() < Duration::from_secs(10), "{what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn test_notify_send_arguments() {
        let dir = unique_test_dir("notify_args");
        let program = stub(&dir, "printf '%s\\n' \"$@\" > part && mv part args");
        let n = notifier(program, Duration::from_secs(10));
        let args = dir.join("args");
        for (sender, shown) in [
            ("-x <b>&", "-x &lt;b&gt;&amp;"),
            // notify-send turns `\074` into `<` by itself.
            (r"a\074b", r"a\\074b"),
            ("", "A GOG friend"),
            (" ", "A GOG friend"),
        ] {
            notify_friend_request(&n, sender);
            wait_for("notify-send to run", || args.exists()).await;
            let expected = format!(
                "--app-name=GoG-Nebula\n--\nFriend request\n{shown} wants to be friends on GOG\n"
            );
            assert_eq!(std::fs::read_to_string(&args).unwrap(), expected);
            std::fs::remove_file(&args).unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_game_invite_names_the_sender_and_the_game() {
        struct Shown(std::sync::Mutex<Vec<String>>);
        impl DesktopNotifier for Shown {
            fn notify(&self, title: String, body: String) {
                self.0.lock().unwrap().push(format!("{title}: {body}"));
            }
        }
        let shown = Shown(Default::default());
        notify_game_invite(&shown, "Ann", "Some Game");
        notify_game_invite(&shown, " ", "");
        let expected = [
            "Game invite: Ann invites you to play Some Game",
            "Game invite: A GOG friend invites you to play a multiplayer game",
        ];
        assert_eq!(*shown.0.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn test_notify_send_missing_or_hanging_is_harmless() {
        let dir = unique_test_dir("notify_hang");
        let missing = notifier(dir.join("missing"), Duration::from_secs(10));
        missing.notify("title".into(), "body".into());

        let program = stub(
            &dir,
            "if [ \"$4\" = hang ]; then echo $$ >> pids; exec sleep 60; fi\ntouch shown",
        );
        let timeout = Duration::from_secs(2);
        let n = notifier(program, timeout);
        let started = Instant::now();
        for _ in 0..4 {
            n.notify("title".into(), "hang".into());
        }
        n.notify("title".into(), "fifth".into());
        wait_for("the fifth to be shown", || dir.join("shown").exists()).await;
        assert!(started.elapsed() >= timeout, "more than four at once");
        let pids = std::fs::read_to_string(dir.join("pids")).unwrap();
        assert_eq!(pids.lines().count(), 4);
        wait_for("the hanging ones to be gone", || {
            pids.lines()
                .all(|pid| !Path::new("/proc").join(pid).exists())
        })
        .await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
