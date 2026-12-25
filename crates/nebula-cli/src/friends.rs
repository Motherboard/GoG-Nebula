//! The `friends` command.

use std::collections::HashMap;
use std::path::Path;

use clap::Subcommand;
use nebula_core::auth::AuthClient;
use nebula_core::config::{auth_file_path, config_file_path, library_cache_path, AppConfig};
use nebula_core::error::NebulaError;
use nebula_core::library::load_library_cache;
use nebula_core::social::models::{
    resolve_game_title, AddFriendOutcome, Friend, FriendPresence, KnownGame, PresenceState,
    Relationship,
};
use nebula_core::social::{SocialAuth, SocialClient};
use tracing::warn;

#[derive(Subcommand)]
pub enum FriendsCommand {
    /// List friends and what they are playing
    List {
        /// Show only friends who are online
        #[arg(long)]
        online: bool,
    },
    /// List pending friend requests, received and sent
    Requests,
    /// Accept a friend request
    Accept {
        /// Username or GOG user ID
        user: String,
    },
    /// Decline a friend request
    Decline {
        /// Username or GOG user ID
        user: String,
    },
    /// Look up a GOG user by exact username
    Search { username: String },
    /// Send a friend request (accepts theirs if they already sent one)
    Add {
        /// Username or GOG user ID
        user: String,
    },
    /// Remove a friend
    Remove {
        /// Username or GOG user ID
        user: String,
    },
}

pub async fn run(command: FriendsCommand, config_dir: &Path) -> Result<i32, NebulaError> {
    let auth_path = auth_file_path(config_dir);
    let auth_client = AuthClient::new()?;
    let mut tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
    let social = SocialClient::new()?;
    let auth = &mut SocialAuth {
        auth_client: &auth_client,
        auth_path: Some(&auth_path),
        tokens: &mut tokens,
    };
    execute(command, config_dir, &social, auth).await
}

async fn execute(
    command: FriendsCommand,
    config_dir: &Path,
    social: &SocialClient,
    auth: &mut SocialAuth<'_>,
) -> Result<i32, NebulaError> {
    match command {
        FriendsCommand::List { online } => {
            let friends = social.fetch_friends(auth).await?;
            let ids: Vec<String> = friends.iter().map(|f| f.user_id.clone()).collect();
            let presence = social.fetch_presence(auth, &ids).await?;
            let rows = friend_rows(friends, presence, online);

            let dir = config_dir.to_path_buf();
            let titles = tokio::task::spawn_blocking(move || load_known_titles(&dir))
                .await
                .unwrap_or_default();
            let known: Vec<KnownGame<'_>> = titles
                .iter()
                .map(|(product_id, title)| KnownGame {
                    client_id: None,
                    product_id: Some(product_id),
                    title,
                })
                .collect();
            for Row { username, presence } in &rows {
                let client_id = presence.client_id.as_deref();
                let title = resolve_game_title(client_id, presence.game_id.as_deref(), &known);
                println!("{}", friend_line(username, presence, title));
            }
            if rows.is_empty() {
                println!("No friends{}.", if online { " online" } else { " yet" });
            }
        }
        FriendsCommand::Requests => {
            let incoming = social.fetch_incoming_requests(auth).await?;
            for request in &incoming {
                println!("{}  wants to be friends", printable(&request.username));
            }
            let outgoing = social.fetch_outgoing_requests(auth).await?;
            for request in &outgoing {
                println!("{}  request sent", printable(&request.username));
            }
            if incoming.is_empty() && outgoing.is_empty() {
                println!("No pending friend requests.");
            }
        }
        FriendsCommand::Accept { user } => {
            let requests = social.fetch_incoming_requests(auth).await?;
            let requests = requests.iter().map(|r| (&r.user_id[..], &r.username[..]));
            let Some(user_id) = resolve_target(&user, requests) else {
                return fail(&format!("{user} has not sent you a friend request"));
            };
            social.accept_friend_request(auth, &user_id).await?;
            println!("You and {user} are now friends.");
        }
        FriendsCommand::Decline { user } => {
            let requests = social.fetch_incoming_requests(auth).await?;
            let requests = requests.iter().map(|r| (&r.user_id[..], &r.username[..]));
            let Some(user_id) = resolve_target(&user, requests) else {
                return fail(&format!("{user} has not sent you a friend request"));
            };
            social.decline_friend_request(auth, &user_id).await?;
            println!("Declined the friend request from {user}.");
        }
        FriendsCommand::Remove { user } => {
            let friends = social.fetch_friends(auth).await?;
            let friends = friends.iter().map(|f| (&f.user_id[..], &f.username[..]));
            let Some(user_id) = resolve_target(&user, friends) else {
                return fail(&format!("{user} is not in your friends list"));
            };
            social.remove_friend(auth, &user_id).await?;
            println!("Removed {user} from your friends.");
        }
        FriendsCommand::Search { username } => {
            let Some(found) = social.find_user(auth, &username).await? else {
                println!("No GOG user named {username} can be found.");
                return Ok(0);
            };
            let relationship = if found.user_id == auth.tokens.user_id {
                "this is you"
            } else {
                match social.fetch_relationship(auth, &found.user_id).await? {
                    Relationship::None => "not connected",
                    Relationship::RequestSent => "request sent",
                    Relationship::RequestReceived => "wants to be friends",
                    Relationship::Friends => "friends",
                }
            };
            println!("{}  {relationship}", printable(&found.username));
        }
        FriendsCommand::Add { user } => {
            let user_id = match social.find_user(auth, &user).await? {
                Some(found) => found.user_id,
                None if is_user_id(&user) => user.clone(),
                None => return fail(&format!("no GOG user named {user} can be found")),
            };
            match social.add_friend(auth, &user_id).await? {
                AddFriendOutcome::RequestSent => println!("Friend request sent to {user}."),
                AddFriendOutcome::Accepted => println!("You and {user} are now friends."),
            }
        }
    }
    Ok(0)
}

fn fail(message: &str) -> Result<i32, NebulaError> {
    eprintln!("error: {message}");
    Ok(1)
}

fn is_user_id(arg: &str) -> bool {
    !arg.is_empty() && arg.bytes().all(|b| b.is_ascii_digit())
}

/// The user ID `arg` stands for, given `(user_id, username)` pairs. Usernames
/// win over IDs, because a username can be all digits.
fn resolve_target<'a>(
    arg: &str,
    users: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<String> {
    users
        .into_iter()
        .find(|(_, username)| username.eq_ignore_ascii_case(arg))
        .map(|(user_id, _)| user_id.to_string())
        .or_else(|| is_user_id(arg).then(|| arg.to_string()))
}

struct Row {
    username: String,
    presence: FriendPresence,
}

fn friend_rows(
    friends: Vec<Friend>,
    mut presence: HashMap<String, FriendPresence>,
    only_online: bool,
) -> Vec<Row> {
    let mut rows: Vec<Row> = friends
        .into_iter()
        .filter_map(|f| {
            let presence = presence.remove(&f.user_id)?;
            let username = f.username;
            Some(Row { username, presence })
        })
        .filter(|r| !only_online || r.presence.state != PresenceState::Offline)
        .collect();
    sort_rows(&mut rows);
    rows
}

/// In a game first, then online, then offline; by name within each.
fn sort_rows(rows: &mut [Row]) {
    rows.sort_by_cached_key(|r| {
        let rank = match r.presence.state {
            PresenceState::InGame => 0,
            PresenceState::Online => 1,
            PresenceState::Offline => 2,
        };
        (rank, r.username.to_lowercase())
    });
}

fn friend_line(username: &str, presence: &FriendPresence, title: Option<&str>) -> String {
    let doing = match presence.state {
        PresenceState::Offline => "Offline",
        PresenceState::Online => "Online",
        PresenceState::InGame => title.unwrap_or("In Game"),
    };
    let mut line = format!("{username}  {doing}");
    if let (PresenceState::InGame, Some(text)) = (presence.state, &presence.status_text) {
        line.push_str(&format!(" ({text})"));
    }
    printable(&line)
}

/// Other people choose their usernames and status text, so control characters
/// in them must not reach the terminal.
fn printable(text: &str) -> String {
    text.replace(char::is_control, "?")
}

/// `(product ID, title)` of every game known on this machine, configured games
/// first. Titles are a nicety, so an unreadable file only loses its titles.
fn load_known_titles(config_dir: &Path) -> Vec<(String, String)> {
    let mut titles = Vec::new();
    let config_path = config_file_path(config_dir);
    if config_path.exists() {
        match AppConfig::load_or_init(&config_path) {
            Ok(config) => titles.extend(
                config
                    .games
                    .into_values()
                    .filter_map(|g| Some((g.gog_id?, g.name))),
            ),
            Err(e) => warn!("failed to read game titles from config.toml: {e}"),
        }
    }
    match load_library_cache(&library_cache_path(config_dir)) {
        Ok(cache) => titles.extend(
            cache
                .into_iter()
                .flat_map(|c| c.games)
                .map(|g| (g.id.to_string(), g.title)),
        ),
        Err(e) => warn!("failed to read game titles from the library cache: {e}"),
    }
    titles
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use nebula_core::auth::AuthTokens;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// GOG for the user `111`: `bob` is number 7, a friend and also someone who
    /// sent a request. Returns every request that would change something.
    async fn run_against_gog(command: FriendsCommand) -> (i32, Vec<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let writes = Arc::new(Mutex::new(Vec::new()));
        let seen = writes.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = vec![0; 4096];
                let read = stream.read(&mut request).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&request[..read]);
                let line = request.split(" HTTP").next().unwrap_or_default();
                let (status, body) = match line {
                    "GET /users/111/friends" => (
                        "200 OK",
                        r#"{"items":[{"user_id":"7","username":"bob","friend_status":"friend"}]}"#,
                    ),
                    "GET /users/111/invitations" => (
                        "200 OK",
                        r#"{"items":[{"friend_user_id":"7","friend_username":"bob"}]}"#,
                    ),
                    "GET /users?username=bob&use_privacy_settings=true" => {
                        ("200 OK", r#"{"id":"7","username":"bob"}"#)
                    }
                    get if get.starts_with("GET ") => ("404 Not Found", ""),
                    write => {
                        seen.lock().unwrap().push(write.to_string());
                        ("204 No Content", "")
                    }
                };
                let answer = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        let mut tokens = AuthTokens {
            user_id: "111".into(),
            username: "me".into(),
            access_token: "a".into(),
            refresh_token: "r".into(),
            expires_at: u64::MAX,
        };
        let auth = &mut SocialAuth {
            auth_client: &AuthClient::with_base_urls(url.clone(), url.clone()).unwrap(),
            auth_path: None,
            tokens: &mut tokens,
        };
        let social = SocialClient::with_base_urls(&url, &url, &url, &url).unwrap();
        let code = execute(command, Path::new("unused"), &social, auth).await;
        server.abort();
        let writes = writes.lock().unwrap().clone();
        (code.unwrap(), writes)
    }

    #[tokio::test]
    async fn test_each_command_makes_its_own_change() {
        use FriendsCommand::{Accept, Add, Decline, Remove};
        type Command = fn(String) -> FriendsCommand;
        let commands: [(Command, &str); 4] = [
            (|user| Accept { user }, "POST /users/111/friends/7"),
            (|user| Decline { user }, "DELETE /users/111/invites/7"),
            (|user| Remove { user }, "DELETE /users/111/friends/7"),
            (|user| Add { user }, "PUT /users/111/friends/7"),
        ];
        for (command, change) in commands {
            let done = run_against_gog(command("bob".into())).await;
            assert_eq!(done, (0, vec![change.to_string()]));
            let unknown = run_against_gog(command("nobody".into())).await;
            assert_eq!(unknown, (1, vec![]), "{change}");
        }
    }

    #[test]
    fn test_only_online_friends_are_listed_when_asked() {
        let friend = |user_id: &str, username: &str| Friend {
            user_id: user_id.into(),
            username: username.into(),
        };
        let names = |only_online| {
            let friends = vec![friend("7", "bob"), friend("8", "amy"), friend("9", "kim")];
            let presence = HashMap::from([
                ("7".to_string(), presence(PresenceState::Offline, None)),
                ("8".to_string(), presence(PresenceState::Online, None)),
                ("9".to_string(), presence(PresenceState::InGame, None)),
            ]);
            friend_rows(friends, presence, only_online)
                .into_iter()
                .map(|r| r.username)
                .collect::<Vec<_>>()
        };
        assert_eq!(names(false), ["kim", "amy", "bob"]);
        assert_eq!(names(true), ["kim", "amy"]);
    }

    fn presence(state: PresenceState, status_text: Option<&str>) -> FriendPresence {
        FriendPresence {
            state,
            client_id: Some("50001000200030004".into()),
            game_id: Some("1456460669".into()),
            status_text: status_text.map(Into::into),
            connect: None,
        }
    }

    #[test]
    fn test_resolve_target_prefers_username_over_numeric_id() {
        let users = [("7", "12345"), ("12345", "bob")];
        let resolve = |arg| resolve_target(arg, users);
        assert_eq!(resolve("12345").as_deref(), Some("7"));
        assert_eq!(resolve("BOB").as_deref(), Some("12345"));
        assert_eq!(resolve("999").as_deref(), Some("999"));
        assert_eq!(resolve("nobody"), None);
    }

    #[test]
    fn test_friend_line_never_shows_ids() {
        let line = |state, text, title| friend_line("alice", &presence(state, text), title);
        use PresenceState::{InGame, Offline, Online};
        assert_eq!(line(InGame, None, None), "alice  In Game");
        assert_eq!(line(InGame, Some("Act 2"), None), "alice  In Game (Act 2)");
        assert_eq!(
            line(InGame, Some("Act 2"), Some("Baldur's Gate 3")),
            "alice  Baldur's Gate 3 (Act 2)"
        );
        assert_eq!(line(Online, None, None), "alice  Online");
        assert_eq!(line(Offline, None, None), "alice  Offline");
    }

    #[test]
    fn test_text_from_other_users_cannot_control_the_terminal() {
        let text = presence(PresenceState::InGame, Some("a\u{1b}[2Jb\nc"));
        let line = friend_line("ali\u{7}ce", &text, None);
        assert_eq!(line, "ali?ce  In Game (a?[2Jb?c)");
    }

    #[test]
    fn test_friends_are_listed_in_game_then_online_then_offline() {
        use PresenceState::{InGame, Offline, Online};
        let friend = |name: &str, state| Row {
            username: name.into(),
            presence: presence(state, None),
        };
        let mut rows = vec![
            friend("zed", Offline),
            friend("bob", Online),
            friend("Amy", Online),
            friend("kim", InGame),
            friend("al", Offline),
        ];
        sort_rows(&mut rows);
        let names: Vec<_> = rows.iter().map(|r| r.username.as_str()).collect();
        assert_eq!(names, ["kim", "Amy", "bob", "al", "zed"]);
    }

    #[test]
    fn test_known_titles_use_configured_games_before_the_library() {
        let dir = std::env::temp_dir().join(format!("nebula_titles_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // Neither file exists: no titles, and nothing is created.
        assert!(load_known_titles(&dir).is_empty());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);

        std::fs::write(
            library_cache_path(&dir),
            r#"{"synced_at":1,"games":[{"id":9,"title":"From library","slug":"g","image":"",
                "works_on":{},"dlc_count":0}],"owned_ids":[9]}"#,
        )
        .unwrap();
        let mut cfg = AppConfig::default_for_host();
        let mut game = cfg.games.values().next().unwrap().clone();
        (game.name, game.gog_id) = ("From config".into(), Some("9".into()));
        cfg.games = [("g".to_string(), game)].into();
        AppConfig::update_locked(&config_file_path(&dir), |c| {
            *c = cfg.clone();
            Ok(())
        })
        .unwrap();
        let titles = load_known_titles(&dir);
        let titles: Vec<_> = titles.iter().map(|(id, t)| (&id[..], &t[..])).collect();
        assert_eq!(titles, [("9", "From config"), ("9", "From library")]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
