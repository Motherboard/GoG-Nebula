use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum NebulaError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("frame payload size {size} exceeds maximum {max} bytes")]
    FrameTooLarge { size: usize, max: usize },

    #[error("invalid authorization code: {0}")]
    InvalidAuthCode(String),

    #[error("authentication error: {0}")]
    Auth(String),

    #[error("authentication HTTP {status}: {message}")]
    AuthHttp { status: u16, message: String },

    /// A GOG friends, presence or invite request failed with this HTTP status.
    #[error("GOG request failed (HTTP {status})")]
    SocialHttp { status: u16 },

    /// Like [`Self::SocialHttp`], with a reason GOG named and we know.
    #[error("{}", .code.user_message())]
    SocialApi { status: u16, code: SocialErrorCode },

    /// GOG refused an invite to a game, or the game's token for it. Says nothing
    /// about the user's own GOG session.
    #[error("GOG did not accept the invite (HTTP {status})")]
    GameInviteRejected { status: u16 },

    /// GOG's live event service failed or sent something unreadable. Never
    /// contains a token or a pushed message.
    #[error("GOG live events: {0}")]
    Pusher(String),

    // Messages here reach the GUI too: no CLI commands. The CLI adds its own
    // hints where it prints errors.
    #[error("not signed in to GOG")]
    NotLoggedIn,

    #[error("corrupt auth file {}: {reason}; sign in again", path.display())]
    CorruptAuthFile { path: PathBuf, reason: String },

    #[error(
        "could not find the install directory for {slug}: no nebula-install.json, gameinfo or goggame-*.info within {depth} levels of {}; set the game's folder",
        exe.display()
    )]
    InstallDirNotFound {
        slug: String,
        depth: usize,
        exe: PathBuf,
    },

    #[error("configuration error: {0}")]
    Config(String),

    #[error("unknown game slug: {0}")]
    GameNotFound(String),

    /// `path` is empty if none was chosen.
    #[error(
        "{}. Choose an existing folder; an empty one becomes a new prefix",
        refused_prefix(path)
    )]
    PrefixNotFound { path: PathBuf },

    #[error("invalid path for {field}: {}", path.display())]
    InvalidPath { field: &'static str, path: PathBuf },

    /// Another program, or another part of this one, works on the game.
    #[error("{name} is running or being updated")]
    GameBusy { name: String },

    /// Something began to change the game's files and did not end.
    #[error("The files of {name} are not complete. Update it before you play")]
    UpdateUnfinished { slug: String, name: String },

    #[error("address {0} is already in use (is GOG Galaxy running?)")]
    PortInUse(SocketAddr),

    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("JSON serialization/deserialization failed: {0}")]
    Json(#[from] serde_json::Error),

    #[error("TOML parse failed: {0}")]
    TomlDe(#[from] toml::de::Error),

    #[error("TOML serialize failed: {0}")]
    TomlSer(#[from] toml::ser::Error),

    #[error("insufficient disk space: need {required} bytes, only {available} bytes available")]
    InsufficientSpace { required: u64, available: u64 },

    /// `download` and `available` in bytes. The game's files can still be changed
    /// directly, if the user agrees.
    #[error("There is not enough free disk space to download this update first")]
    NoRoomToDownloadFirst {
        slug: String,
        download: u64,
        available: u64,
    },

    #[error("build not found: {0}")]
    BuildNotFound(String),

    #[error("checksum mismatch for {}: expected {expected}, got {actual}", path.display())]
    ChecksumMismatch {
        path: PathBuf,
        expected: String,
        actual: String,
    },

    #[error(
        "This isn't a GOG game: no GOG metadata found for {}. Only GOG games can be added.",
        path.display()
    )]
    NotAGogGame { path: PathBuf },

    /// Adding a game was asked with neither its folder nor its executable.
    #[error("Choose the game's folder or executable.")]
    NoGamePath,

    /// The executable has GOG metadata of a different game than the folder.
    #[error("{} belongs to a different game than {}.", exe.display(), dir.display())]
    DifferentGame { exe: PathBuf, dir: PathBuf },

    /// Adding a game needs this account's synced library (to check ownership).
    /// Frontends append how to sign in and sync.
    #[error("Sign in and sync your GOG library first")]
    LibraryNotSynced,

    /// The game isn't owned by the signed-in account. Frontends append how to
    /// sync, in case it was bought recently.
    #[error("{name} isn't in your GOG library")]
    NotOwned { name: String },

    #[error("operation cancelled")]
    Cancelled,

    /// The runner gave up while it fetched Proton or the Steam Runtime.
    #[error("{name} could not be downloaded or installed. Check your internet connection and free disk space, then try again")]
    RuntimeNotInstalled { name: String },

    /// The runner exited before it started the game, and did not name a reason
    /// that Nebula knows.
    #[error("umu-run stopped before the game started. If Proton or the Steam Runtime is not installed yet, connect to the internet, press Updates to download GE-Proton, and try again. Otherwise check the Proton version in the settings")]
    RunnerGaveUp,

    #[error("{} was not found. It starts Windows games: install umu-launcher 1.4 or newer, or set its path in the settings", path.display())]
    UmuNotFound { path: PathBuf },

    #[error("{} is version {version}, which is too old. Nebula needs umu-run 1.4 or newer: update it, or set the path of another one in the settings", path.display())]
    UmuTooOld { path: PathBuf, version: String },

    #[error("The download is damaged. Try again")]
    DamagedDownload,

    /// By umu or another Nebula.
    #[error("Proton is already being installed")]
    ProtonLocked,

    #[error("download error: {0}")]
    Download(String),
}

fn refused_prefix(path: &Path) -> String {
    if path.as_os_str().is_empty() {
        "A Windows game needs a Wine prefix".into()
    } else {
        format!("The Wine prefix {} does not exist", path.display())
    }
}

/// Reasons GOG's social services give for refusing a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocialErrorCode {
    InviteExists,
    FriendExists,
    OppositeInviteExists,
    InviteNotExist,
    ReceiverDisallowedInviting,
    SenderDisallowedInviting,
    SenderBlockedReceiver,
    ReceiverBlockedSender,
}

impl SocialErrorCode {
    /// `None` for a reason we do not know.
    pub fn from_gog(error: &str) -> Option<Self> {
        Some(match error {
            "invite_exists" => Self::InviteExists,
            "friend_exists" => Self::FriendExists,
            "opposite_invite_exists" => Self::OppositeInviteExists,
            "invite_not_exist" => Self::InviteNotExist,
            "receiver_disallowed_inviting" => Self::ReceiverDisallowedInviting,
            "sender_disallowed_inviting" => Self::SenderDisallowedInviting,
            "sender_blocked_receiver" => Self::SenderBlockedReceiver,
            "receiver_blocked_sender" => Self::ReceiverBlockedSender,
            _ => return None,
        })
    }

    pub fn user_message(self) -> &'static str {
        match self {
            Self::InviteExists => "You already sent this person a friend request.",
            Self::FriendExists => "You are already friends.",
            Self::OppositeInviteExists => "This person already sent you a friend request.",
            Self::InviteNotExist => "This friend request no longer exists.",
            Self::ReceiverDisallowedInviting => "This person does not accept invites.",
            Self::SenderDisallowedInviting => "Your GOG privacy settings do not allow invites.",
            Self::SenderBlockedReceiver => "You have blocked this person.",
            Self::ReceiverBlockedSender => "This person does not accept invites from you.",
        }
    }
}
