//! Which game on this machine GOG means by its IDs.

use std::collections::{BTreeMap, HashMap};

use crate::config::GameConfig;
use crate::library::{LibraryCache, OwnedGame};

/// The games known on this machine.
#[derive(Clone, Copy)]
pub struct KnownGames<'a> {
    /// The installed ones, by slug.
    pub configured: &'a BTreeMap<String, GameConfig>,
    /// What the installed games sign in with, by slug, as far as it is known.
    pub client_ids: &'a HashMap<String, String>,
    pub library: Option<&'a LibraryCache>,
}

impl<'a> KnownGames<'a> {
    /// The installed game, with its slug: by client ID if any game has it,
    /// otherwise by product ID.
    pub fn installed(
        &self,
        client_id: Option<&str>,
        product_id: Option<&str>,
    ) -> Option<(&'a str, &'a GameConfig)> {
        let games = || {
            self.configured
                .iter()
                .map(|(slug, game)| (slug.as_str(), game))
        };
        let signs_in_as = |slug: &str| self.client_ids.get(slug).map(String::as_str);
        games()
            .find(|(slug, _)| client_id.is_some() && signs_in_as(slug) == client_id)
            .or_else(|| {
                games().find(|(_, g)| product_id.is_some() && g.gog_id.as_deref() == product_id)
            })
    }

    /// The game in the library.
    pub fn owned(&self, product_id: &str) -> Option<&'a OwnedGame> {
        let id: u64 = product_id.parse().ok()?;
        self.library?.games.iter().find(|g| g.id == id)
    }

    /// The game's title; what the user calls an installed game comes first.
    pub fn title(&self, client_id: Option<&str>, product_id: Option<&str>) -> Option<&'a str> {
        let installed = self.installed(client_id, product_id);
        installed
            .map(|(_, game)| game.name.as_str())
            .or_else(|| Some(self.owned(product_id?)?.title.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;

    #[test]
    fn test_games_are_found_by_client_id_and_then_by_product_id() {
        let any_game = AppConfig::default_for_host().games.into_values().next();
        let game = |name: &str, id: Option<&str>| GameConfig {
            name: name.into(),
            gog_id: id.map(Into::into),
            ..any_game.clone().unwrap()
        };
        let configured = BTreeMap::from([
            ("a".into(), game("Product 9", Some("9"))),
            ("b".into(), game("Client 555", Some("10"))),
            ("c".into(), game("No IDs", None)),
        ]);
        let client_ids = HashMap::from([("b".into(), "555".into())]);
        let library: LibraryCache = serde_json::from_str(
            r#"{"synced_at":1,"games":[{"id":9,"title":"Owned 9","slug":"x"},
                {"id":11,"title":"Owned 11","slug":"y"}]}"#,
        )
        .unwrap();
        let mut games = KnownGames {
            configured: &configured,
            client_ids: &client_ids,
            library: Some(&library),
        };
        for (client_id, product_id, slug, title) in [
            (Some("555"), Some("9"), Some("b"), Some("Client 555")),
            (Some("1"), Some("9"), Some("a"), Some("Product 9")),
            (None, Some("11"), None, Some("Owned 11")),
            (Some("1"), Some("2"), None, None),
            (None, None, None, None),
        ] {
            let installed = games.installed(client_id, product_id);
            assert_eq!(installed.map(|(slug, _)| slug), slug);
            assert_eq!(games.title(client_id, product_id), title);
        }
        assert!(games.owned("11").is_some() && games.owned("10").is_none());
        games.library = None;
        assert_eq!(games.title(None, Some("11")), None);
    }
}
