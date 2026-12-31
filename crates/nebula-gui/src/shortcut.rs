//! The entry of a game in the desktop's application menu.

/// What the entry of this game is called, and how its window belongs to it.
pub fn entry_id(slug: &str) -> String {
    let is_safe = |c: char| c.is_ascii_alphanumeric() || "-_.".contains(c);
    let name = slug.chars().map(|c| if is_safe(c) { c } else { '_' });
    format!("gog-nebula-{}", name.collect::<String>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_file_name_is_safe() {
        for (slug, id) in [
            ("baldurs-gate-3_v1.0", "gog-nebula-baldurs-gate-3_v1.0"),
            ("../x y", "gog-nebula-.._x_y"),
            ("żółw\n%f", "gog-nebula-___w__f"),
        ] {
            assert_eq!(entry_id(slug), id);
        }
    }
}
