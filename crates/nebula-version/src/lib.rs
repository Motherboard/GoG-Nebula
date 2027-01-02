//! Which version of Nebula this is.

#[cfg(test)]
mod build_info;

/// The version, and the commit it was built from if that is known. For people:
/// GOG is only told the version.
pub const VERSION: &str = env!("NEBULA_VERSION");

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn test_this_build_names_its_commit() {
        let now = build_info::describe(env!("CARGO_PKG_VERSION"), Path::new("../.."));
        assert_eq!(VERSION.split(' ').next(), now.split(' ').next());
        // Only whether there is one: it can have changed since the build.
        assert_eq!(VERSION.contains('('), now.contains('('));
    }
}
