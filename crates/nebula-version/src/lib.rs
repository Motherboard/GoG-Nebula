//! Which version of Nebula this is.

#[cfg(test)]
mod build_info;

/// The version, and the commit it was built from if that is known. For people:
/// GOG is only told the version.
pub const VERSION: &str = env!("NEBULA_VERSION");
