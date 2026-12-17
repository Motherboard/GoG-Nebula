//! Shared setup for the HTTP clients.

use std::sync::OnceLock;

/// Mozilla's root certificates, bundled in the binary.
///
/// With reqwest's `rustls` feature, certificates are verified against the
/// operating system's trust store, and building a client fails outright when
/// that store is empty. These roots are trusted in addition to the system
/// store, not only when it is empty: that keeps the client buildable, so
/// commands that never go online (such as `play --offline`) still start, and
/// keeps HTTPS working on systems without a CA bundle. It also means a CA that
/// an administrator removed from the system store is still trusted here, as it
/// was before reqwest 0.13, when only these bundled roots were used.
fn bundled_root_certs() -> &'static [reqwest::Certificate] {
    static ROOTS: OnceLock<Vec<reqwest::Certificate>> = OnceLock::new();
    ROOTS.get_or_init(|| {
        webpki_root_certs::TLS_SERVER_ROOT_CERTS
            .iter()
            .filter_map(|der| reqwest::Certificate::from_der(der).ok())
            .collect()
    })
}

/// A client builder with the user agent and the bundled root certificates set.
pub(crate) fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .user_agent(concat!("gog-nebula/", env!("CARGO_PKG_VERSION")))
        .tls_certs_merge(bundled_root_certs().iter().cloned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bundled_root_certs_are_all_loaded() {
        assert_eq!(
            bundled_root_certs().len(),
            webpki_root_certs::TLS_SERVER_ROOT_CERTS.len()
        );
    }
}
