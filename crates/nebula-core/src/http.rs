//! Shared setup for the HTTP clients.

use std::sync::{Arc, OnceLock};

use crate::config::NetworkConfig;
use crate::error::NebulaError;
use crate::ip_order::{OrderedResolver, IP_ORDER};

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

/// Sets how this program connects to servers. Call it before the first request:
/// only the first call has an effect.
pub fn configure_network(settings: NetworkConfig) {
    IP_ORDER.configure(settings);
}

/// A client builder with the user agent and the bundled root certificates set,
/// which connects over IPv4 or IPv6 as [`crate::ip_order`] says.
pub fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .user_agent(concat!("gog-nebula/", env!("CARGO_PKG_VERSION")))
        .tls_certs_merge(bundled_root_certs().iter().cloned())
        .dns_resolver(OrderedResolver)
}

/// TLS settings for the live event WebSocket, trusting the same certificates as
/// [`client_builder`]. Built once per process.
///
/// The first call reads the system's certificates from disk, so async code must
/// call this through `spawn_blocking`.
pub(crate) fn wss_tls_config() -> Result<Arc<rustls::ClientConfig>, NebulaError> {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    if let Some(config) = CONFIG.get() {
        return Ok(config.clone());
    }
    let config = build_wss_tls_config()
        .map_err(|e| NebulaError::Pusher(format!("cannot set up TLS: {e}")))?;
    Ok(CONFIG.get_or_init(|| Arc::new(config)).clone())
}

fn build_wss_tls_config() -> Result<rustls::ClientConfig, rustls::Error> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned();
    let verifier =
        rustls_platform_verifier::Verifier::new_with_extra_roots(roots, provider.clone())?;
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .dangerous() // the name of the API for any verifier passed in
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::ip_order::tests::{both_listeners, settle_ip_order};

    #[test]
    fn test_bundled_root_certs_are_all_loaded() {
        assert_eq!(
            bundled_root_certs().len(),
            webpki_root_certs::TLS_SERVER_ROOT_CERTS.len()
        );
    }

    #[tokio::test]
    async fn test_client_connects_over_ipv4_first() {
        let Some((v4, _v6)) = both_listeners().await else {
            return;
        };
        settle_ip_order().await;
        let url = format!("http://localhost:{}/", v4.local_addr().unwrap().port());
        let client = client_builder().no_proxy().build().unwrap();
        let request = tokio::spawn(client.get(url).send());
        let accepted = tokio::time::timeout(Duration::from_secs(3), v4.accept()).await;
        assert!(accepted.is_ok(), "connected over IPv6");
        request.abort();
    }

    #[test]
    fn test_wss_tls_config_is_cached() {
        let config = wss_tls_config().unwrap();
        assert!(Arc::ptr_eq(&config, &wss_tls_config().unwrap()));
        // Offering h2 would let the server pick it, and a WebSocket needs HTTP/1.1.
        assert!(config.alpn_protocols.is_empty());
    }
}
