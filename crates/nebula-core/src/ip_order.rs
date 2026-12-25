//! Whether to connect to a server over IPv4 or IPv6 first.

use std::io;
use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::Duration;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use tokio::net::TcpStream;
use tokio::sync::OnceCell;
use tokio::time::timeout;

use crate::config::NetworkConfig;

/// How long IPv6 has to show that it works where IPv4 did not.
const IPV6_TRIAL_TIMEOUT: Duration = Duration::from_secs(1);
/// Limit for connecting over one of the two, so that the other gets a chance.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The order used by everything that connects to GOG in this process.
pub(crate) static IP_ORDER: IpOrder = IpOrder::new();

/// IPv4 first, unless it does not work or [`NetworkConfig`] says otherwise. The
/// first server that has both kinds of address decides that for the rest of the
/// run, and the other kind stays as the fallback. Once connecting has taken 0.3
/// seconds, the HTTP clients try that one as well; the time is fixed in their
/// library.
pub(crate) struct IpOrder {
    settings: OnceLock<NetworkConfig>,
    ipv6_first: OnceCell<bool>,
}

impl IpOrder {
    const fn new() -> Self {
        Self {
            settings: OnceLock::new(),
            ipv6_first: OnceCell::const_new(),
        }
    }

    /// Only the first call has an effect.
    pub(crate) fn configure(&self, settings: NetworkConfig) {
        let _ = self.settings.set(settings);
    }

    async fn sort(&self, addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
        let settings = self.settings.get().unwrap_or(&NetworkConfig::DEFAULT);
        if !settings.prefer_ipv4 {
            return addrs;
        }
        let (v4, v6): (Vec<_>, Vec<_>) = addrs.into_iter().partition(SocketAddr::is_ipv4);
        if v4.is_empty() || v6.is_empty() {
            return [v4, v6].concat();
        }
        let trial = || async {
            !connects(&v4, settings.effective_ipv4_timeout()).await
                && connects(&v6, IPV6_TRIAL_TIMEOUT).await
        };
        if *self.ipv6_first.get_or_init(trial).await {
            [v6, v4].concat()
        } else {
            [v4, v6].concat()
        }
    }

    /// Connects to `host` (`name:port`).
    pub(crate) async fn connect(&self, host: &str) -> io::Result<TcpStream> {
        self.connect_to(tokio::net::lookup_host(host).await?.collect())
            .await
    }

    async fn connect_to(&self, addrs: Vec<SocketAddr>) -> io::Result<TcpStream> {
        let addrs = self.sort(addrs).await;
        let mut result = Err(io::ErrorKind::AddrNotAvailable.into());
        for same_kind in addrs.chunk_by(|a, b| a.is_ipv4() == b.is_ipv4()) {
            result = match timeout(CONNECT_TIMEOUT, TcpStream::connect(same_kind)).await {
                Ok(Ok(stream)) => return Ok(stream),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(io::ErrorKind::TimedOut.into()),
            };
        }
        result
    }
}

async fn connects(addrs: &[SocketAddr], limit: Duration) -> bool {
    matches!(timeout(limit, TcpStream::connect(addrs)).await, Ok(Ok(_)))
}

/// Looks up names for the HTTP clients, in the order of [`IP_ORDER`].
pub(crate) struct OrderedResolver;

impl Resolve for OrderedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            // The port is only for the trial, because the real one is not known
            // here (it can be a proxy's). With port 0, the client fills it in.
            let addrs = tokio::net::lookup_host((name.as_str(), 443)).await?;
            let mut addrs = IP_ORDER.sort(addrs.collect()).await;
            addrs.iter_mut().for_each(|addr| addr.set_port(0));
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Instant;

    use tokio::net::{TcpListener, TcpSocket};

    use super::*;

    const SOON: Duration = Duration::from_millis(500);

    /// Listeners on the same port of `127.0.0.1` and `::1`. `None` on a machine
    /// without IPv6, where there is nothing to choose.
    pub(crate) async fn both_listeners() -> Option<(TcpListener, TcpListener)> {
        for _ in 0..20 {
            let v6 = TcpListener::bind("[::1]:0").await.ok()?;
            let port = v6.local_addr().unwrap().port();
            if let Ok(v4) = TcpListener::bind(("127.0.0.1", port)).await {
                return Some((v4, v6));
            }
        }
        panic!("no port is free for both");
    }

    /// The addresses of both listeners, IPv6 first as the system returns them.
    fn addrs(v4: &TcpListener, v6: &TcpListener) -> Vec<SocketAddr> {
        vec![v6.local_addr().unwrap(), v4.local_addr().unwrap()]
    }

    /// Has the trial of [`IP_ORDER`] behind it, with IPv4 first, so that no test
    /// server sees its connection.
    pub(crate) async fn settle_ip_order() {
        let nobody = vec![refused("127.0.0.1"), refused("[::1]")];
        IP_ORDER.sort(nobody).await;
    }

    fn refused(addr: &str) -> SocketAddr {
        format!("{addr}:1").parse().unwrap()
    }

    /// An IPv4 address where connecting hangs: its queue is full.
    async fn hanging() -> (TcpListener, Vec<TcpStream>) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(0).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut queue = Vec::new();
        while let Ok(stream) =
            tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(addr)).await
        {
            queue.push(stream.unwrap());
        }
        (listener, queue)
    }

    #[tokio::test]
    async fn test_ipv4_goes_first() {
        let Some((v4, v6)) = both_listeners().await else {
            return;
        };
        let sorted = IpOrder::new().sort(addrs(&v4, &v6)).await;
        assert_eq!(sorted, [v4.local_addr().unwrap(), v6.local_addr().unwrap()]);
    }

    #[tokio::test]
    async fn test_ipv6_goes_first_when_ipv4_hangs_and_only_the_first_time_waits() {
        let Some((_, v6)) = both_listeners().await else {
            return;
        };
        let (v4, _queue) = hanging().await;
        let order = IpOrder::new();
        let both = [v4.local_addr().unwrap(), v6.local_addr().unwrap()];

        let started = Instant::now();
        let sorted = order.sort(both.to_vec()).await;
        assert_eq!(sorted, [both[1], both[0]]);
        assert!(
            started.elapsed() >= Duration::from_secs(1),
            "IPv4 had less time"
        );
        assert!(started.elapsed() < Duration::from_secs(1) + SOON);

        let started = Instant::now();
        assert_eq!(order.sort(both.to_vec()).await, [both[1], both[0]]);
        assert!(started.elapsed() < SOON, "waited again");
    }

    #[tokio::test]
    async fn test_the_timeout_can_be_set_once() {
        let Some((_, v6)) = both_listeners().await else {
            return;
        };
        let (v4, _queue) = hanging().await;
        let order = IpOrder::new();
        for ipv4_timeout_ms in [300, 5000] {
            order.configure(NetworkConfig {
                ipv4_timeout_ms,
                ..NetworkConfig::DEFAULT
            });
        }
        let both = [v4.local_addr().unwrap(), v6.local_addr().unwrap()];
        let started = Instant::now();
        assert_eq!(order.sort(both.to_vec()).await, [both[1], both[0]]);
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert!(started.elapsed() < Duration::from_millis(300) + SOON);
    }

    #[tokio::test]
    async fn test_without_the_preference_the_order_stays_and_nothing_is_tried() {
        let order = IpOrder::new();
        order.configure(NetworkConfig {
            prefer_ipv4: false,
            ..NetworkConfig::DEFAULT
        });
        for both in [
            [refused("[::1]"), refused("127.0.0.1")],
            [refused("127.0.0.1"), refused("[::1]")],
        ] {
            assert_eq!(order.sort(both.to_vec()).await, both);
        }
        assert!(order.ipv6_first.get().is_none());
    }

    #[tokio::test]
    async fn test_ipv6_goes_first_at_once_when_ipv4_fails() {
        let Some((_, v6)) = both_listeners().await else {
            return;
        };
        let both = [refused("127.0.0.1"), v6.local_addr().unwrap()];
        let started = Instant::now();
        let sorted = IpOrder::new().sort(both.to_vec()).await;
        assert_eq!(sorted, [both[1], both[0]]);
        assert!(started.elapsed() < SOON);
    }

    #[tokio::test]
    async fn test_the_first_answer_holds_for_the_whole_run() {
        let Some((v4, v6)) = both_listeners().await else {
            return;
        };
        // Neither works, for example while offline.
        let order = IpOrder::new();
        let neither = [refused("[::1]"), refused("127.0.0.1")];
        let ipv4_first = [neither[1], neither[0]];
        assert_eq!(order.sort(neither.to_vec()).await, ipv4_first);
        let other = [refused("127.0.0.1"), v6.local_addr().unwrap()];
        assert_eq!(order.sort(other.to_vec()).await, other);

        // IPv4 works, and later does not.
        let order = IpOrder::new();
        order.sort(addrs(&v4, &v6)).await;
        assert_eq!(order.sort(other.to_vec()).await, other);
    }

    #[tokio::test]
    async fn test_a_server_with_one_kind_of_address_decides_nothing() {
        let order = IpOrder::new();
        for only in [refused("127.0.0.1"), refused("[::1]")] {
            assert_eq!(order.sort(vec![only]).await, [only]);
        }
        assert!(order.ipv6_first.get().is_none());
    }

    #[tokio::test]
    async fn test_connect_falls_back_to_the_other_kind() {
        let Some((v4, v6)) = both_listeners().await else {
            return;
        };
        let order = IpOrder::new();
        let stream = order.connect_to(addrs(&v4, &v6)).await.unwrap();
        assert!(stream.peer_addr().unwrap().is_ipv4());
        // Later in the run, IPv4 stops working.
        let (hanging, _queue) = hanging().await;
        for v4 in [refused("127.0.0.1"), hanging.local_addr().unwrap()] {
            let both = vec![v4, v6.local_addr().unwrap()];
            let connecting = tokio::time::timeout(CONNECT_TIMEOUT * 2, order.connect_to(both));
            let stream = connecting.await.expect("stuck on IPv4").unwrap();
            assert!(stream.peer_addr().unwrap().is_ipv6());
        }
        assert!(order.connect_to(vec![]).await.is_err());
    }
}
