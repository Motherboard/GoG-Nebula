//! The power profile of the system.

use std::future::Future;

use tracing::debug;
use zbus::Connection;

const SERVICE: &str = "org.freedesktop.UPower.PowerProfiles";
const PATH: &str = "/org/freedesktop/UPower/PowerProfiles";

/// Keeps the system in its performance profile for as long as this runs. In the
/// power-saver profile the processor is slow to speed up, and a Windows game
/// takes more than twice as long to start.
///
/// The system goes back to the user's profile when the connection closes, so
/// also if Nebula crashes. Without such a service, nothing happens.
pub(crate) async fn hold_performance(bus: impl Future<Output = zbus::Result<Connection>>) {
    let held = async {
        let bus = bus.await?;
        let request = ("performance", "A game is running", "gog-nebula");
        bus.call_method(Some(SERVICE), PATH, Some(SERVICE), "HoldProfile", &request)
            .await?;
        Ok::<_, zbus::Error>(bus)
    };
    match held.await {
        Ok(_bus) => std::future::pending().await,
        Err(e) => debug!("could not ask for the performance power profile: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::StreamExt;
    use tokio::sync::mpsc;
    use tokio::task::JoinSet;
    use tokio::time::timeout;
    use zbus::connection::Builder;
    use zbus::MessageStream;

    use super::*;

    /// Stands in for the system's power profile service.
    struct FakeProfiles(mpsc::UnboundedSender<String>);

    #[zbus::interface(name = "org.freedesktop.UPower.PowerProfiles")]
    impl FakeProfiles {
        fn hold_profile(&self, profile: String, _reason: String, _application: String) -> u32 {
            self.0.send(profile).unwrap();
            1
        }
    }

    /// The service ends a hold when the connection that asked for it closes.
    #[tokio::test]
    async fn test_performance_is_held_until_the_task_is_aborted() {
        let (ours, theirs) = tokio::net::UnixStream::pair().unwrap();
        let (tx, mut held) = mpsc::unbounded_channel();
        let server = Builder::unix_stream(theirs)
            .server(zbus::Guid::generate())
            .unwrap()
            .p2p()
            .serve_at(PATH, FakeProfiles(tx))
            .unwrap()
            .build();
        let mut tasks = JoinSet::new();
        tasks.spawn(hold_performance(Builder::unix_stream(ours).p2p().build()));
        let limit = Duration::from_secs(5);
        let server = timeout(limit, server).await.unwrap().unwrap();
        let mut messages = MessageStream::from(&server);

        let profile = timeout(limit, held.recv()).await.unwrap();
        assert_eq!(profile.as_deref(), Some("performance"));
        let closed = async { while let Some(Ok(_)) = messages.next().await {} };
        tokio::pin!(closed);
        let early = timeout(Duration::from_millis(200), &mut closed).await;
        assert!(early.is_err(), "released while the game runs");

        tasks.abort_all();
        let released = timeout(limit, closed).await;
        assert!(released.is_ok(), "still held after the game");
    }
}
