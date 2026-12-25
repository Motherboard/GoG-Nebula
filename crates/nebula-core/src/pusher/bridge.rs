//! Passes GOG's live events on to running games.

use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;

use super::transport::{PusherCommands, PusherEvent};
use crate::comm::{CommEvent, CommHandle};

/// Subscribes to every topic a game asks for, and gives the games the messages.
/// It runs until the GOG session ends; to stop it earlier, abort the task.
pub fn spawn_bridge(comm: CommHandle, pusher: PusherCommands) -> JoinHandle<()> {
    // Listen before the task starts, or it would miss what happens until then.
    let mut pusher_events = pusher.subscribe_events();
    let mut game_events = comm.subscribe_events();
    tokio::spawn(async move {
        let subscribe_all = || {
            for topic in comm.subscribed_topics() {
                pusher.subscribe_topic(&topic);
            }
        };
        // The connection may have been up before the games were.
        subscribe_all();
        loop {
            tokio::select! {
                event = pusher_events.recv() => match event {
                    Ok(PusherEvent::TopicMessage { topic, content, id, .. }) => {
                        comm.forward_topic_message(&topic, &content, id);
                    }
                    Ok(PusherEvent::Connected) | Err(RecvError::Lagged(_)) => subscribe_all(),
                    Ok(PusherEvent::Disconnected) => {}
                    Ok(PusherEvent::AuthLost) | Err(RecvError::Closed) => return,
                },
                event = game_events.recv() => match event {
                    Ok(CommEvent::TopicSubscribed { topic }) => pusher.subscribe_topic(&topic),
                    Ok(_) => {}
                    Err(RecvError::Lagged(_)) => subscribe_all(),
                    Err(RecvError::Closed) => return,
                },
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::time::Duration;

    use super::*;
    use crate::comm::handle::test_util::FakeGame;
    use crate::pusher::transport::test_util::FakePusher;

    async fn soon<T>(what: &str, future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .unwrap_or_else(|_| panic!("timed out: {what}"))
    }

    async fn requested(pusher: &mut FakePusher) -> String {
        soon("a subscription", pusher.requested_topic()).await
    }

    #[tokio::test]
    async fn test_bridge_subscribes_game_topics_on_attach_and_after_reconnect() {
        let (game, mut pusher) = (FakeGame::connect(), FakePusher::new());
        game.subscribe("gameplay");
        let bridge = spawn_bridge(game.comm.clone(), pusher.commands.clone());
        assert_eq!(requested(&mut pusher).await, "gameplay", "on attach");
        for _ in 0..2 {
            pusher.emit(PusherEvent::Connected);
            assert_eq!(requested(&mut pusher).await, "gameplay");
            pusher.emit(PusherEvent::Disconnected);
        }
        assert!(pusher.nothing_requested());
        bridge.abort();
    }

    #[tokio::test]
    async fn test_bridge_subscribes_a_topic_when_the_game_asks() {
        let (game, mut pusher) = (FakeGame::connect(), FakePusher::new());
        // Both happen before the bridge first runs, and neither is missed.
        let bridge = spawn_bridge(game.comm.clone(), pusher.commands.clone());
        pusher.emit(PusherEvent::Connected);
        game.subscribe("gameplay");
        assert_eq!(requested(&mut pusher).await, "gameplay");
        game.subscribe("later");
        while requested(&mut pusher).await != "later" {}
        bridge.abort();
    }

    #[tokio::test]
    async fn test_bridge_forwards_topic_content_unchanged() {
        let (mut game, pusher) = (FakeGame::connect(), FakePusher::new());
        game.subscribe("chat");
        let bridge = spawn_bridge(game.comm.clone(), pusher.commands.clone());
        let content = "{ \"key\":\"unknown\",\"data\":{\"b\":1, \"a\":\"<\u{e9}\\n>\"}} ";
        pusher.emit(PusherEvent::TopicMessage {
            topic: "chat".into(),
            content: content.into(),
            id: u64::MAX,
            parsed: None,
        });
        let message = soon("the message", game.next_message()).await;
        assert_eq!(message.topic.as_deref(), Some("chat"));
        assert_eq!(message.content.as_deref(), Some(content));
        assert_eq!(message.id, Some(u64::MAX));
        bridge.abort();
    }

    #[tokio::test]
    async fn test_bridge_recovers_topics_after_missing_events() {
        let (game, mut pusher) = (FakeGame::connect(), FakePusher::new());
        let bridge = spawn_bridge(game.comm.clone(), pusher.commands.clone());
        tokio::task::yield_now().await;
        // Nothing here waits, so the bridge gets to run only after the burst.
        game.subscribe("gameplay");
        for _ in 0..64 {
            game.emit(CommEvent::ClientConnected);
        }
        assert_eq!(requested(&mut pusher).await, "gameplay", "game events");
        pusher.emit(PusherEvent::Connected);
        pusher.flood();
        assert_eq!(requested(&mut pusher).await, "gameplay", "live events");
        bridge.abort();
    }

    #[tokio::test]
    async fn test_bridge_ends_with_the_gog_session() {
        let (game, pusher) = (FakeGame::connect(), FakePusher::new());
        let bridge = spawn_bridge(game.comm.clone(), pusher.commands.clone());
        pusher.emit(PusherEvent::AuthLost);
        soon("the bridge to end", bridge).await.unwrap();
    }
}
