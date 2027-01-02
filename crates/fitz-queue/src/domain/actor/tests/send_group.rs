//! Messages of separate requests in one transaction.

use super::*;
use crate::domain::actor::enqueue::QueueSend;

fn load(store: &Arc<cntryl_midge::Engine>, key: &QueueKey, clock: &MockClock) -> QueueActor {
    QueueActor::with_clock(
        key.family,
        key.clone(),
        store.clone(),
        Box::new(clock.clone()),
        None,
        crate::utils::idempotency::default_dedup_store(),
    )
}

fn send(body: &'static [u8], delay_seconds: Option<u64>) -> QueueSend {
    QueueSend {
        body: Bytes::from_static(body),
        delay_seconds,
        ..QueueSend::default()
    }
}

fn reserved_bodies(actor: &mut QueueActor) -> Vec<Bytes> {
    match actor.handle_receive_for_session(7, 30, Some(10)) {
        QueueResponse::Received { messages } => {
            messages.into_iter().map(|message| message.body).collect()
        }
        other => panic!("expected messages, found {other:?}"),
    }
}

#[test]
fn should_restore_messages_that_were_sent_together() {
    // Arrange
    let mut key = unique_queue_key("send-group");
    key.family = RouteFamily::new(1);
    let store = create_test_engine_with_cfs(vec![1]);
    let clock = MockClock::new();
    let mut actor = load(&store, &key, &clock);
    let sends = [send(b"a", None), send(b"later", Some(60)), send(b"b", None)];
    let responses = actor.handle_sends(&sends);
    drop(actor);

    // Act
    let mut restored = load(&store, &key, &clock);
    let ready = reserved_bodies(&mut restored);
    clock.advance(Duration::from_secs(61));
    restored.process_due_work();
    let counts = restored.live_counts();
    let next = restored.handle_sends(&[send(b"c", None)]);

    // Assert
    assert!(responses
        .iter()
        .all(|response| matches!(response, QueueResponse::Sent { .. })));
    assert_eq!(ready, [&b"a"[..], b"b"]);
    assert_eq!(counts.delayed, 0);
    assert!(matches!(next[..], [QueueResponse::Sent { id }] if id.as_u64() > 3));
}
