//! What still reaches a session after its subscription ended.

use super::fixture::{wait_until, Fixture, ROUTE};
use super::*;

const UNSUBSCRIBE: u16 = 502;
const UNSUBSCRIBE_ALL: u16 = 503;
const BLOCKED: &str = "notice://acme/app/blocked";
const LAST: &str = "notice://acme/app/last";
const WAITING: usize = 100;

/// What session 8 got of the messages that waited when `end` ended its
/// subscription, and how many messages were counted as lost.
fn deliveries_after(end: impl FnOnce(&Fixture, u64)) -> (Vec<Bytes>, u64) {
    let fixture = Fixture::new();
    let (entered, blocked) = crossbeam_channel::unbounded();
    let (release, released) = crossbeam_channel::unbounded();
    let _ = fixture.subscribe(7, BLOCKED);
    fixture.connect(
        7,
        Arc::new(BlockingSink {
            entered,
            release: released,
        }),
    );
    fixture.publish(BLOCKED, b"event");
    let in_progress = blocked.recv_timeout(Duration::from_secs(10));
    in_progress.expect("the first delivery blocks");
    let (_, id) = fixture.subscribe(8, ROUTE);
    for _ in 0..WAITING {
        fixture.publish(ROUTE, b"waiting");
    }

    end(&fixture, id);
    let inbox = Arc::new(Mailbox::new(1_024));
    fixture.connect(8, inbox.clone());
    fixture.publish(ROUTE, b"later");
    let (last, _) = fixture.subscribe(9, LAST);
    fixture.publish(LAST, b"event");
    drop(release);
    wait_until("the backlog to drain", || !last.receiver().is_empty());

    let payloads = inbox.receiver().try_iter().map(|envelope| {
        let frame = envelope.into_payload::<FrameContext>().expect("frame");
        frame.payload
    });
    (payloads.collect(), fixture.dropped())
}

fn unsubscribe(fixture: &Fixture, id: u64) {
    let answer = fixture.request(8, UNSUBSCRIBE, encode_notice_unsubscribe(id));
    assert_eq!(answer[..], [0]);
}

fn unsubscribe_all(fixture: &Fixture, _id: u64) {
    let answer = fixture.request(8, UNSUBSCRIBE_ALL, Bytes::new());
    assert_eq!(answer[..], [0]);
}

/// The session's address stays registered, so only the end of its subscriptions
/// can stop the messages.
fn disconnect(fixture: &Fixture, _id: u64) {
    let cleanup = fitz_core::runtime::SessionCleanup { session_id: 8 };
    let notice = RouteAddress::new(fixture.family, Route::new("notice://cleanup"));
    let answer = fixture
        .sink
        .deliver_high_priority(Envelope::new(notice, cleanup));
    answer.expect("cleanup handled");
}

#[test]
fn should_not_deliver_waiting_messages_when_the_subscription_has_ended() {
    // Arrange
    type End = fn(&Fixture, u64);
    let ends: [(&str, End); 3] = [
        ("UNSUBSCRIBE", unsubscribe),
        ("UNSUBSCRIBE_ALL", unsubscribe_all),
        ("disconnect", disconnect),
    ];

    // Act
    let outcomes = ends.map(|(name, end)| {
        let (delivered, dropped) = deliveries_after(end);
        (name, delivered.len(), dropped)
    });

    // Assert
    assert_eq!(
        outcomes,
        outcomes.map(|(name, ..)| (name, 0, 0)),
        "nobody wanted them, so none arrived and none was lost"
    );
}

#[test]
fn should_deliver_only_newer_messages_when_a_pattern_is_subscribed_again() {
    // Arrange
    let mut second_id = 0;
    let end = |fixture: &Fixture, id| {
        unsubscribe(fixture, id);
        second_id = fixture.subscribe(8, ROUTE).1;
    };

    // Act
    let (delivered, dropped) = deliveries_after(end);

    // Assert
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0][..8], second_id.to_be_bytes());
    assert!(delivered[0].ends_with(b"later"));
    assert_eq!(dropped, 0);
}

/// The subscription ends while the delivery thread waits for the full session.
#[test]
fn should_stop_retrying_when_the_subscription_ends() {
    // Arrange
    let fixture = Fixture::new();
    let (_, id) = fixture.subscribe(8, ROUTE);
    let (attempted, attempts) = crossbeam_channel::unbounded();
    let (proceed, proceeds) = crossbeam_channel::unbounded();
    let session = Arc::new(FullSink {
        attempted,
        proceeds,
    });
    fixture.connect(8, session.clone());
    fixture.publish(ROUTE, b"event");
    let first = attempts.recv_timeout(Duration::from_secs(10));
    first.expect("the first attempt blocks");

    // Act
    unsubscribe(&fixture, id);
    fixture.connect(8, session);
    drop(proceed);
    let (last, _) = fixture.subscribe(9, LAST);
    fixture.publish(LAST, b"event");
    wait_until("the backlog to drain", || !last.receiver().is_empty());

    // Assert
    assert_eq!(attempts.try_iter().count(), 0, "no second attempt");
    assert_eq!(fixture.dropped(), 0);
}

/// A full session that holds each attempt until `proceeds` is closed.
struct FullSink {
    attempted: crossbeam_channel::Sender<()>,
    proceeds: crossbeam_channel::Receiver<()>,
}

impl MailboxSink for FullSink {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        let _ = self.attempted.send(());
        let _ = self.proceeds.recv();
        Err(DeliveryError::MailboxFull {
            capacity: 1,
            current_len: 1,
        })
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}
