//! A worker gets the whole time of its lease, however long the writes of its
//! RESERVE had to wait for storage.

use super::super::recovery_store::QueueStore;
use super::dead_letter_admission::actor;
use super::*;

/// Longer than the lease of 30 seconds.
const STALL: Duration = Duration::from_secs(40);

/// How many leases there are 29 and 31 seconds after the answer.
fn leases_around_their_end(actor: &mut QueueActor, clock: &MockClock) -> [usize; 2] {
    [29, 2].map(|seconds| {
        clock.advance(Duration::from_secs(seconds));
        actor.process_due_work();
        actor.live_counts().inflight
    })
}

#[test]
fn should_start_a_lease_after_a_write_that_waited_for_longer_than_the_lease() {
    // Arrange
    let clock = MockClock::new();
    let mut actor = actor(&clock, None);
    actor.handle_send(Bytes::from_static(b"job"), None);
    let stalled = clock.clone();
    QueueStore::during_next_commit_for_tests(move || stalled.advance(STALL));

    // Act
    actor.handle_receive_for_session(TEST_SESSION_ID, 30, Some(1));

    // Assert
    assert_eq!(leases_around_their_end(&mut actor, &clock), [1, 0]);
}

#[test]
fn should_accept_a_complete_after_a_write_that_waited_for_longer_than_the_lease() {
    // Arrange
    let clock = MockClock::new();
    let mut actor = actor(&clock, None);
    let stalled = clock.clone();
    actor.handle_send(Bytes::from_static(b"job"), None);
    QueueStore::during_next_commit_for_tests(move || stalled.advance(STALL));
    let response = actor.handle_receive_for_session(TEST_SESSION_ID, 30, Some(1));
    let QueueResponse::Received { messages } = response else {
        panic!("reserved message: {response:?}");
    };

    // Act
    let completed =
        actor.handle_ack_for_session(TEST_SESSION_ID, messages[0].id, messages[0].token);

    // Assert
    assert_eq!(completed, QueueResponse::Acked);
}

#[test]
fn should_skip_a_message_that_expires_while_a_later_cleanup_waits() {
    // Arrange
    let clock = MockClock::new();
    let mut actor = actor(&clock, None);
    actor.handle_send_with_ttl(
        Bytes::from_static(b"first"),
        None,
        std::num::NonZeroU32::new(2),
    );
    actor.handle_send_with_ttl(
        Bytes::from_static(b"second"),
        None,
        std::num::NonZeroU32::new(1),
    );
    actor.handle_send(Bytes::from_static(b"live"), None);
    let (first, second) = (clock.clone(), clock.clone());
    QueueStore::during_next_commit_for_tests(move || {
        first.advance(Duration::from_hours(1));
        QueueStore::during_next_commit_for_tests(move || {
            second.advance(Duration::from_hours(1));
        });
    });

    // Act
    let response = actor.handle_receive_for_session(TEST_SESSION_ID, 30, Some(3));

    // Assert
    let QueueResponse::Received { messages } = response else {
        panic!("reserve: {response:?}");
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body, Bytes::from_static(b"live"));
}

/// One of two messages expires while storage holds the first write, so RESERVE
/// has to remove it, and that second write waits too.
#[test]
fn should_start_a_lease_after_the_last_write_of_its_reserve() {
    // Arrange
    let clock = MockClock::new();
    let mut actor = actor(&clock, None);
    let one_hour = std::num::NonZeroU32::new(1);
    actor.handle_send_with_ttl(Bytes::from_static(b"short-lived"), None, one_hour);
    actor.handle_send(Bytes::from_static(b"job"), None);
    let (first, second) = (clock.clone(), clock.clone());
    QueueStore::during_next_commit_for_tests(move || {
        first.advance(Duration::from_hours(1));
        QueueStore::during_next_commit_for_tests(move || second.advance(STALL));
    });

    // Act
    actor.handle_receive_for_session(TEST_SESSION_ID, 30, Some(2));

    // Assert
    assert_eq!(leases_around_their_end(&mut actor, &clock), [1, 0]);
}
