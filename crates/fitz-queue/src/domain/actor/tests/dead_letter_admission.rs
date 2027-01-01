//! A client request goes on when storage refuses its write because no L0 slot
//! is free. Due work tries again later.

use super::super::recovery_store::QueueStore;
use super::*;
use cntryl_midge::MidgeError;

pub(super) fn actor(clock: &MockClock, max_attempts: Option<u32>) -> QueueActor {
    let mut key = unique_queue_key("dead-letter-admission");
    key.family = RouteFamily::new(1);
    QueueActor::with_clock(
        key.family,
        key,
        create_test_engine_with_cfs(vec![1]),
        Box::new(clock.clone()),
        max_attempts,
        crate::utils::idempotency::default_dedup_store(),
    )
}

/// Storage has no room for the next write in time.
fn refuse_next_write() {
    QueueStore::fail_next_commit_for_tests(cntryl_midge::MidgeError::from(
        cntryl_midge::WriteStall::new(
            cntryl_midge::WriteStallReason::L0Slots,
            "column family 1 has no free L0 slot (15/14)".into(),
        )
        .with_family(1),
    ));
}

fn dead_letters(actor: &mut QueueActor) -> Vec<u64> {
    let letters = actor.admin_dead_letters();
    letters.iter().map(|letter| letter.message_id).collect()
}

/// NACK a message while storage refuses its write for good. Returns the answer,
/// and the answer to an ACK that uses the same lease afterwards.
fn nack_that_is_not_stored(max_attempts: Option<u32>) -> [QueueResponse; 2] {
    let mut actor = actor(&MockClock::new(), max_attempts);
    let (id, token) = send_and_reserve_single_message(&mut actor, "job");
    QueueStore::fail_next_commit_for_tests(MidgeError::WriteConflict("refused".into()));
    let nacked = actor.handle_nack_for_session(TEST_SESSION_ID, id, token, 0);
    [
        nacked,
        actor.handle_ack_for_session(TEST_SESSION_ID, id, token),
    ]
}

#[test]
fn should_answer_a_final_nack_that_is_not_stored_like_any_other_nack() {
    // Arrange
    let returning = nack_that_is_not_stored(None);

    // Act
    let dead_lettering = nack_that_is_not_stored(Some(1));

    // Assert
    assert_eq!(dead_lettering, returning);
    assert!(
        matches!(
            &dead_lettering,
            [QueueResponse::Error { .. }, QueueResponse::Acked]
        ),
        "{dead_lettering:?}"
    );
}

#[test]
fn should_keep_an_expired_final_attempt_for_later_when_storage_refuses_the_write() {
    // Arrange
    let clock = MockClock::new();
    let mut actor = actor(&clock, Some(1));
    let (id, _) = send_and_reserve_single_message(&mut actor, "job");
    clock.advance(Duration::from_secs(31));
    refuse_next_write();

    // Act
    actor.process_due_work();
    let at_once = dead_letters(&mut actor);
    clock.advance(QUEUE_STORAGE_RETRY_BACKOFF);
    std::thread::sleep(actor.persistence.store.due_work_pause());
    actor.process_due_work();

    // Assert
    assert_eq!(at_once, Vec::<u64>::new());
    assert_eq!(dead_letters(&mut actor), [id.as_u64()]);
    assert_eq!(actor.admin_snapshot().messages_inflight, 0);
}

/// The message is due for removal, but due work has not come to it yet.
#[test]
fn should_not_call_a_queue_empty_when_storage_refuses_to_remove_an_expired_message() {
    // Arrange
    let clock = MockClock::new();
    let mut actor = actor(&clock, None);
    let one_hour = std::num::NonZeroU32::new(1);
    actor.handle_send_with_ttl(Bytes::from_static(b"expired"), None, one_hour);
    clock.advance(Duration::from_hours(1));
    QueueStore::fail_next_commit_for_tests(MidgeError::WriteConflict("refused".into()));

    // Act
    let answers = [(); 2].map(|()| actor.handle_receive_for_session(TEST_SESSION_ID, 30, Some(1)));

    // Assert
    let empty = QueueResponse::Received {
        messages: Vec::new(),
    };
    assert_eq!(answers, [QueueResponse::Busy, empty]);
}
