//! What a replay or purge answers when storage does not carry it out.

use super::client_bench::*;
use super::dead_letter_view::{restarted_with_dead_letters, shown_dead_letters};
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::{MessageId, QueueActor, QueueDeadLetterError};
use cntryl_midge::MidgeError;

fn letter() -> MessageId {
    MessageId::new(2)
}

/// Three dead letters, and storage that fails the next commit as `fail` says.
fn bench_with_fault(fail: impl FnOnce() + Send + 'static) -> Bench {
    let (bench, _client) = restarted_with_dead_letters(3);
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |_| fail());
    bench
}

fn timed_out() -> MidgeError {
    MidgeError::Timeout("commit".into())
}

fn unconfirmed() -> MidgeError {
    MidgeError::OutcomeUnknown("no acknowledgement".into())
}

fn refused() -> MidgeError {
    MidgeError::NoSpace("disk is full".into())
}

#[test]
fn should_report_an_unknown_outcome_when_storage_does_not_confirm_a_replay() {
    // Arrange
    let bench =
        bench_with_fault(|| QueueStore::fail_next_commit_after_apply_for_tests(unconfirmed()));

    // Act
    let answer = bench.sink.replay_dead_letter(&bench.key(ROUTE), letter());

    // Assert
    assert_eq!(answer, Err(QueueDeadLetterError::OutcomeUnknown));
}

#[test]
fn should_report_an_unknown_outcome_when_the_commit_of_a_purge_times_out() {
    // Arrange
    let bench =
        bench_with_fault(|| QueueStore::fail_next_commit_after_apply_for_tests(timed_out()));

    // Act
    let answer = bench.sink.purge_dead_letter(&bench.key(ROUTE), letter());

    // Assert
    assert_eq!(answer, Err(QueueDeadLetterError::OutcomeUnknown));
}

#[test]
fn should_report_that_nothing_changed_when_storage_refuses_a_replay() {
    // Arrange
    let bench = bench_with_fault(|| QueueStore::fail_next_commit_for_tests(refused()));

    // Act
    let answer = bench.sink.replay_dead_letter(&bench.key(ROUTE), letter());

    // Assert
    let message = answer.expect_err("refused").to_string();
    assert!(message.contains("nothing changed"), "{message}");
    assert!(message.contains("disk is full"), "{message}");
}

#[test]
fn should_keep_the_dead_letter_when_storage_refuses_a_purge() {
    // Arrange
    let bench = bench_with_fault(|| QueueStore::fail_next_commit_for_tests(refused()));

    // Act
    let answer = bench.sink.purge_dead_letter(&bench.key(ROUTE), letter());

    // Assert
    let message = answer.expect_err("refused").to_string();
    assert!(message.contains("nothing changed"), "{message}");
    assert_eq!(shown_dead_letters(&bench), 3);
}

#[test]
fn should_report_an_unknown_outcome_when_the_queue_cannot_be_loaded_again() {
    // Arrange
    let bench = bench_with_fault(|| {
        QueueStore::fail_next_commit_after_apply_for_tests(unconfirmed());
        QueueActor::fail_next_queue_load_for_tests();
    });

    // Act
    let answer = bench.sink.purge_dead_letter(&bench.key(ROUTE), letter());

    // Assert
    assert_eq!(answer, Err(QueueDeadLetterError::OutcomeUnknown));
}

#[test]
fn should_report_that_nothing_changed_when_the_queue_cannot_be_loaded() {
    // Arrange
    let bench = bench_with_fault(QueueActor::fail_next_queue_load_for_tests);
    let not_loaded = bench.key("queue://acme/jobs/not-loaded");

    // Act
    let answer = bench.sink.purge_dead_letter(&not_loaded, letter());

    // Assert
    let message = answer.expect_err("not loaded").to_string();
    assert!(message.contains("nothing changed"), "{message}");
}
