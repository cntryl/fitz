//! Writes that storage refused or never got leave their queue open.

use super::super::client_bench::*;
use super::broker::*;
use crate::domain::actor::recovery_store::QueueStore;
use cntryl_midge::MidgeError;

/// Answers of a request that storage refuses and of its repetition.
fn after_refusal(error: MidgeError) -> [Answer<()>; 2] {
    let bench = Bench::new();
    let client = bench.client(2);
    let held = bench.lease(&client, "held");
    bench.sink.inspect_family_for_tests(bench.family, move |_| {
        QueueStore::fail_next_commit_for_tests(error);
    });
    [(); 2].map(|()| bench.complete(&client, &held))
}

#[test]
fn should_keep_a_queue_open_after_storage_refused_a_write() {
    // Arrange
    let refusals = [
        MidgeError::WriteConflict("row changed".into()),
        MidgeError::Aborted("transaction ended".into()),
        MidgeError::InvalidArgument("value too large".into()),
        MidgeError::ResourceLimit("transaction too large".into()),
        MidgeError::NoSpace("disk is full".into()),
        MidgeError::Fenced("another writer took over".into()),
    ];

    // Act
    let answers = refusals.map(after_refusal);

    // Assert
    for answer in answers {
        assert_eq!(answer, [Err(UNKNOWN), Ok(())]);
    }
}

#[test]
fn should_close_a_queue_after_an_error_that_does_not_rule_out_the_write() {
    // Arrange
    let error = MidgeError::Internal("event loop is gone".into());

    // Act
    let answers = after_refusal(error);

    // Assert
    assert_eq!(answers, [Err(UNKNOWN), Err(BUSY)]);
}
