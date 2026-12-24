//! The start-up sample in the shared admin rows, after some families publish.

use super::*;
use crate::domain::store::{CommitRecordsParams, EventPayload};

/// More resources than the start-up sample holds of one of two families.
const MORE_THAN_SAMPLED: usize = 51;

/// Commit without a family's actor, like a broker before a restart.
fn store_streams_before_restart(context: &TestContext, family: u64, count: usize) {
    let events = [EventPayload {
        body: Bytes::from_static(b"x"),
        metadata: None,
        discriminator: None,
    }];
    for index in 0..count {
        context
            .sink
            .config
            .stream_store
            .commit_records(CommitRecordsParams {
                family,
                realm: "acme",
                area: "stored",
                resource: &format!("{index:04}"),
                expected_resource_next_offset: 0,
                events: &events,
                ingest_metadata: None,
                mode: crate::domain::protocol::StreamWriteMode::Buffered,
            })
            .expect("commit events");
    }
}

/// Publish every family but the second, whose actor is busy, and return what
/// `read` finds. Once its actor is free, the second family publishes as well.
fn publish_while_the_second_family_is_busy<T>(
    context: &TestContext,
    read: impl FnOnce(&TestContext) -> T,
) -> T {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    context
        .sink
        .block_family_actor_for_tests(RouteFamily::new(2), entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("block the second family");
    context.sink.refresh_admin_snapshot_if_dirty();
    let found = read(context);
    release_tx.send(()).expect("release the second family");
    found
}

fn rows_of(context: &TestContext, family: u64) -> usize {
    let streams = context.admin_read_model.streams(None);
    streams
        .iter()
        .filter(|stream| stream.route_family == family)
        .count()
}

#[test]
fn should_keep_the_sampled_rows_of_a_family_that_has_not_published() {
    // Arrange
    let context = setup_test_context();
    store_streams_before_restart(&context, 2, 1);
    context.sink.initialize_admin_snapshot();

    // Act
    let rows = publish_while_the_second_family_is_busy(&context, |context| rows_of(context, 2));

    // Assert
    assert_eq!(rows, 1);
}

#[test]
fn should_keep_the_partial_mark_of_a_family_that_has_not_published() {
    // Arrange
    let context = setup_test_context();
    store_streams_before_restart(&context, 2, MORE_THAN_SAMPLED);
    context.sink.initialize_admin_snapshot();

    // Act
    let partial = publish_while_the_second_family_is_busy(&context, |context| {
        context.admin_read_model.streams_partial_for(Some(2))
    });

    // Assert
    assert!(partial);
}

#[test]
fn should_replace_the_sample_of_a_family_that_publishes() {
    // Arrange
    let context = setup_test_context();
    store_streams_before_restart(&context, 1, MORE_THAN_SAMPLED);
    context.sink.initialize_admin_snapshot();

    // Act
    let (rows, partial) = publish_while_the_second_family_is_busy(&context, |context| {
        let partial = context.admin_read_model.streams_partial_for(Some(1));
        (rows_of(context, 1), partial)
    });

    // Assert
    assert_eq!(rows, MORE_THAN_SAMPLED);
    assert!(!partial);
}
