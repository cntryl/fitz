//! A snapshot restore into a resource with an open append session.

use super::snapshot::commit_events;
use super::unknown_commits::{ask, commit, events_by_request, staged_session, ROUTE};
use super::*;
use crate::domain::sink::model::StreamDomainCommand;
use crate::domain::store::EventPayload;
use fitz_core::protocol::error_codes::stream;

/// Restore three events into ROUTE from a snapshot of another broker.
fn restore_three_events(context: &TestContext) {
    let source = setup_test_context();
    let store = &source.sink.config.stream_store;
    let family = source.family;
    commit_events(
        store,
        family,
        "acme",
        "events",
        "orders",
        &[b"a", b"b", b"c"],
    );
    let selector = crate::snapshot::SnapshotSelector::new(
        crate::snapshot::SnapshotDomain::Stream,
        family,
        ROUTE,
    )
    .expect("valid selector");
    let artifact = source
        .sink
        .capture_stream_snapshot(&selector)
        .expect("capture");
    context
        .sink
        .restore_stream_snapshot(artifact)
        .expect("restore");
}

/// Restore one batch of `count` events at `offset`, as a restore does between
/// which clients get a turn.
pub(super) fn restore_batch(context: &TestContext, offset: u64, count: usize) {
    let store = &context.sink.config.stream_store;
    let family = context.family;
    let fence = store
        .resource_drop_fence(family.as_u64(), "acme", "events", "orders")
        .expect("drop fence");
    let event = EventPayload {
        body: Bytes::from_static(b"restored"),
        metadata: None,
        discriminator: None,
    };
    context
        .sink
        .dispatch_family_snapshot_command(Some(family), "test restore", |reply| {
            StreamDomainCommand::RestoreSnapshotBatch {
                route: ROUTE.to_owned(),
                expected_offset: offset,
                fence,
                events: vec![event; count],
                reply,
            }
        })
        .expect("dispatch the batch")
        .expect("restore the batch");
}

fn append(context: &TestContext, session: u64, offset: u64) -> Result<(), u16> {
    ask(context, &build_stream_append(session, offset, b"appended")).map(drop)
}

#[test]
fn should_show_restored_events_while_an_append_session_is_open() {
    // Arrange
    let context = setup_test_context();
    staged_session(&context, 0, 1);

    // Act
    restore_three_events(&context);

    // Assert
    assert_eq!(events_by_request(&context), [Ok(3); 4]);
}

#[test]
fn should_refuse_the_commit_of_a_session_that_staged_events_before_a_restore() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    restore_three_events(&context);

    // Act
    let answer = commit(&context, session, 1);

    // Assert
    assert_eq!(answer, Err(stream::ERR_CONCURRENCY_CONFLICT));
    assert_eq!(events_by_request(&context), [Ok(3); 4]);
}

#[test]
fn should_check_the_first_append_after_a_restore_against_the_restored_end() {
    // Arrange
    let context = setup_test_context();
    let session = begin_stream(&context, ROUTE);
    restore_three_events(&context);

    // Act
    let at_the_old_end = append(&context, session, 0);
    let at_the_new_end = append(&context, session, 3);
    let committed = commit(&context, session, 1);

    // Assert
    assert_eq!(at_the_old_end, Err(stream::ERR_CONCURRENCY_CONFLICT));
    assert_eq!((at_the_new_end, committed), (Ok(()), Ok(())));
    assert_eq!(events_by_request(&context), [Ok(4); 4]);
}

#[test]
fn should_show_later_batches_to_a_session_opened_during_a_restore() {
    // Arrange
    let context = setup_test_context();
    restore_batch(&context, 0, 2);
    let session = staged_session(&context, 2, 1);

    // Act
    restore_batch(&context, 2, 1);
    let events = events_by_request(&context);
    let follower = ask(&context, &build_stream_read_with_limit(ROUTE, 2, 10));
    let follower =
        decode_stream_read_payload(&decode_stream_success_data(&follower.expect("READ")));
    let answer = commit(&context, session, 1);

    // Assert
    assert_eq!((events, follower.records.len()), ([Ok(3); 4], 1));
    assert_eq!(answer, Err(stream::ERR_CONCURRENCY_CONFLICT));
    assert_eq!(events_by_request(&context), [Ok(3); 4]);
}
