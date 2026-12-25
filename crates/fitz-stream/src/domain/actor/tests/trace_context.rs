//! Trace contexts of staged events and the size limits of events and batches.

use super::*;
use crate::domain::store::{BatchLimits, StreamTTL};

const OWNER: u64 = 7;
const SESSION: u64 = 100;
const MAX_BATCH_BYTES: usize = 100;

fn actor(max_batch_bytes: usize) -> StreamActor {
    let limits = BatchLimits {
        max_batch_bytes,
        ..BatchLimits::default()
    };
    let engine = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::with_config(engine, limits, StreamTTL::never());
    let mut actor = StreamActor::new(
        RouteFamily::new(1),
        "realm".into(),
        "events".into(),
        "orders".into(),
        Arc::new(store),
    )
    .expect("actor");
    actor
        .begin_append_session(OWNER, SESSION, None)
        .expect("begin");
    actor
}

/// Append the event at `offset` with a trace context of `trace_len` bytes.
fn append(actor: &mut StreamActor, offset: u64, body_len: usize, trace_len: usize) {
    actor
        .append_to_session_with_discriminator_for_owner(
            OWNER,
            SESSION,
            offset,
            Bytes::from(vec![b'x'; body_len]),
            None,
            None,
        )
        .expect("append");
    actor.keep_trace_context(Bytes::from(vec![b't'; trace_len]));
}

/// The event indexes that have a trace context, and the bytes of the batch.
fn staged(actor: &mut StreamActor) -> (Vec<usize>, usize) {
    let pending = actor
        .take_commit(OWNER, SESSION, None)
        .expect("staged batch");
    let indexes = pending
        .trace_contexts()
        .iter()
        .map(|trace_context| trace_context.index)
        .collect();
    (indexes, pending.staged_bytes())
}

#[test]
fn should_count_trace_contexts_in_the_bytes_of_a_batch() {
    // Arrange
    let mut actor = actor(MAX_BATCH_BYTES);

    // Act
    append(&mut actor, 0, 10, 20);
    append(&mut actor, 1, 10, 20);

    // Assert
    assert_eq!(staged(&mut actor), (vec![0, 1], 60));
}

#[test]
fn should_accept_the_largest_event_without_its_trace_context() {
    // Arrange
    let mut actor = actor(BatchLimits::default().max_batch_bytes);

    // Act
    append(&mut actor, 0, MAX_EVENT_SIZE, 1);

    // Assert
    assert_eq!(staged(&mut actor), (vec![], MAX_EVENT_SIZE));
}

#[test]
fn should_leave_out_a_trace_context_that_exceeds_the_batch_limit() {
    // Arrange
    let mut actor = actor(MAX_BATCH_BYTES);

    // Act
    append(&mut actor, 0, 90, 11);

    // Assert
    assert_eq!(staged(&mut actor), (vec![], 90));
}

#[test]
fn should_give_up_the_newest_trace_context_for_a_later_event() {
    // Arrange
    let mut actor = actor(MAX_BATCH_BYTES);
    append(&mut actor, 0, 10, 20);
    append(&mut actor, 1, 10, 20);

    // Act
    append(&mut actor, 2, 45, 20);

    // Assert
    assert_eq!(staged(&mut actor), (vec![0], 85));
}

#[test]
fn should_report_the_first_trace_context_of_a_commit() {
    // Arrange
    let mut actor = actor(MAX_BATCH_BYTES);
    actor
        .append_to_session_with_discriminator_for_owner(
            OWNER,
            SESSION,
            0,
            Bytes::from_static(b"plain"),
            None,
            None,
        )
        .expect("append");
    append(&mut actor, 1, 10, 2);
    append(&mut actor, 2, 10, 3);

    // Act
    let commit = actor.commit_session_for_owner(OWNER, SESSION, StreamWriteMode::Sync);

    // Assert
    assert_eq!(
        commit.expect("commit").trace_context.as_deref(),
        Some(&b"tt"[..])
    );
}

#[test]
fn should_keep_trace_contexts_when_a_commit_fails() {
    // Arrange
    let mut actor = actor(MAX_BATCH_BYTES);
    append(&mut actor, 0, 10, 20);
    let pending = actor
        .take_commit(OWNER, SESSION, None)
        .expect("staged batch");

    // Act
    let failed = actor.finish_commit(pending, Err("storage failed".to_string()));

    // Assert
    assert!(failed.is_err());
    assert_eq!(staged(&mut actor), (vec![0], 30));
}
