//! What clients find after a COMMIT or DROP whose outcome is unknown.

use super::event_totals::{lose_a_commit_answer_after, on_actor};
use super::*;
use crate::domain::store::late_writes;
use crate::domain::store::write_admission::{
    inject_commit_outcomes, inject_commit_outcomes_after_apply,
};
use cntryl_midge::MidgeError;
use fitz_core::protocol::error_codes::{decode_wire_error, stream};

pub(super) const ROUTE: &str = "stream://acme/events/orders";
const AREA: &str = "stream://acme/events/*";

/// Send a frame. Returns the data of the answer, or its error code.
pub(super) fn ask(context: &TestContext, frame: &[u8]) -> Result<Bytes, u16> {
    let (kind, payload) = extract_single_tlv_field(frame);
    let answer = request(context, ROUTE, kind, payload);
    match decode_wire_error(&answer) {
        Ok(error) => Err(error.code),
        Err(_) => Ok(answer),
    }
}

/// How many events ROUTE has, by READ of the resource and of its area, LAST and
/// `GET_METADATA`.
pub(super) fn events_by_request(context: &TestContext) -> [Result<u64, u16>; 4] {
    let read = |selector| {
        let answer = ask(context, &build_stream_read_with_limit(selector, 0, 10))?;
        let page = decode_stream_read_payload(&decode_stream_success_data(&answer));
        Ok(page.records.len() as u64)
    };
    let last = ask(context, &crate::testkit::build_stream_last(ROUTE)).map(|answer| {
        let mut decoder = fitz_core::protocol::payload_codec::PayloadDecoder::new(&answer[1..]);
        decoder.get_u64().map_or(0, |offset| offset + 1)
    });
    let metadata = ask(context, &crate::testkit::build_stream_get_metadata(ROUTE));
    let metadata = metadata.map(|answer| {
        let metadata = decode_stream_metadata_payload(&answer[1..]);
        metadata.last_resource_offset.map_or(0, |offset| offset + 1)
    });
    [read(ROUTE), read(AREA), last, metadata]
}

/// Begin a session on ROUTE and stage `count` events from `offset` on.
pub(super) fn staged_session(context: &TestContext, offset: u64, count: u64) -> u64 {
    let session = begin_stream(context, ROUTE);
    for offset in offset..offset + count {
        let body = format!("event {offset}");
        let staged = ask(
            context,
            &build_stream_append(session, offset, body.as_bytes()),
        );
        staged.expect("APPEND");
    }
    session
}

pub(super) fn commit(context: &TestContext, session: u64, mode: u8) -> Result<(), u16> {
    ask(context, &build_stream_commit(session, mode)).map(drop)
}

fn rollback(context: &TestContext, session: u64) {
    ask(context, &crate::testkit::build_stream_rollback(session)).expect("ROLLBACK");
}

/// After so many more commits, one fails with `error` and stores nothing.
pub(super) fn fail_a_commit_after(context: &TestContext, commits: usize, error: MidgeError) {
    let healthy = std::iter::repeat_with(|| None).take(commits);
    let outcomes = healthy.chain([Some(error)]).collect::<Vec<_>>();
    on_actor(context, || inject_commit_outcomes(outcomes));
}

#[test]
fn should_show_a_stored_event_after_the_answer_of_its_commit_was_lost() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    lose_a_commit_answer_after(&context, 0);

    // Act
    let answer = commit(&context, session, 1);
    let events = events_by_request(&context);

    // Assert
    assert_eq!(answer, Err(stream::ERR_TIMEOUT));
    assert_eq!(events, [Ok(1); 4]);
}

#[test]
fn should_show_an_event_that_storage_applies_after_the_error() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    on_actor(&context, || late_writes::get_stuck_after(0));
    commit(&context, session, 1).expect_err("storage is stuck");

    // Act
    let while_stuck = events_by_request(&context);
    on_actor(&context, late_writes::recover);
    let events = events_by_request(&context);

    // Assert: no request may say that the event does not exist.
    assert_eq!(while_stuck, [Err(stream::ERR_BACKEND_ERROR); 4]);
    assert_eq!(events, [Ok(1); 4]);
}

#[test]
fn should_refuse_to_store_an_applied_commit_again() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    lose_a_commit_answer_after(&context, 0);
    commit(&context, session, 1).expect_err("the answer is lost");

    // Act
    let retried = commit(&context, session, 1);

    // Assert
    assert_eq!(retried, Err(stream::ERR_CONCURRENCY_CONFLICT));
    assert_eq!(events_by_request(&context), [Ok(1); 4]);
}

#[test]
fn should_show_no_event_when_storage_rejects_an_unknown_commit() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    on_actor(&context, || late_writes::get_stuck_after(0));
    commit(&context, session, 1).expect_err("storage is stuck");
    on_actor(&context, || {
        late_writes::reject_queued();
        late_writes::recover();
    });

    // Act
    let events = events_by_request(&context);

    // Assert
    assert_eq!(events, [Ok(0); 4]);
}

#[test]
fn should_refuse_writers_until_an_unknown_commit_is_settled() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    on_actor(&context, || late_writes::get_stuck_after(0));
    commit(&context, session, 1).expect_err("storage is stuck");
    rollback(&context, session);

    // Act
    let while_stuck = ask(&context, &build_stream_begin(ROUTE));
    on_actor(&context, late_writes::recover);
    let next = staged_session(&context, 1, 1);
    let after = commit(&context, next, 1);

    // Assert
    while_stuck.expect_err("the late commit may still take this offset");
    assert_eq!(after, Ok(()));
    assert_eq!(events_by_request(&context), [Ok(2); 4]);
}

#[test]
fn should_keep_answering_reads_after_a_commit_that_storage_refused() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    fail_a_commit_after(&context, 0, MidgeError::NoSpace("full".into()));
    // Settling the COMMIT would fail, and so would every read.
    on_actor(&context, || late_writes::get_stuck_after(0));
    commit(&context, session, 1).expect_err("storage is full");

    // Act
    let events = events_by_request(&context);

    // Assert
    assert_eq!(events, [Ok(0); 4]);
}

#[test]
fn should_treat_an_unexpected_storage_error_as_an_unknown_outcome() {
    // Arrange
    let context = setup_test_context();
    let session = staged_session(&context, 0, 1);
    on_actor(&context, || {
        inject_commit_outcomes_after_apply([Some(MidgeError::Internal("surprise".into()))])
    });
    commit(&context, session, 1).expect_err("the answer is an error");

    // Act
    let events = events_by_request(&context);

    // Assert
    assert_eq!(events, [Ok(1); 4]);
}

#[test]
fn should_show_a_drop_that_storage_applies_after_the_error() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, ROUTE, 2, b"event");
    on_actor(&context, || late_writes::get_stuck_after(0));
    let answer = ask(&context, &crate::testkit::build_stream_drop(ROUTE, 1));
    answer.expect_err("storage is stuck");
    on_actor(&context, late_writes::recover);

    // Act
    let events = events_by_request(&context);

    // Assert
    assert_eq!(events, [Ok(0); 4]);
}
