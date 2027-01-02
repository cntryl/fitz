//! What other sessions read after a client left while its COMMIT was running.

use super::event_totals::on_actor;
use super::unknown_commits::{ask, staged_session, ROUTE};
use super::*;
use crate::domain::store::late_writes;
use crate::domain::store::write_admission::{inject_commit_outcomes, inject_worker_hook};
use crate::testkit::register_session_queue_sink;
use cntryl_midge::MidgeError;
use fitz_core::protocol::error_codes::stream;

const OTHER: &str = "stream://elsewhere/events/audit";
const OTHER_SESSION: u64 = 2;

fn close_session(context: &TestContext) {
    context
        .sink
        .deliver(Envelope::new(
            RouteAddress::new(context.family, Route::new("stream://cleanup")),
            fitz_core::runtime::SessionCleanup {
                session_id: TEST_CLIENT_SESSION_ID,
            },
        ))
        .expect("cleanup");
}

/// A client leaves after storage has granted the range of its Buffered COMMIT.
/// `fault` decides what happens to the storage commits after the grant.
fn leave_during_commit<T>(context: &TestContext, fault: impl FnOnce() -> T + Send + 'static) {
    let session = staged_session(context, 0, 1);
    let (entered_tx, entered) = crossbeam_channel::bounded(1);
    let (release, released) = crossbeam_channel::bounded::<()>(1);
    on_actor(context, move || {
        inject_worker_hook(Box::new(move |transaction, options| {
            entered_tx.send(()).unwrap();
            released.recv().unwrap();
            transaction.commit(options).map(drop)
        }));
        fault()
    });
    let (kind, payload) = extract_single_tlv_field(&build_stream_commit(session, 0));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _ = route_frame(
                context.router.as_ref(),
                &context.source,
                ROUTE,
                TEST_CLIENT_SESSION_ID,
                ChannelId::Pub,
                kind,
                payload,
                context.family,
            );
        });
        entered.recv().unwrap();
        close_session(context);
        release.send(()).unwrap();
    });
}

/// Store one event from another session.
fn commit_elsewhere(context: &TestContext) {
    let (source, inbox) =
        register_session_queue_sink(&context.router, context.family, OTHER_SESSION);
    let ask = |frame: Vec<u8>| {
        let (kind, payload) = extract_single_tlv_field(&frame);
        request_from_session(
            context,
            &source,
            &inbox,
            OTHER_SESSION,
            OTHER,
            kind,
            payload,
        )
    };
    let begun = ask(build_stream_begin(OTHER));
    let session = crate::testkit::parse_stream_session_id(&begun).expect("session");
    ask(build_stream_append(session, 0, b"other"));
    assert_eq!(ask(build_stream_commit(session, 1))[0], 0, "COMMIT");
}

/// The bodies that a global READ from the start returns.
fn read_globally(context: &TestContext) -> Result<Vec<Bytes>, u16> {
    let answer = ask(context, &build_stream_read_with_limit("stream://**", 0, 10))?;
    let page = decode_global_stream_read_payload(&decode_stream_success_data(&answer));
    Ok(page.records.into_iter().map(|record| record.body).collect())
}

#[test]
fn should_read_later_events_globally_when_a_client_left_during_a_refused_commit() {
    // Arrange
    let context = setup_test_context();
    leave_during_commit(&context, || {
        inject_commit_outcomes([Some(MidgeError::NoSpace("full".into()))])
    });

    // Act
    commit_elsewhere(&context);

    // Assert
    assert_eq!(read_globally(&context), Ok(vec!["other".into()]));
}

#[test]
fn should_read_later_events_globally_when_storage_also_refused_to_skip_the_range() {
    // Arrange
    let context = setup_test_context();
    leave_during_commit(&context, || {
        inject_commit_outcomes([0, 1].map(|_| Some(MidgeError::NoSpace("full".into()))))
    });

    // Act
    commit_elsewhere(&context);

    // Assert
    assert_eq!(read_globally(&context), Ok(vec!["other".into()]));
}

#[test]
fn should_keep_the_range_of_a_left_commit_until_its_outcome_is_known() {
    // Arrange
    let context = setup_test_context();
    leave_during_commit(&context, || late_writes::get_stuck_after(0));

    // Act
    let while_unknown = read_globally(&context);
    on_actor(&context, late_writes::recover);
    let settled = read_globally(&context);
    commit_elsewhere(&context);

    // Assert: the stored event must not be skipped.
    assert_eq!(while_unknown, Err(stream::ERR_BACKEND_ERROR));
    assert_eq!(settled, Ok(vec!["event 0".into()]));
    assert_eq!(
        read_globally(&context),
        Ok(vec!["event 0".into(), "other".into()])
    );
}
