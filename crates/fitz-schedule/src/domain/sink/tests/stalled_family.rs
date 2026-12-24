//! Admin requests to a family that hangs leave room for session cleanup.

use super::*;
use fitz_core::testkit::stalled_family::{a_thousand_calls, answers_again, clean_up_session};

const FAMILY: u32 = 1;

/// A domain whose family hangs until something is sent on the channel.
fn stalled_domain() -> (ScheduleDomain, crossbeam_channel::Sender<()>) {
    let store = crate::testkit::create_test_engine_with_cfs(vec![FAMILY, 2]);
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx.recv().expect("the family should hang");
    (sink, release_tx)
}

/// Clean up a session while the family hangs, and let the family go on.
fn clean_up(
    sink: &ScheduleDomain,
    release: &crossbeam_channel::Sender<()>,
) -> Result<(), fitz_core::runtime::DeliveryError> {
    let family = RouteFamily::new(FAMILY);
    let address = RouteAddress::new(family, Route::new("schedule://cleanup"));
    let queued = || sink.family_runtime.ingress().queued_len(family);
    clean_up_session(sink, &address, 7, queued, release)
}

#[test]
fn should_accept_cleanup_when_a_thousand_claim_reads_ask_a_stalled_family() {
    // Arrange
    let (sink, release) = stalled_domain();
    let read = || {
        sink.read_pending_claims(&[RouteFamily::new(FAMILY)])
            .is_ok()
    };

    // Act
    let reads = a_thousand_calls(read);
    let cleanup = clean_up(&sink, &release);
    let recovered = answers_again(read);

    // Assert
    assert_eq!(reads, vec![false; 1_000]);
    assert_eq!(cleanup, Ok(()));
    assert!(recovered);
}

#[test]
fn should_accept_cleanup_when_a_thousand_run_now_requests_reach_a_stalled_family() {
    // Arrange
    let (sink, release) = stalled_domain();
    let run_now = || {
        sink.run_now(
            RouteFamily::new(FAMILY),
            "schedule://acme/jobs/missing/run".to_string(),
            Duration::from_secs(1),
        )
    };

    // Act
    let requests = a_thousand_calls(run_now);
    let cleanup = clean_up(&sink, &release);
    let recovered = answers_again(|| matches!(run_now(), Ok(None)));

    // Assert
    let not_started = |answer: &&_| matches!(answer, Err(ScheduleRunNowError::Enqueue(_)));
    let unknown = |answer: &&_| matches!(answer, Err(ScheduleRunNowError::ReplyTimeout { .. }));
    assert_eq!(requests.iter().filter(not_started).count(), 1_000 - 16);
    assert_eq!(requests.iter().filter(unknown).count(), 16);
    assert_eq!(cleanup, Ok(()));
    assert!(recovered);
}
