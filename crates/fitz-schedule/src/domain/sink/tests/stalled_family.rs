//! Reads of a family that hangs leave room for session cleanup.

use super::*;
use fitz_core::testkit::stalled_family::{a_thousand_calls, answers_again, clean_up_session};

#[test]
fn should_accept_cleanup_when_a_thousand_claim_reads_ask_a_stalled_family() {
    // Arrange
    let family = RouteFamily::new(1);
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx.recv().expect("the family should hang");
    let address = RouteAddress::new(family, Route::new("schedule://cleanup"));
    let queued = || sink.family_runtime.ingress().queued_len(family);

    // Act
    let reads = a_thousand_calls(|| sink.read_pending_claims(&[family]).is_ok());
    let cleanup = clean_up_session(&sink, &address, 7, queued, &release_tx);
    let recovered = answers_again(|| sink.read_pending_claims(&[family]).is_ok());

    // Assert
    assert_eq!(reads, vec![false; 1_000]);
    assert_eq!(cleanup, Ok(()));
    assert!(recovered);
}
