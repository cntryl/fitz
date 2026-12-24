//! Reads and sweeps of a family that hangs leave room for session cleanup.

use super::*;
use fitz_core::testkit::stalled_family::{a_thousand_calls, answers_again, clean_up_session};

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

fn stalled_sink() -> (LeaseDomain, crossbeam_channel::Sender<()>) {
    let admin = crate::control::admin::AdminReadModel::new();
    let sink = LeaseDomain::new(Arc::new(Router::new()), admin);
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx.recv().expect("the family should hang");
    (sink, release_tx)
}

fn clean_up(
    sink: &LeaseDomain,
    release: &crossbeam_channel::Sender<()>,
) -> Result<(), DeliveryError> {
    let address = RouteAddress::new(family(), Route::new("lease://cleanup"));
    let queued = || sink.family_runtime.ingress().queued_len(family());
    clean_up_session(sink, &address, 7, queued, release)
}

#[test]
fn should_accept_cleanup_when_a_thousand_waiter_reads_ask_a_stalled_family() {
    // Arrange
    let (sink, release) = stalled_sink();

    // Act
    let reads = a_thousand_calls(|| sink.read_waiters(Some(family())).1);
    let cleanup = clean_up(&sink, &release);
    let recovered = answers_again(|| sink.read_waiters(Some(family())).1.is_empty());

    // Assert
    assert!(reads.iter().all(|unanswered| *unanswered == [family()]));
    assert_eq!(cleanup, Ok(()));
    assert!(recovered);
}

#[test]
fn should_accept_cleanup_when_a_thousand_sweeps_ask_a_stalled_family() {
    // Arrange
    let (sink, release) = stalled_sink();

    // Act
    for _ in 0..1_000 {
        sink.sweep_expired_state();
    }
    let cleanup = clean_up(&sink, &release);

    // Assert
    assert_eq!(cleanup, Ok(()));
}
