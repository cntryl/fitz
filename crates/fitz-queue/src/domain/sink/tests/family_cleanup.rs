//! Disconnect cleanup while another route family has failed.

use super::client_bench::*;
use super::*;

/// What the family still holds: subscriptions, waiting requests, and leases.
fn held(bench: &Bench) -> (usize, usize, usize) {
    bench.sink.inspect_family_for_tests(bench.family, |state| {
        (
            state.families.len(),
            state.reservation_book.pending_count(),
            state.actor_registry.live_counts().inflight,
        )
    })
}

/// Disconnect a worker of `healthy` after `failed` has stopped.
fn assert_disconnect_releases_state(healthy: u32, failed: u32) {
    // Arrange
    let bench = Bench {
        family: RouteFamily::new(healthy),
        ..Bench::new()
    };
    let worker = bench.client(7);
    let other_worker = bench.client(8);
    bench.call(&worker, SUBSCRIBE, encode_queue_watch(ANY));
    bench.call(&other_worker, ENQUEUE, encode_queue_send(ROUTE, b"work"));
    bench.call(&other_worker, RESERVE, encode_queue_reserve(ANY, 30, 9));
    worker.frames();
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"leased"));
    bench.send(&worker, RESERVE, encode_queue_reserve(ROUTE, 300, 1));
    bench.send(
        &worker,
        RESERVE,
        encode_queue_reserve_wait(ROUTE, 300, 1, 300),
    );
    let before = held(&bench);
    bench.sink.fail_family_for_tests(RouteFamily::new(failed));

    // Act
    let result = bench.sink.deliver_high_priority(Envelope::new(
        RouteAddress::new(bench.family, Route::new("queue://cleanup")),
        fitz_core::runtime::SessionCleanup {
            session_id: worker.session,
        },
    ));

    // Assert
    assert_eq!(before, (1, 1, 2));
    assert_eq!(result, Ok(()));
    assert_eq!(held(&bench), (0, 0, 1), "the other worker keeps its lease");
    let reply = bench.call(&other_worker, RESERVE, encode_queue_reserve(ROUTE, 30, 9));
    assert_eq!(
        super::actor_delivery::decode_concrete_reserve_response(&reply),
        [b"leased".to_vec()]
    );
}

#[test]
fn should_clean_up_a_session_after_an_earlier_family_has_failed() {
    assert_disconnect_releases_state(2, 1);
}

#[test]
fn should_clean_up_a_session_before_a_later_family_that_has_failed() {
    assert_disconnect_releases_state(1, 2);
}
