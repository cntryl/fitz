//! Admin requests and sweeps of a family that hangs leave room for cleanup.

use super::*;
use fitz_core::testkit::stalled_family::clean_up_session;

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

/// Make the family hang until something is sent.
fn stall(sink: &RpcDomain) -> crossbeam_channel::Sender<()> {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_family_actor_for_tests(family(), entered_tx, release_rx);
    entered_rx.recv().expect("the family should hang");
    release_tx
}

fn queued(sink: &RpcDomain) -> usize {
    sink.family_runtime.ingress().queued_len(family())
}

/// Have the family publish its rows, however long that takes.
fn refresh(sink: &RpcDomain) {
    for (_, reply) in sink.request_admin_snapshot_refresh(None) {
        let reply = reply.expect("the refresh should be accepted");
        assert!(reply.wait_until(Instant::now() + Duration::from_secs(60)));
    }
}

/// Clean up session 7 while the family hangs.
fn clean_up(
    sink: &RpcDomain,
    release: &crossbeam_channel::Sender<()>,
) -> Result<(), DeliveryError> {
    let address = RouteAddress::new(family(), Route::new("rpc://cleanup"));
    clean_up_session(sink, &address, 7, || queued(sink), release)
}

#[test]
fn should_accept_cleanup_when_a_thousand_admin_requests_ask_a_stalled_family() {
    // Arrange
    let admin = crate::control::admin::AdminReadModel::new();
    let sink = RpcDomain::new(Arc::new(Router::new()), admin.clone());
    let route = Route::new("rpc://acme/work/jobs/run");
    for session_id in [7, 8] {
        sink.register_registration_for_tests(test_rpc_worker(family(), &route, session_id));
    }
    sink.sync_admin_snapshot();
    let release = stall(&sink);

    // Act
    for _ in 0..1_000 {
        let _ = sink.request_admin_snapshot_refresh(None);
    }
    let waiting = queued(&sink);
    let cleanup = clean_up(&sink, &release);
    refresh(&sink);

    // Assert
    let workers = admin.rpc_workers(None);
    let sessions: Vec<_> = workers
        .iter()
        .map(|worker| worker.session_id.as_str())
        .collect();
    assert_eq!(waiting, 1, "one refresh should wait");
    assert_eq!(cleanup, Ok(()));
    assert_eq!(sessions, ["8"]);
}

#[test]
fn should_accept_cleanup_when_a_thousand_sweeps_ask_a_stalled_family() {
    // Arrange
    let admin = crate::control::admin::AdminReadModel::new();
    let sink = RpcDomain::new(Arc::new(Router::new()), admin);
    let release = stall(&sink);

    // Act
    for _ in 0..1_000 {
        sink.expire_timed_out_requests();
    }
    let cleanup = clean_up(&sink, &release);

    // Assert
    assert_eq!(cleanup, Ok(()));
}

/// Later sweeps are skipped while one waits, so it has to do their work.
#[test]
fn should_expire_a_call_that_timed_out_while_the_sweep_waited() {
    // Arrange
    let admin = crate::control::admin::AdminReadModel::new();
    let sink = RpcDomain::new(Arc::new(Router::new()), admin);
    let route = Route::new("rpc://acme/work/jobs/run");
    let expires_at = Instant::now() + Duration::from_millis(200);
    sink.track_pending_request_for_tests(
        uuid::Uuid::new_v4(),
        RpcPendingRequest::new(RpcPendingRequestInit {
            route: route.clone(),
            caller_session_id: 1,
            caller_inbox_addr: session_inbox_address(family(), 1),
            registration_addr: RouteAddress::new(family(), route),
            registration_session_id: 42,
            registration_id: 0,
            submitted_at: test_rpc_timestamp(),
            submitted_at_instant: Instant::now(),
            expires_at,
        }),
    );
    let release = stall(&sink);
    let pending_before = sink.pending_request_count();

    // Act
    sink.expire_timed_out_requests();
    while Instant::now() <= expires_at {
        std::thread::yield_now();
    }
    release.send(()).expect("the family hangs");
    refresh(&sink);

    // Assert
    assert_eq!((pending_before, sink.pending_request_count()), (1, 0));
}
