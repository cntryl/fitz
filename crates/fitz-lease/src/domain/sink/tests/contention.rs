//! What waiters, watchers, admins and metrics see as a contended lease ends.

use super::*;

struct Contended {
    sink: LeaseDomain,
    admin: Arc<crate::control::admin::AdminReadModel>,
    metrics: fitz_core::observability::metrics::MetricsCollector,
    key: LeaseKey,
    inboxes: Vec<Arc<Mailbox>>,
}

/// Session 7 holds the key, sessions 8 and 9 wait for it, and session 6 watches it.
fn contended(wait_seconds: u32) -> Contended {
    let family = RouteFamily::new(1);
    let route = "lease://acme/locks/contended";
    let router = Arc::new(Router::new());
    let inbox =
        |session: u64| RouteAddress::new(family, Route::new(format!("inbox://session/{session}")));
    let inboxes: Vec<_> = (6..=9)
        .map(|session| {
            let mailbox = Arc::new(Mailbox::new(16));
            router.register(inbox(session), mailbox.clone());
            mailbox
        })
        .collect();
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let admin = crate::control::admin::AdminReadModel::new();
    let sink = LeaseDomain::new_with_families(router, admin.clone(), &[family])
        .with_metrics(metrics.clone());
    let send = |session: u64, msg_type: u16, payload: Bytes| {
        let address = RouteAddress::new(family, Route::new(route));
        let frame = FrameContext::new(
            session,
            ChannelId::Lease,
            MessageType::new(msg_type),
            payload,
            family,
        );
        sink.deliver(Envelope::from_route(inbox(session), address, frame))
            .expect("deliver");
        sink.await_normal_lane_for_tests(family);
    };
    send(7, 400, encode_lease_acquire(route, "o", 30));
    send(
        8,
        400,
        encode_waiting_lease_acquire(route, "o", 30, wait_seconds),
    );
    send(
        9,
        400,
        encode_waiting_lease_acquire(route, "o", 30, wait_seconds),
    );
    send(6, 407, encode_lease_subscribe(route));
    for mailbox in &inboxes {
        drain_mailbox(mailbox);
    }
    Contended {
        sink,
        admin,
        metrics,
        key: lease_key(family, route),
        inboxes,
    }
}

fn message_types(mailbox: &Mailbox) -> Vec<u16> {
    std::iter::from_fn(|| mailbox.receiver().try_recv().ok())
        .map(|envelope| {
            envelope
                .payload::<FrameContext>()
                .expect("frame")
                .msg_type
                .as_u16()
        })
        .collect()
}

#[test]
fn should_hand_the_key_to_the_first_waiter_when_sweep_expires_holder() {
    // Arrange
    let lease = contended(30);
    assert!(lease.sink.expire_lease_for_tests(&lease.key));

    // Act
    lease.sink.sweep_expired_state();
    let waiting = lease.sink.pending_waiter_count_for_tests(&lease.key);

    // Assert
    assert_eq!(waiting, 1);
    assert_eq!(lease.admin.leases(None)[0].owner_session_id, "session:8:o");
    assert_eq!(message_types(&lease.inboxes[0]), [409, 409]);
    assert_eq!(message_types(&lease.inboxes[2]), [400]);
    assert_eq!(message_types(&lease.inboxes[3]), Vec::<u16>::new());
    assert_eq!(
        lease
            .metrics
            .counter_get("fitz_lease_forced_releases_total"),
        1
    );
    assert_eq!(lease.metrics.gauge_get("fitz_lease_waiters_gauge"), 1);
}

#[test]
fn should_hand_the_key_to_the_first_waiter_when_holder_disconnects() {
    // Arrange
    let lease = contended(30);

    // Act
    lease.sink.cleanup_session(7).expect("holder disconnect");

    // Assert
    assert_eq!(lease.sink.pending_waiter_count_for_tests(&lease.key), 1);
    assert!(lease.sink.session_leases_contain_for_tests(8, &lease.key));
    assert_eq!(message_types(&lease.inboxes[0]), [409, 409]);
    assert_eq!(message_types(&lease.inboxes[2]), [400]);
}

#[test]
fn should_forget_waiters_when_sweep_times_them_out() {
    // Arrange
    let lease = contended(1);

    // Act
    std::thread::sleep(Duration::from_millis(1_010));
    lease.sink.sweep_expired_state();
    let tracked = lease.sink.tracked_waiter_sessions_for_tests();

    // Assert
    assert_eq!(lease.sink.pending_waiter_count_for_tests(&lease.key), 0);
    assert_eq!(tracked, 0);
    assert_eq!(message_types(&lease.inboxes[2]), [400]);
    assert_eq!(message_types(&lease.inboxes[3]), [400]);
    assert_eq!(
        lease
            .metrics
            .counter_get("fitz_lease_acquire_timeouts_total"),
        2
    );
    assert_eq!(lease.metrics.gauge_get("fitz_lease_waiters_gauge"), 0);
}

#[test]
fn should_count_an_expired_lease_once_whichever_path_ends_it() {
    // Arrange
    let family = RouteFamily::new(1);
    let route = "lease://acme/locks/resource";
    let key = lease_key(family, route);
    let expired_total = |observe: &dyn Fn(&LeaseDomain)| {
        let metrics = fitz_core::observability::metrics::MetricsCollector::new();
        let sink = LeaseDomain::new(
            Arc::new(Router::new()),
            crate::control::admin::AdminReadModel::new(),
        )
        .with_metrics(metrics.clone());
        hold(&sink, family, route, 7);
        assert!(sink.expire_lease_for_tests(&key));
        observe(&sink);
        let _ = sink.lease_count();
        metrics.counter_get("fitz_lease_forced_releases_total")
    };

    // Act
    let swept = expired_total(&|sink| sink.sweep_expired_state());
    let taken_over = expired_total(&|sink| hold(sink, family, route, 8));
    let renewed_late = expired_total(&|sink| {
        let _ = sink.extend_for_tests(&key, "session:7:owner", 1, 30);
    });

    // Assert
    assert_eq!((swept, taken_over, renewed_late), (1, 1, 1));
}

#[test]
fn should_count_an_expired_lease_when_its_holder_disconnects_before_the_sweep() {
    // Arrange
    let family = RouteFamily::new(1);
    let route = "lease://acme/locks/resource";
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
    .with_metrics(metrics.clone());
    hold(&sink, family, route, 7);
    assert!(sink.expire_lease_for_tests(&lease_key(family, route)));

    // Act
    sink.cleanup_session(7).expect("holder disconnect");
    let held = sink.lease_count();

    // Assert
    assert_eq!(held, 0);
    assert_eq!(metrics.counter_get("fitz_lease_forced_releases_total"), 1);
}

#[test]
fn should_count_no_expiry_when_a_live_lease_is_given_up() {
    // Arrange
    let family = RouteFamily::new(1);
    let route = "lease://acme/locks/resource";
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
    .with_metrics(metrics.clone());

    // Act
    hold(&sink, family, route, 7);
    let released = sink.release_for_bench(&lease_key(family, route), "session:7:owner", 1);
    hold(&sink, family, route, 7);
    sink.cleanup_session(7).expect("disconnect");

    // Assert
    assert_eq!(released, LeaseResponse::Released);
    assert_eq!(sink.lease_count(), 0);
    assert_eq!(metrics.counter_get("fitz_lease_forced_releases_total"), 0);
}
