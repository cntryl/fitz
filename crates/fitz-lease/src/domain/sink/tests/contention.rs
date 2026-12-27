//! What waiters, watchers, admins and metrics see as a contended lease ends.

use super::*;
use fitz_core::runtime::utc::parse_rfc3339;
use time::{SignedDuration, UtcDateTime};

const ERR_WAIT_EXPIRED: u16 = crate::wire::error_codes::lease::ERR_ACQUIRE_WAIT_EXPIRED;
const CONTENDED: &str = "lease://acme/locks/contended";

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
    let route = CONTENDED;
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

impl Contended {
    /// The answer to a QUERY from session 6.
    fn query(&self) -> Bytes {
        let family = self.key.family;
        let frame = FrameContext::new(
            6,
            ChannelId::Lease,
            MessageType::new(403),
            encode_lease_query(CONTENDED),
            family,
        );
        self.sink
            .deliver(Envelope::from_route(
                RouteAddress::new(family, Route::new("inbox://session/6")),
                RouteAddress::new(family, Route::new(CONTENDED)),
                frame,
            ))
            .expect("deliver query");
        self.sink.await_normal_lane_for_tests(family);
        let messages = self.inboxes[0].receiver().try_iter();
        let mut frames = messages.filter_map(Envelope::into_payload::<FrameContext>);
        let answer = frames
            .find(|frame| frame.msg_type.as_u16() == 403)
            .expect("query answer");
        answer.payload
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

/// The final answer to a queued acquire: its fencing token, or its error code.
fn answer_to_waiter(mailbox: &Mailbox) -> Result<u64, u16> {
    let answer = receive_envelope(mailbox, "answer to the waiter");
    let payload = &answer.payload::<FrameContext>().expect("frame").payload;
    if payload[0] == 0 {
        assert_eq!(payload[1], 0, "response type Acquired");
        let token = payload[2..10].try_into().expect("fencing token");
        Ok(u64::from_be_bytes(token))
    } else {
        let error = crate::wire::error_codes::decode_error_body(payload);
        Err(error.expect("error body").0)
    }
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
    assert_eq!(lease.admin.leases(None)[0].owner_session_id, "8");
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
        // A round trip on the control lane, behind a sweep.
        let _ = sink.subscription_count();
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

/// A lease can expire, and waits can end, before the broker looks at the key
/// again. The answers follow the order in which that happened.
#[test]
fn should_grant_the_oldest_waiter_whose_wait_outlasted_the_lease() {
    // Arrange
    type End = fn(&Contended);
    let ago = Duration::from_millis;
    let paths: [End; 4] = [
        |lease| lease.sink.sweep_expired_state(),
        |lease| {
            let late = lease
                .sink
                .extend_for_tests(&lease.key, "session:7:o", 1, 30);
            assert_eq!(late, LeaseResponse::Expired);
        },
        |lease| lease.sink.cleanup_session(7).expect("holder disconnect"),
        |lease| {
            let family = lease.key.family;
            let _ = lease
                .sink
                .acquire_for_bench(&lease.key, 10, "newcomer", 30, family);
        },
    ];
    let answers = |end: End, waits_ended: [Duration; 2]| {
        let lease = contended(30);
        lease
            .sink
            .backdate_for_tests(&lease.key, ago(20), &waits_ended);
        end(&lease);
        let waiters = [&lease.inboxes[2], &lease.inboxes[3]];
        let answers = waiters.map(|inbox| answer_to_waiter(inbox));
        lease.sink.sweep_expired_state();
        for inbox in waiters {
            assert!(message_types(inbox).is_empty(), "one answer to each waiter");
        }
        answers
    };

    for end in paths {
        // Act
        let both_outlasted_it = answers(end, [ago(10), ago(5)]);
        let first_gave_up_before = answers(end, [ago(30), ago(10)]);
        let both_gave_up_before = answers(end, [ago(30), ago(25)]);

        // Assert
        assert_eq!(both_outlasted_it, [Ok(2), Err(ERR_WAIT_EXPIRED)]);
        assert_eq!(first_gave_up_before, [Err(ERR_WAIT_EXPIRED), Ok(3)]);
        assert_eq!(both_gave_up_before, [Err(ERR_WAIT_EXPIRED); 2]);
    }
}

#[test]
fn should_start_the_ttl_at_the_grant_when_the_lease_expired_earlier() {
    // Arrange
    let lease = contended(30);
    let ago = Duration::from_secs;
    lease
        .sink
        .backdate_for_tests(&lease.key, ago(20), &[ago(10), ago(10)]);
    let granted_after = UtcDateTime::now();

    // Act
    lease.sink.sweep_expired_state();
    // A round trip on the control lane, behind the sweep.
    let _ = lease.sink.subscription_count();
    assert_eq!(lease.sink.lease_count(), 1);
    let held = lease.admin.leases(None);

    // Assert
    let expires_at = parse_rfc3339(&held[0].expires_at).expect("expiry");
    assert_eq!(held[0].owner_session_id, "8");
    assert!(expires_at > granted_after + SignedDuration::seconds(28));
}

#[test]
fn should_count_a_success_when_a_free_lease_is_queried() {
    // Arrange
    let family = RouteFamily::new(1);
    let route = "lease://acme/locks/free";
    let inbox = RouteAddress::new(family, Route::new("inbox://session/7"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(inbox.clone(), mailbox.clone());
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = LeaseDomain::new(router, crate::control::admin::AdminReadModel::new())
        .with_metrics(metrics.clone());

    // Act
    sink.deliver(Envelope::from_route(
        inbox,
        RouteAddress::new(family, Route::new(route)),
        FrameContext::new(
            7,
            ChannelId::Lease,
            MessageType::new(403),
            encode_lease_query(route),
            family,
        ),
    ))
    .expect("deliver query");
    let answer = receive_envelope(&mailbox, "query answer");
    sink.await_normal_lane_for_tests(family);

    // Assert
    let payload = &answer.payload::<FrameContext>().expect("frame").payload;
    assert_eq!(payload[..2], [0, 0], "status 0, no holder");
    assert_eq!(metrics.counter_get("fitz_lease_failure_total"), 0);
    assert_eq!(metrics.counter_get("fitz_lease_success_total"), 1);
}

/// Nothing has looked at the key since its lease expired.
#[test]
fn should_name_the_next_holder_when_an_expired_lease_is_queried() {
    // Arrange
    let lease = contended(30);
    assert!(lease.sink.expire_lease_for_tests(&lease.key));

    // Act
    let answer = lease.query();

    // Assert
    let owner = b"session:8:o";
    assert_eq!(answer[..2], [0, 1], "status 0 with a holder");
    assert_eq!(answer[6..6 + owner.len()], *owner);
    assert_eq!(answer[answer.len() - 4..], [0, 0, 0, 1], "one waiter left");
    assert_eq!(answer_to_waiter(&lease.inboxes[2]), Ok(2));
    assert_eq!(lease.metrics.counter_get("fitz_lease_failure_total"), 0);
}

#[test]
fn should_report_a_free_key_when_an_expired_lease_without_waiters_is_queried() {
    // Arrange
    let lease = contended(30);
    let ago = Duration::from_millis;
    lease
        .sink
        .backdate_for_tests(&lease.key, ago(20), &[ago(30), ago(25)]);

    // Act
    let answer = lease.query();

    // Assert
    assert_eq!(answer[..], [0, 0, 0, 0, 0, 0], "status 0, free, no waiters");
    assert_eq!(lease.sink.lease_count(), 0);
    assert_eq!(lease.metrics.counter_get("fitz_lease_failure_total"), 0);
}

#[test]
fn should_keep_counting_held_leases_while_the_family_is_busy() {
    // Arrange
    let lease = contended(30);
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    lease.sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("family is busy");

    // Act
    let busy = lease.sink.lease_count();
    release_tx.send(()).expect("release family");

    // Assert
    assert_eq!(busy, 1);
}

#[test]
fn should_name_a_busy_family_instead_of_reporting_no_waiters() {
    // Arrange
    let lease = contended(30);
    let family = lease.key.family;
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    lease.sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("family is busy");

    // Act
    let (_, unanswered) = lease.sink.read_waiters(Some(family));
    release_tx.send(()).expect("release family");

    // Assert
    assert_eq!(unanswered, [family]);
}
