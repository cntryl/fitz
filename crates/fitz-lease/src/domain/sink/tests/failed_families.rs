//! Periodic Lease jobs leave failed families alone.

use super::*;

fn two_family_sink() -> (
    LeaseDomain,
    fitz_core::observability::metrics::MetricsCollector,
) {
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = LeaseDomain::new_with_families(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
        &[RouteFamily::new(1), RouteFamily::new(2)],
    )
    .with_metrics(collector.clone());
    (sink, collector)
}

#[test]
fn should_not_report_a_failed_family_on_every_sweep() {
    // Arrange
    let (sink, collector) = two_family_sink();
    let failed = RouteFamily::new(1);
    sink.panic_family_for_tests(failed);
    let deadline = Instant::now() + Duration::from_secs(5);
    while sink.is_family_running(failed) {
        assert!(Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }

    // Act
    let warnings = fitz_core::testkit::logs::warnings_logged(|| {
        for _ in 0..20 {
            sink.sweep_expired_state();
        }
    });

    // Assert
    assert_eq!(warnings, Vec::<String>::new());
    assert_eq!(
        collector.counter_get(crate::domain::metrics::METRIC_SWEEP_ENQUEUE_FAILURES_TOTAL),
        0
    );
}

#[test]
fn should_name_the_family_whose_control_lane_refused_a_sweep() {
    // Arrange
    let (sink, _collector) = two_family_sink();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("Lease family should block");
    let (reply_tx, _reply_rx) = crossbeam_channel::unbounded();
    let fill = || {
        let command = LeaseDomainCommand::CleanupSession(9, reply_tx.clone());
        sink.enqueue(
            RouteFamily::new(1),
            fitz_core::runtime::FamilyActorLane::Control,
            command,
        )
    };
    while fill().is_ok() {}

    // Act
    let warnings = fitz_core::testkit::logs::warnings_logged(|| sink.sweep_expired_state());
    release_tx.send(()).expect("release Lease family");

    // Assert
    assert!(
        warnings.iter().any(|line| line.contains("route_family=1 ")),
        "{warnings:?}"
    );
}

#[test]
fn should_answer_a_waiting_acquire_once_when_its_family_fails() {
    // Arrange
    let family = RouteFamily::new(1);
    let router = Arc::new(Router::new());
    let mailbox = Arc::new(Mailbox::new(8));
    let inbox = fitz_core::runtime::routing::session_inbox_address(family, 7);
    router.register(inbox.clone(), mailbox.clone());
    let sink = LeaseDomain::new(router, crate::control::admin::AdminReadModel::new());
    let route = "lease://acme/locks/resource";
    hold(&sink, family, route, 8);
    let correlation = std::num::NonZeroU64::new(11);
    let frame = FrameContext::new(
        7,
        ChannelId::Lease,
        MessageType::new(400),
        encode_waiting_lease_acquire(route, "waiter", 60, 30),
        family,
    )
    .with_correlation(correlation);
    sink.deliver(Envelope::from_route(
        inbox,
        RouteAddress::new(family, Route::new(route)),
        frame,
    ))
    .expect("queue ACQUIRE");
    let queued = receive_envelope(&mailbox, "queued")
        .into_payload::<FrameContext>()
        .unwrap();
    assert!(!queued.response_final);

    // Act
    sink.panic_family_for_tests(family);

    // Assert
    let answer = receive_envelope(&mailbox, "final answer")
        .into_payload::<FrameContext>()
        .unwrap();
    assert!(answer.response_final);
    assert_eq!(answer.correlation, correlation);
    let (code, message) = crate::wire::error_codes::decode_error_body(&answer.payload).unwrap();
    assert_eq!(code, 5006);
    assert!(message.contains("outcome is unknown"));
    assert_no_envelope(&mailbox);
}
