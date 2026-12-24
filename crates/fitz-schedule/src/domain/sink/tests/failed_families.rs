//! A failed Schedule family leaves the gauges and the periodic scan.

use super::*;

fn fail_family(sink: &ScheduleDomain, family: RouteFamily) {
    sink.panic_family_for_tests(family);
    let deadline = Instant::now() + Duration::from_secs(5);
    while sink.is_family_running(family) {
        assert!(Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }
}

fn store_with_one_schedule_per_family() -> crate::domain::ScheduleStore {
    let store =
        crate::domain::ScheduleStore::new(crate::testkit::create_test_engine_with_cfs(vec![1, 2]));
    let payload = Bytes::from_static(b"nightly");
    for family in [1, 2] {
        store
            .insert(
                family,
                crate::domain::store::ScheduleInsert {
                    route: "schedule://acme/jobs/nightly/run",
                    cron: "0 0 1 1 *",
                    delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                    payload: &payload,
                    next_fire_ms: 4_000_000_000_000,
                    last_fire_ms: None,
                    executions_total: 0,
                },
                fitz_storage::domains::WritePolicy::Buffered,
            )
            .expect("insert schedule");
    }
    store
}

#[test]
fn should_remove_a_failed_family_from_the_active_gauge() {
    // Arrange
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = ScheduleDomain::new(
        store_with_one_schedule_per_family(),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
    .with_metrics(collector.clone());
    sink.preload_persisted_families().expect("preload");
    assert_eq!(
        collector.gauge_get(crate::domain::metrics::METRIC_ACTIVE_GAUGE),
        2
    );

    // Act
    fail_family(&sink, RouteFamily::new(1));

    // Assert
    assert_eq!(
        collector.gauge_get(crate::domain::metrics::METRIC_ACTIVE_GAUGE),
        1
    );
}

#[test]
fn should_not_warn_from_the_due_scan_about_a_failed_family() {
    // Arrange
    let sink = ScheduleDomain::new(
        store_with_one_schedule_per_family(),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    fail_family(&sink, RouteFamily::new(1));

    // Act
    let warnings = fitz_core::testkit::logs::warnings_logged(|| sink.scan_due_schedules());

    // Assert
    assert_eq!(warnings, Vec::<String>::new());
}

#[test]
fn should_answer_a_queued_schedule_request_once_when_its_family_fails() {
    // Arrange
    let family = RouteFamily::new(1);
    let router = Arc::new(Router::new());
    let inbox = fitz_core::runtime::routing::session_inbox_address(family, 7);
    let mailbox = Arc::new(Mailbox::new(8));
    router.register(inbox.clone(), mailbox.clone());
    let sink = ScheduleDomain::new(
        store_with_one_schedule_per_family(),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_family_for_tests(family, entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("family blocked");
    let route = "schedule://acme/jobs/nightly/run";
    let correlation = std::num::NonZeroU64::new(9);
    let frame = FrameContext::new(
        7,
        ChannelId::Sub,
        MessageType::new(700),
        encode_schedule_create(route, "0 0 1 1 *", b"nightly"),
        family,
    )
    .with_correlation(correlation);
    sink.deliver(Envelope::from_route(
        inbox,
        RouteAddress::new(family, Route::new(route)),
        frame,
    ))
    .expect("queued");

    // Act
    sink.panic_family_for_tests(family);
    release_tx.send(()).expect("release family");

    // Assert
    let answer = receive_envelope(&mailbox, "final answer")
        .into_payload::<FrameContext>()
        .unwrap();
    assert_eq!(answer.correlation, correlation);
    let (code, message) = crate::wire::error_codes::decode_error_body(&answer.payload).unwrap();
    assert_eq!(code, 7006);
    assert!(message.contains("outcome is unknown"));
    assert_no_envelope(&mailbox);
}
