//! Queue gauges cover every family, and periodic jobs leave failed ones alone.

use super::*;

const ROUTE: &str = "queue://acme/jobs/email";

fn two_family_sink() -> (
    QueueDomain,
    fitz_core::observability::metrics::MetricsCollector,
) {
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1, 2]),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
    .with_metrics(collector.clone());
    (sink, collector)
}

fn enqueue(sink: &QueueDomain, family: u32) {
    let family = RouteFamily::new(family);
    sink.deliver(Envelope::from_route(
        RouteAddress::new(family, Route::new("inbox://session/7")),
        RouteAddress::new(family, Route::new(ROUTE)),
        FrameContext::new(
            7,
            ChannelId::Pub,
            MessageType::new(200),
            encode_queue_send(ROUTE, b"email"),
            family,
        ),
    ))
    .expect("enqueue");
}

fn fail_family(sink: &QueueDomain, family: RouteFamily) {
    sink.panic_family_actor_for_failpoint(family);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !sink
        .family_health_snapshot()
        .failed_families
        .contains(&family)
    {
        assert!(Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }
}

#[test]
fn should_count_ready_messages_of_every_family() {
    // Arrange
    let (sink, collector) = two_family_sink();
    for _ in 0..3 {
        enqueue(&sink, 1);
    }

    // Act
    enqueue(&sink, 2);

    // Assert
    assert_eq!(collector.gauge_get("fitz_queue_ready_gauge"), 4);
}

#[test]
fn should_remove_a_failed_family_from_the_ready_gauge() {
    // Arrange
    let (sink, collector) = two_family_sink();
    enqueue(&sink, 2);
    enqueue(&sink, 2);
    enqueue(&sink, 1);

    // Act
    fail_family(&sink, RouteFamily::new(1));

    // Assert
    assert_eq!(collector.gauge_get("fitz_queue_ready_gauge"), 2);
}

#[test]
fn should_not_warn_from_periodic_work_about_a_failed_family() {
    // Arrange
    let (sink, _collector) = two_family_sink();
    fail_family(&sink, RouteFamily::new(1));

    // Act
    let warnings = fitz_core::testkit::logs::warnings_logged(|| {
        sink.sweep_runtime_state();
        sink.refresh_admin_snapshot_if_dirty();
    });

    // Assert
    assert_eq!(warnings, Vec::<String>::new());
}

#[test]
fn should_answer_a_waiting_reserve_once_when_its_family_fails() {
    // Arrange
    use super::client_bench::{error_code, Bench, RESERVE};
    let bench = Bench::new();
    let client = bench.client(7);
    bench.send(
        &client,
        RESERVE,
        encode_queue_reserve_wait(ROUTE, 30, 1, 60),
    );
    assert!(client.frames().is_empty());

    // Act
    fail_family(&bench.sink, bench.family);

    // Assert
    let replies = client.frames();
    assert_eq!(replies.len(), 1);
    assert_eq!(error_code(&replies[0]), 4006);
}
