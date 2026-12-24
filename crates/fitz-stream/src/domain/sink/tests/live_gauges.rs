use super::*;
use fitz_core::observability::metrics::MetricsCollector;

fn setup_metrics_context() -> (TestContext, MetricsCollector) {
    let family = RouteFamily::new(1);
    let router = Arc::new(Router::new());
    let read_model = crate::control::admin::AdminReadModel::new();
    let metrics = MetricsCollector::new();
    let sink = Arc::new(
        StreamDomain::new_with_storage_layout_and_families(
            fitz_storage::storage::FitzStorageEngine::new(
                fitz_storage::testkit::create_test_engine_with_cfs(vec![1, 2]),
            ),
            router.clone(),
            read_model.clone(),
            StreamStorageLayout::default(),
            Some(&[family, RouteFamily::new(2)]),
            StreamStorageWriteOptions::local(),
            (fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize).into(),
        )
        .expect("create Stream test sink")
        .with_metrics(metrics.clone()),
    );
    router.register_domain_pattern("stream", sink.clone() as Arc<dyn MailboxSink>);
    let (source, inbox) = register_session_queue_sink(&router, family, TEST_CLIENT_SESSION_ID);
    (
        TestContext {
            router,
            family,
            source,
            inbox,
            sink,
            admin_read_model: read_model,
        },
        metrics,
    )
}

fn context_for_family(context: &TestContext, family: RouteFamily) -> TestContext {
    let (source, inbox) =
        register_session_queue_sink(&context.router, family, TEST_CLIENT_SESSION_ID);
    TestContext {
        router: Arc::clone(&context.router),
        family,
        source,
        inbox,
        sink: Arc::clone(&context.sink),
        admin_read_model: Arc::clone(&context.admin_read_model),
    }
}

fn subscribe(context: &TestContext) {
    let pattern = "stream://bench/events/*";
    let frame = build_stream_subscribe(pattern);
    let (message_type, payload) = extract_single_tlv_field(&frame);
    let _ = request(context, pattern, message_type, payload);
}

fn live_gauges(metrics: &MetricsCollector) -> (u64, u64, u64) {
    (
        metrics.gauge_get(crate::domain::metrics::METRIC_ACTIVE_GAUGE),
        metrics.gauge_get(crate::domain::metrics::METRIC_APPEND_SESSIONS_GAUGE),
        metrics.gauge_get(crate::domain::metrics::METRIC_SUBSCRIPTIONS_GAUGE),
    )
}

#[test]
fn should_aggregate_stream_live_gauges_across_route_families() {
    // Arrange
    let (first, metrics) = setup_metrics_context();
    let second = context_for_family(&first, RouteFamily::new(2));
    begin_stream(&first, "stream://bench/events/first");
    subscribe(&first);
    begin_stream(&second, "stream://bench/events/second");
    subscribe(&second);

    // Act
    let counts = live_gauges(&metrics);

    // Assert
    assert_eq!(counts, (2, 2, 2));
}

#[test]
fn should_clear_append_session_gauge_after_session_cleanup() {
    // Arrange
    let (context, metrics) = setup_metrics_context();
    begin_stream(&context, "stream://bench/events/first");

    // Act
    context
        .sink
        .deliver(Envelope::new(
            RouteAddress::new(context.family, Route::new("stream://cleanup")),
            fitz_core::runtime::SessionCleanup {
                session_id: TEST_CLIENT_SESSION_ID,
            },
        ))
        .expect("deliver Stream cleanup");

    // Assert
    assert_eq!(
        metrics.gauge_get(crate::domain::metrics::METRIC_APPEND_SESSIONS_GAUGE),
        0
    );
}

#[test]
fn should_preserve_sibling_stream_live_gauges_after_cleanup() {
    // Arrange
    let (first, metrics) = setup_metrics_context();
    let second = context_for_family(&first, RouteFamily::new(2));
    begin_stream(&first, "stream://bench/events/first");
    subscribe(&first);
    begin_stream(&second, "stream://bench/events/second");
    subscribe(&second);

    // Act
    second
        .sink
        .deliver(Envelope::new(
            RouteAddress::new(second.family, Route::new("stream://cleanup")),
            fitz_core::runtime::SessionCleanup {
                session_id: TEST_CLIENT_SESSION_ID,
            },
        ))
        .expect("deliver Stream cleanup");

    // Assert
    assert_eq!(live_gauges(&metrics), (1, 1, 1));
}

#[test]
fn should_exclude_failed_family_live_gauges_after_admin_failure_observation() {
    // Arrange
    let (first, metrics) = setup_metrics_context();
    let second = context_for_family(&first, RouteFamily::new(2));
    begin_stream(&first, "stream://bench/events/first");
    subscribe(&first);
    begin_stream(&second, "stream://bench/events/second");
    subscribe(&second);
    begin_stream(&first, "stream://bench/events/another");
    first.sink.panic_family_actor_for_failpoint(first.family);
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    while !first
        .sink
        .family_health_snapshot()
        .failed_families
        .contains(&first.family)
        && std::time::Instant::now() < deadline
    {
        std::thread::yield_now();
    }

    // Act
    first.sink.refresh_admin_snapshot_if_dirty();

    // Assert
    assert_eq!(live_gauges(&metrics), (1, 1, 1));
}

#[test]
fn should_not_warn_from_maintenance_about_a_failed_family() {
    // Arrange
    let context = setup_test_context();
    let failed = context.family;
    context.sink.panic_family_actor_for_failpoint(failed);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !context
        .sink
        .family_health_snapshot()
        .failed_families
        .contains(&failed)
    {
        assert!(std::time::Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }

    // Act
    let warnings = fitz_core::testkit::logs::warnings_logged(|| {
        context.sink.run_maintenance_slice();
        let _ = context.sink.stream_count();
    });

    // Assert
    assert_eq!(warnings, Vec::<String>::new());
}

/// `/metrics` reads the gauges without asking any family for a snapshot.
#[test]
fn should_remove_a_failed_family_from_live_gauges_without_an_admin_read() {
    // Arrange
    let (first, metrics) = setup_metrics_context();
    let second = context_for_family(&first, RouteFamily::new(2));
    begin_stream(&first, "stream://bench/events/first");
    subscribe(&first);
    begin_stream(&second, "stream://bench/events/second");
    subscribe(&second);

    // Act
    first.sink.panic_family_actor_for_failpoint(first.family);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !first
        .sink
        .family_health_snapshot()
        .failed_families
        .contains(&first.family)
    {
        assert!(std::time::Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }

    // Assert
    assert_eq!(live_gauges(&metrics), (1, 1, 1));
}

/// Reads the subscription count at the moment a frame reaches the client.
struct CountsAtArrival {
    sink: std::sync::Weak<StreamDomain>,
    seen: parking_lot::Mutex<Vec<usize>>,
}

impl MailboxSink for CountsAtArrival {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        if let Some(sink) = self.sink.upgrade() {
            self.seen.lock().push(sink.subscription_count());
        }
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

#[test]
fn should_publish_a_subscription_before_its_answer_reaches_the_client() {
    // Arrange
    let (context, _metrics) = setup_metrics_context();
    let client = Arc::new(CountsAtArrival {
        sink: Arc::downgrade(&context.sink),
        seen: parking_lot::Mutex::new(Vec::new()),
    });
    context.router.register(
        context.source.clone(),
        client.clone() as Arc<dyn MailboxSink>,
    );
    let pattern = "stream://bench/events/*";
    let (message_type, payload) = extract_single_tlv_field(&build_stream_subscribe(pattern));

    // Act
    route_frame(
        context.router.as_ref(),
        &context.source,
        pattern,
        TEST_CLIENT_SESSION_ID,
        ChannelId::Pub,
        message_type,
        payload,
        context.family,
    )
    .expect("stream route");

    // Assert
    assert_eq!(client.seen.lock().first(), Some(&1));
}
