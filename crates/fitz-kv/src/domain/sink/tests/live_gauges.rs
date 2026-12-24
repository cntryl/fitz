//! The subscription gauge must cover every family, not only the last one served.

use super::*;

fn watch(sink: &KvDomain, router: &Router, family: u32, session: u64, route: &str) {
    let family = RouteFamily::new(family);
    let address = RouteAddress::new(family, Route::new(format!("inbox://session/{session}")));
    let mailbox = Arc::new(Mailbox::new(8));
    router.register(address.clone(), mailbox.clone());
    sink.deliver(Envelope::from_route(
        address,
        RouteAddress::new(family, Route::new("kv://acme/app/any")),
        FrameContext::new(
            session,
            ChannelId::Sub,
            MessageType::new(109),
            encode_kv_subscribe(route),
            family,
        ),
    ))
    .expect("deliver KV subscribe");
    mailbox
        .receiver()
        .recv_timeout(Duration::from_secs(5))
        .expect("KV subscribe response");
}

fn two_family_sink() -> (
    KvDomain,
    Arc<Router>,
    fitz_core::observability::metrics::MetricsCollector,
) {
    let router = Arc::new(Router::new());
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = KvDomain::new_with_families(
        crate::testkit::create_test_engine_with_cfs(vec![1, 2]),
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
        &[RouteFamily::new(1), RouteFamily::new(2)],
    )
    .with_metrics(collector.clone());
    (sink, router, collector)
}

#[test]
fn should_count_watches_of_every_family_in_the_subscription_gauge() {
    // Arrange
    let (sink, router, collector) = two_family_sink();
    watch(&sink, &router, 1, 7, "kv://acme/app/a");
    watch(&sink, &router, 1, 7, "kv://acme/app/b");

    // Act
    watch(&sink, &router, 2, 8, "kv://acme/app/c");

    // Assert
    assert_eq!(collector.gauge_get("fitz_kv_subscriptions_gauge"), 3);
}

#[test]
fn should_remove_a_failed_family_from_the_subscription_gauge() {
    // Arrange
    let (sink, router, collector) = two_family_sink();
    let failed = RouteFamily::new(1);
    watch(&sink, &router, 2, 8, "kv://acme/app/c");
    watch(&sink, &router, 1, 7, "kv://acme/app/a");
    watch(&sink, &router, 1, 7, "kv://acme/app/b");

    // Act
    sink.panic_family_actor_for_failpoint(failed);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !sink
        .family_health_snapshot()
        .failed_families
        .contains(&failed)
    {
        assert!(Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }

    // Assert
    assert_eq!(collector.gauge_get("fitz_kv_subscriptions_gauge"), 1);
}
