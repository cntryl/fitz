use super::*;
use crate::observability as obs;
use crate::runtime::routing::{Route, RouteAddress, RouteFamily};
use parking_lot::Mutex;

/// Helper to create test route addresses
fn test_address(family: u64, route: &str) -> RouteAddress {
    RouteAddress::new(
        RouteFamily::try_from(family).expect("test family must fit in u32"),
        Route::new(route),
    )
}

/// Mock sink for testing
struct MockSink {
    delivered: Mutex<Vec<Envelope>>,
    should_fail: bool,
}

struct PanicSink;

impl MockSink {
    fn new() -> Self {
        Self {
            delivered: Mutex::new(Vec::new()),
            should_fail: false,
        }
    }

    fn failing() -> Self {
        Self {
            delivered: Mutex::new(Vec::new()),
            should_fail: true,
        }
    }

    fn count(&self) -> usize {
        self.delivered.lock().len()
    }
}

impl MailboxSink for PanicSink {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        panic!("router sink panic");
    }

    fn deliver_high_priority(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        panic!("router high-priority sink panic");
    }
}

impl MailboxSink for MockSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        if self.should_fail {
            return Err(DeliveryError::MailboxFull {
                capacity: 10,
                current_len: 10,
            });
        }
        self.delivered.lock().push(envelope);
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        // For tests, just use normal delivery
        self.deliver(envelope)
    }
}

#[test]
fn should_route_to_domain_pattern_across_families() {
    // Arrange
    let router = Router::new();
    let sink = Arc::new(MockSink::new());

    // Register "kv" domain pattern (NOT specific to any family)
    router.register_domain_pattern("kv", sink.clone());

    let first = test_address(1, "kv://shared/app/users");
    let second = test_address(2, "kv://shared/app/users");

    // Act
    router.route(Envelope::new(first.clone(), "msg1")).unwrap();
    router.route(Envelope::new(second.clone(), "msg2")).unwrap();

    let delivered = sink.delivered.lock();
    let actual: Vec<_> = delivered
        .iter()
        .map(|envelope| (envelope.destination(), envelope.payload::<&str>().copied()))
        .collect();

    // Assert
    assert_eq!(actual, [(&first, Some("msg1")), (&second, Some("msg2"))]);
}

#[test]
fn should_route_high_priority_to_domain_pattern_across_families() {
    // Arrange
    // Every domain sink in production registers via `register_domain_pattern`
    // (see `domain_manifest.rs`), never an exact address. Control-plane
    // callers such as session cleanup dispatch use `route_high_priority` to
    // reach that sink and must not require an exact registration that
    // production never creates.
    let router = Router::new();
    let sink = Arc::new(MockSink::new());
    router.register_domain_pattern("queue", sink.clone());

    // Act
    let address = test_address(7, "queue://cleanup");
    let result = router.route_high_priority(Envelope::new(address, "cleanup"));

    // Assert
    assert!(
        result.is_ok(),
        "expected domain-pattern fallback, got {result:?}"
    );
    assert_eq!(sink.delivered.lock().len(), 1);
}

#[test]
fn should_prefer_exact_match_over_domain_pattern() {
    // Arrange
    let router = Router::new();
    let exact_sink = Arc::new(MockSink::new());
    let pattern_sink = Arc::new(MockSink::new());

    let address = test_address(1, "kv://acme/app/users");

    // Register both exact and pattern
    router.register(address.clone(), exact_sink.clone());
    router.register_domain_pattern("kv", pattern_sink.clone());

    // Act
    router.route(Envelope::new(address, "msg")).unwrap();

    // Assert - Exact match wins
    assert_eq!(exact_sink.delivered.lock().len(), 1);
    assert_eq!(pattern_sink.delivered.lock().len(), 0);
}

#[test]
fn should_route_directly_to_known_domain_pattern() {
    // Arrange
    let router = Router::new();
    let sink = Arc::new(MockSink::new());
    let address = test_address(7, "queue://inbound");

    router.register_domain_pattern("queue", sink.clone());

    // Act
    let result = router.route_to_domain("queue", Envelope::new(address, "msg"));

    // Assert
    assert!(result.is_ok());
    assert_eq!(sink.count(), 1);
}

#[test]
fn should_return_error_for_unknown_domain() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "unknown://acme/app/users/get");

    // Act
    let result = router.route(Envelope::new(address.clone(), "msg"));

    // Assert
    assert!(matches!(result, Err(RouteError::RouteNotFound(_))));
}

#[test]
fn should_register_route() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let sink = Arc::new(MockSink::new());

    // Act
    router.register(address.clone(), sink);

    // Assert
    assert!(router.contains(&address));
    assert_eq!(router.len(), 1);
}

#[test]
fn should_unregister_route() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let sink = Arc::new(MockSink::new());
    router.register(address.clone(), sink);

    // Act
    router.unregister(&address);

    // Assert
    assert!(!router.contains(&address));
    assert!(router.is_empty());
}

#[test]
fn should_route_envelope_to_registered_route() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let sink = Arc::new(MockSink::new());
    router.register(address.clone(), sink.clone());
    let envelope = Envelope::new(address, "test message");

    // Act
    let result = router.route(envelope);

    // Assert
    assert!(result.is_ok());
    assert_eq!(sink.count(), 1);
}

#[test]
fn should_return_error_for_unregistered_route() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let envelope = Envelope::new(address.clone(), "test message");

    // Act
    let result = router.route(envelope);

    // Assert
    assert_eq!(result, Err(RouteError::RouteNotFound(address)));
}

#[test]
fn should_return_error_for_failed_delivery() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let sink = Arc::new(MockSink::failing());
    router.register(address.clone(), sink);
    let envelope = Envelope::new(address.clone(), "test message");

    // Act
    let result = router.route(envelope);

    // Assert
    assert!(matches!(
        result,
        Err(RouteError::DeliveryFailed(
            _,
            DeliveryError::MailboxFull { .. }
        ))
    ));
}

#[test]
fn should_fail_closed_given_each_domain_actor_panic() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/panic");
    router.register(address.clone(), Arc::new(PanicSink));
    let envelope = Envelope::new(address.clone(), "test message");

    // Act
    let result = router.route(envelope);

    // Assert
    assert!(matches!(
        result,
        Err(RouteError::DeliveryFailed(
            target,
            DeliveryError::SinkPanicked
        )) if target == address
    ));
}

#[test]
fn should_catch_panicking_sink_during_high_priority_delivery() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/system/panic");
    router.register(address.clone(), Arc::new(PanicSink));
    let envelope = Envelope::new(address.clone(), "test message");

    // Act
    let result = router.route_high_priority(envelope);

    // Assert
    assert!(matches!(
        result,
        Err(RouteError::DeliveryFailed(
            target,
            DeliveryError::SinkPanicked
        )) if target == address
    ));
}

#[test]
fn should_record_backpressure_given_a_full_high_priority_lane() {
    // Arrange
    struct HighLaneBackpressuredSink;

    impl MailboxSink for HighLaneBackpressuredSink {
        fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
            Ok(())
        }

        fn deliver_high_priority(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
            Err(DeliveryError::HighLaneFull {
                capacity: 1,
                current_len: 1,
            })
        }
    }

    let metrics = Arc::new(obs::metrics::MetricsCollector::new());
    let _metrics_scope = obs::global::TestMetricsScope::install(Arc::clone(&metrics));
    let router = Router::new();
    let address = test_address(1, "/system/control");
    router.register(address.clone(), Arc::new(HighLaneBackpressuredSink));

    // Act
    let result = router.route_high_priority(Envelope::new(address.clone(), "msg"));

    // Assert
    assert!(matches!(
        result,
        Err(RouteError::DeliveryFailed(
            target,
            DeliveryError::HighLaneFull { .. }
        )) if target == address
    ));
    assert_eq!(
        metrics.counter_get(obs::METRIC_ROUTER_HIGH_LANE_BACKPRESSURE),
        1
    );
}

#[test]
fn should_record_backpressure_for_a_full_domain_but_not_for_a_full_client() {
    // Arrange
    struct FullSink;

    impl MailboxSink for FullSink {
        fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
            Err(DeliveryError::MailboxFull {
                capacity: 1,
                current_len: 1,
            })
        }

        fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
            self.deliver(envelope)
        }
    }

    let metrics = Arc::new(obs::metrics::MetricsCollector::new());
    let _metrics_scope = obs::global::TestMetricsScope::install(Arc::clone(&metrics));
    let router = Router::new();
    let client = crate::runtime::routing::session_inbox_address(RouteFamily::new(1), 7);
    let domain = test_address(1, "notice://acme/news");
    router.register(client.clone(), Arc::new(FullSink));
    router.register_domain_pattern("notice", Arc::new(FullSink));

    // Act
    let counted = [client, domain].map(|address| {
        let refused = router.route(Envelope::new(address, "msg"));
        assert!(refused.is_err());
        metrics.counter_get(obs::METRIC_ROUTER_BACKPRESSURE)
    });

    // Assert
    assert_eq!(counted, [0, 1]);
    assert_eq!(metrics.counter_get(obs::METRIC_DELIVERY_FAILURES), 2);
}

#[test]
fn should_support_multiple_routes() {
    // Arrange
    let router = Router::new();
    let addr1 = test_address(1, "/user/123");
    let addr2 = test_address(1, "/user/456");
    let sink1 = Arc::new(MockSink::new());
    let sink2 = Arc::new(MockSink::new());
    router.register(addr1.clone(), sink1.clone());
    router.register(addr2.clone(), sink2.clone());

    // Act
    router.route(Envelope::new(addr1, "msg1")).unwrap();
    router.route(Envelope::new(addr2, "msg2")).unwrap();

    // Assert
    assert_eq!(sink1.count(), 1);
    assert_eq!(sink2.count(), 1);
    assert_eq!(router.len(), 2);
}

#[test]
fn should_clone_router() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let sink = Arc::new(MockSink::new());
    router.register(address.clone(), sink);

    // Act
    let cloned = router.clone();

    // Assert
    assert!(cloned.contains(&address));
    assert_eq!(cloned.len(), router.len());
}

#[test]
fn should_handle_concurrent_routing() {
    // Arrange
    let router = Router::new();
    let address = test_address(1, "/user/123");
    let sink = Arc::new(MockSink::new());
    router.register(address.clone(), sink.clone());

    let router_clone = router.clone();
    let addr_clone = address.clone();
    let handle = std::thread::spawn(move || {
        for i in 0..10 {
            let envelope = Envelope::new(addr_clone.clone(), i);
            router_clone.route(envelope).unwrap();
        }
    });

    // Act - route from main thread concurrently
    for i in 10..20 {
        let envelope = Envelope::new(address.clone(), i);
        router.route(envelope).unwrap();
    }

    handle.join().unwrap();

    // Assert
    assert_eq!(sink.count(), 20);
}

#[test]
fn should_isolate_same_route_in_different_families() {
    // Arrange
    let router = Router::new();
    let addr_family1 = test_address(1, "/user/123");
    let addr_family2 = test_address(2, "/user/123");
    let sink1 = Arc::new(MockSink::new());
    let sink2 = Arc::new(MockSink::new());
    router.register(addr_family1.clone(), sink1.clone());
    router.register(addr_family2.clone(), sink2.clone());

    // Act
    router.route(Envelope::new(addr_family1, "msg1")).unwrap();
    router.route(Envelope::new(addr_family2, "msg2")).unwrap();

    // Assert
    assert_eq!(sink1.count(), 1, "Family 1 should receive its message");
    assert_eq!(sink2.count(), 1, "Family 2 should receive its message");
    assert_eq!(
        router.len(),
        2,
        "Both routes should be registered independently"
    );
}
