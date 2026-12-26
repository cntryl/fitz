use super::*;

#[test]
fn should_reject_cursor_with_a_tampered_offset() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = new_list_test_sink();
    for route in ["a", "b", "c"] {
        acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/renderers/{route}"),
            1,
            "owner",
        );
    }
    let first = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        None,
        Some(1),
        1,
    );
    let LeaseResponse::ListPage { next_cursor, .. } = first else {
        panic!("expected a ListPage response, got {first:?}");
    };
    let cursor = next_cursor.expect("expected a continuation cursor");

    // Act: present the same snapshot ID with an offset that wasn't issued
    // — neither replaying (too low) nor skipping ahead (too high) is
    // accepted, even though both remain within `items.len()`.
    let replayed = LeaseListCursor {
        snapshot_id: cursor.snapshot_id,
        offset: cursor.offset.saturating_sub(1),
    };
    let skipped = LeaseListCursor {
        snapshot_id: cursor.snapshot_id,
        offset: cursor.offset + 1,
    };

    // Assert
    for tampered in [replayed, skipped] {
        let response = sink.list_for_tests(
            family,
            Route::new("lease://acme/renderers/*"),
            Some(tampered),
            Some(1),
            1,
        );
        assert_eq!(response, LeaseResponse::InvalidListCursor);
    }

    // The untampered cursor still resolves correctly afterward.
    let continued = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        Some(cursor),
        Some(1),
        1,
    );
    assert!(matches!(continued, LeaseResponse::ListPage { .. }));
}

#[test]
fn should_preserve_lease_list_cursor_when_continuation_reply_cannot_be_delivered() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 7;
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("lease://inbound"));
    let response_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let router = Arc::new(Router::new());
    router.register(
        source.clone(),
        Arc::new(FullResponseSink {
            calls: response_attempts.clone(),
        }),
    );
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = LeaseDomain::new(router, crate::control::admin::AdminReadModel::new())
        .with_metrics(metrics.clone());
    for route in ["a", "b", "c"] {
        acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/renderers/{route}"),
            session_id,
            "owner",
        );
    }
    let first = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        None,
        Some(1),
        session_id,
    );
    let LeaseResponse::ListPage {
        next_cursor: Some(cursor),
        ..
    } = first
    else {
        panic!("expected a continuation cursor, got {first:?}");
    };
    let payload = continuation_payload("lease://acme/renderers/*", cursor, 1);

    // Act
    sink.deliver(Envelope::from_route(
        source,
        destination,
        FrameContext::new(
            session_id,
            ChannelId::Lease,
            MessageType::new(crate::wire::lease_codec::msg_type::LIST),
            payload,
            family,
        ),
    ))
    .expect("deliver continuation request");
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        let served_count = sink
            .config
            .list_snapshots
            .lock()
            .get(&cursor.snapshot_id)
            .map(|snapshot| snapshot.served_count);
        let response_was_attempted =
            response_attempts.load(std::sync::atomic::Ordering::Relaxed) == 1;
        if response_was_attempted && served_count == Some(cursor.offset) {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(
        response_attempts.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(
        metrics.counter_get(crate::domain::metrics::METRIC_RESPONSE_DROPS_TOTAL),
        1,
        "full client mailbox should reject the continuation response"
    );
    assert_eq!(
        sink.config
            .list_snapshots
            .lock()
            .get(&cursor.snapshot_id)
            .map(|snapshot| snapshot.served_count),
        Some(cursor.offset),
        "undelivered continuation should restore the previous offset"
    );

    // Assert
    let retry = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        Some(cursor),
        Some(1),
        session_id,
    );
    let LeaseResponse::ListPage { items, .. } = retry else {
        panic!("expected retryable page after failed delivery, got {retry:?}");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].route.as_str(), "lease://acme/renderers/b");
}
