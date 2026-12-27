use super::*;

struct BlockedMailbox {
    entered: crossbeam_channel::Sender<()>,
    release: crossbeam_channel::Receiver<()>,
}
impl MailboxSink for BlockedMailbox {
    fn deliver(&self, _: Envelope) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.entered.send(()).unwrap();
        self.release.recv_timeout(Duration::from_secs(5)).unwrap();
        Err(fitz_core::runtime::DeliveryError::MailboxFull {
            capacity: 1,
            current_len: 1,
        })
    }
    fn deliver_high_priority(
        &self,
        envelope: Envelope,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.deliver(envelope)
    }
}

#[test]
fn should_bound_snapshot_retention_across_failed_delivery() {
    // Arrange
    use crate::domain::protocol::LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL as LIMIT;
    let first = RouteFamily::new(1);
    let other = RouteFamily::new(2);
    let router = Arc::new(Router::new());
    let sink = LeaseDomain::new_with_families(
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
        &[first, other],
    );
    let pattern = "lease://acme/jobs/*";
    for family in [first, other] {
        for item in 0..50 {
            acquire_immediate(
                &sink,
                family,
                &format!("lease://acme/jobs/{item}"),
                1,
                "owner",
            );
        }
    }
    let scan = |family, session, size| {
        let LeaseResponse::ListPage {
            next_cursor: Some(cursor),
            ..
        } = sink.list_for_tests(family, Route::new(pattern), None, Some(size), session)
        else {
            panic!("expected a continuation")
        };
        cursor
    };
    let cursor = scan(first, 7, 1);
    for session in 10..19 {
        scan(other, session, 1);
    }
    scan(other, 19, 40);
    let retained = || {
        sink.config
            .list_snapshots
            .lock()
            .values()
            .map(|s| s.items.len())
            .sum::<usize>()
    };
    assert_eq!(retained(), LIMIT);

    let (entered, delivering) = crossbeam_channel::bounded(1);
    let (release, blocked) = crossbeam_channel::bounded(1);
    let source = RouteAddress::new(first, Route::new("inbox://session/7"));
    router.register(
        source.clone(),
        Arc::new(BlockedMailbox {
            entered,
            release: blocked,
        }),
    );
    let payload = continuation_payload(pattern, cursor, 1);

    // Act
    sink.deliver(Envelope::from_route(
        source,
        RouteAddress::new(first, Route::new("lease://inbound")),
        FrameContext::new(
            7,
            ChannelId::Lease,
            MessageType::new(crate::wire::lease_codec::msg_type::LIST),
            payload,
            first,
        ),
    ))
    .unwrap();
    delivering.recv_timeout(Duration::from_secs(5)).unwrap();
    scan(other, 20, 49);
    release.send(()).unwrap();
    sink.await_normal_lane_for_tests(first);
    let after_failure = retained();
    let retry = sink.list_for_tests(first, Route::new(pattern), Some(cursor), Some(1), 7);

    // Assert
    assert!(matches!(retry, LeaseResponse::ListPage { .. }));
    assert!(
        after_failure <= LIMIT,
        "retained {after_failure} items against a {LIMIT} item cap"
    );
}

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
