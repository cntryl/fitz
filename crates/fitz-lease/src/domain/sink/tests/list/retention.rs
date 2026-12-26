use super::*;

#[test]
fn should_drain_served_items_from_retained_snapshot_memory() {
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

    // Assert: only the two not-yet-served items remain retained, not the
    // original three.
    assert_eq!(
        sink.config
            .list_snapshots
            .lock()
            .get(&cursor.snapshot_id)
            .map(|snapshot| snapshot.items.len()),
        Some(2)
    );

    // Act: serve the next page.
    let second = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        Some(cursor),
        Some(1),
        1,
    );
    let LeaseResponse::ListPage { next_cursor, .. } = second else {
        panic!("expected a ListPage response, got {second:?}");
    };
    let cursor = next_cursor.expect("expected a continuation cursor");

    // Assert: down to one retained item.
    assert_eq!(
        sink.config
            .list_snapshots
            .lock()
            .get(&cursor.snapshot_id)
            .map(|snapshot| snapshot.items.len()),
        Some(1)
    );
}

#[test]
fn should_evict_least_recently_touched_snapshot_when_retained_item_budget_is_exceeded() {
    // Arrange
    // Several independent multi-page scans, each retaining a few
    // not-yet-served items, until the (test-shrunk) global retained-item
    // budget is exceeded. Each scan uses its own family so the (also
    // test-shrunk) per-family candidate ceiling never interferes — this
    // test is about the cross-family retained-memory bound specifically.
    let scans_needed = crate::domain::protocol::LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL / 2 + 2;
    let families: Vec<_> = (0..scans_needed)
        .map(|scan| RouteFamily::new(u32::try_from(scan).expect("scan index fits u32") + 1))
        .collect();
    let sink = LeaseDomain::new_with_families(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
        &families,
    );
    let mut first_snapshot_id = None;

    // Act
    for scan in 0..scans_needed {
        let family = RouteFamily::new(u32::try_from(scan).expect("scan index fits u32") + 1);
        for item in 0..3 {
            acquire_immediate(
                &sink,
                family,
                &format!("lease://acme/scan{scan}/doc-{item}"),
                1,
                "owner",
            );
        }
        let response = sink.list_for_tests(
            family,
            Route::new(format!("lease://acme/scan{scan}/*")),
            None,
            Some(1),
            1,
        );
        let LeaseResponse::ListPage { next_cursor, .. } = response else {
            panic!("expected a ListPage response, got {response:?}");
        };
        let cursor = next_cursor.expect("expected a continuation cursor (2 items retained)");
        if scan == 0 {
            first_snapshot_id = Some(cursor.snapshot_id);
        }
    }

    // Assert
    // The retained total across every outstanding snapshot never
    // exceeds the global bound, and the oldest scan was evicted to make
    // room rather than growing past it.
    let total_retained: usize = sink
        .config
        .list_snapshots
        .lock()
        .values()
        .map(|snapshot| snapshot.items.len())
        .sum();
    assert!(
        total_retained <= crate::domain::protocol::LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL,
        "retained {total_retained} items, over the global budget"
    );
    assert!(
        !sink
            .config
            .list_snapshots
            .lock()
            .contains_key(&first_snapshot_id.expect("first scan issued a cursor")),
        "the least-recently-touched snapshot should have been evicted"
    );
}

#[test]
fn should_reject_lease_list_cursor_from_a_different_session() {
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
        1, // session 1 starts the scan
    );
    let LeaseResponse::ListPage { next_cursor, .. } = first else {
        panic!("expected a ListPage response, got {first:?}");
    };
    let cursor = next_cursor.expect("expected a continuation cursor");

    // Act: session 2 tries to continue session 1's scan.
    let hijack_attempt = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        Some(cursor),
        Some(1),
        2,
    );

    // Assert
    assert_eq!(hijack_attempt, LeaseResponse::InvalidListCursor);

    // The rightful session can still continue it afterward.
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
fn should_remove_lease_list_snapshot_on_session_cleanup() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = new_list_test_sink();
    for route in ["a", "b", "c"] {
        acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/renderers/{route}"),
            9,
            "owner",
        );
    }
    let first = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        None,
        Some(1),
        9,
    );
    let LeaseResponse::ListPage { next_cursor, .. } = first else {
        panic!("expected a ListPage response, got {first:?}");
    };
    let cursor = next_cursor.expect("expected a continuation cursor");
    assert_eq!(sink.config.list_snapshots.lock().len(), 1);

    // Act: session 9 disconnects before finishing the scan.
    let _ = sink.cleanup_session(9);

    // Assert: the abandoned snapshot is gone, and the stale cursor no
    // longer resolves.
    assert_eq!(sink.config.list_snapshots.lock().len(), 0);
    let after_cleanup = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        Some(cursor),
        Some(1),
        9,
    );
    assert_eq!(after_cleanup, LeaseResponse::InvalidListCursor);
}

#[test]
fn should_reclaim_idle_lease_list_snapshot_past_its_ttl() {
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
    assert!(matches!(first, LeaseResponse::ListPage { .. }));
    assert_eq!(sink.config.list_snapshots.lock().len(), 1);

    // Back-date the snapshot's last-touched time past the idle TTL rather
    // than sleeping in a unit test.
    {
        let mut snapshots = sink.config.list_snapshots.lock();
        for snapshot in snapshots.values_mut() {
            snapshot.last_touched_at = std::time::Instant::now()
                .checked_sub(std::time::Duration::from_secs(
                    crate::domain::protocol::LEASE_LIST_SNAPSHOT_IDLE_TTL_SECS + 1,
                ))
                .expect("instant far enough in the past");
        }
    }

    // Act
    sink.sweep_list_snapshots_for_tests();

    // Assert
    assert_eq!(sink.config.list_snapshots.lock().len(), 0);
}

#[test]
fn should_classify_invalid_list_responses_as_failures() {
    // Arrange
    let responses = [
        LeaseResponse::InvalidListPattern("bad pattern".to_string()),
        LeaseResponse::InvalidListCursor,
    ];

    // Act
    let failures =
        responses.map(|response| LeaseFamilyRuntime::lease_response_is_failure(&response));

    // Assert
    assert_eq!(failures, [true, true]);
}
