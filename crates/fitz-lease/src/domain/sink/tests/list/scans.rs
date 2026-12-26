use super::*;

#[test]
fn should_scope_lease_list_to_requesting_family_only() {
    // Arrange
    let family_a = RouteFamily::new(1);
    let family_b = RouteFamily::new(2);
    let sink = new_list_test_sink();
    acquire_immediate(&sink, family_a, "lease://acme/renderers/doc-a", 1, "owner");
    acquire_immediate(&sink, family_b, "lease://acme/renderers/doc-b", 2, "owner");

    // Act
    let response = sink.list_for_tests(
        family_a,
        Route::new("lease://acme/renderers/*"),
        None,
        None,
        1,
    );

    // Assert: family B's matching lease is never examined or returned, even
    // though it matches the same selector.
    let LeaseResponse::ListPage { items, next_cursor } = response else {
        panic!("expected a ListPage response, got {response:?}");
    };
    assert_eq!(next_cursor, None);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].route.as_str(), "lease://acme/renderers/doc-a");
}

#[test]
fn should_use_keyed_lookup_for_exact_lease_selector_instead_of_scanning() {
    // Arrange: enough leases in the family to blow the wildcard scan's
    // candidate ceiling, so an exact LIST that instead scanned the family
    // would hit "too many candidates" — proving the exact path is a direct
    // keyed lookup, not a scan, when it doesn't.
    let family = RouteFamily::new(1);
    let sink = new_list_test_sink();
    for i in 0..(LEASE_LIST_MAX_CANDIDATES_PER_SCAN + 5) {
        acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/bulk/doc-{i:05}"),
            1,
            "owner",
        );
    }
    acquire_immediate(&sink, family, "lease://acme/exact/target", 1, "owner-exact");

    // Act
    let hit = sink.list_for_tests(
        family,
        Route::new("lease://acme/exact/target"),
        None,
        None,
        1,
    );
    let miss = sink.list_for_tests(
        family,
        Route::new("lease://acme/exact/nonexistent"),
        None,
        None,
        1,
    );

    // Assert
    let LeaseResponse::ListPage { items, next_cursor } = hit else {
        panic!("expected a ListPage response, got {hit:?}");
    };
    assert_eq!(next_cursor, None);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].route.as_str(), "lease://acme/exact/target");
    assert_eq!(items[0].owner_id, "owner-exact");

    let LeaseResponse::ListPage { items, next_cursor } = miss else {
        panic!("expected a ListPage response, got {miss:?}");
    };
    assert_eq!(next_cursor, None);
    assert_eq!(items, Vec::new());
}

#[test]
fn should_reject_wildcard_scan_exceeding_the_candidate_ceiling() {
    // Arrange: one more matching lease than the (test-shrunk) ceiling.
    let family = RouteFamily::new(1);
    let sink = new_list_test_sink();
    for i in 0..=LEASE_LIST_MAX_CANDIDATES_PER_SCAN {
        acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/renderers/doc-{i:05}"),
            1,
            "owner",
        );
    }

    // Act
    let response = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        None,
        None,
        1,
    );

    // Assert: a typed, explicit failure — never a silently truncated or
    // partially-filled result.
    let LeaseResponse::Error(message) = response else {
        panic!("expected a bounded Error response, got {response:?}");
    };
    assert!(
        message.contains("too many candidates"),
        "unexpected message: {message}"
    );
    assert!(
        LeaseFamilyRuntime::lease_response_is_failure(&LeaseResponse::Error(message)),
        "a bounded scan-too-large response must count as a failure for metrics"
    );
}

#[test]
fn should_reject_wildcard_scan_exceeding_the_snapshot_byte_ceiling() {
    // Arrange: stay below the candidate ceiling while using long, valid
    // resource segments whose captured inventory exceeds the test byte cap.
    let family = RouteFamily::new(1);
    let sink = new_list_test_sink();
    for i in 0..LEASE_LIST_MAX_CANDIDATES_PER_SCAN {
        acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/renderers/{}-{i}", "x".repeat(2_000)),
            1,
            "owner",
        );
    }

    // Act
    let response = sink.list_for_tests(
        family,
        Route::new("lease://acme/renderers/*"),
        None,
        None,
        1,
    );

    // Assert
    let LeaseResponse::Error(message) = response else {
        panic!("expected a bounded Error response, got {response:?}");
    };
    assert!(
        message.contains("too much inventory"),
        "unexpected message: {message}"
    );
    assert!(sink.config.list_snapshots.lock().is_empty());
}

#[test]
fn should_take_an_atomic_snapshot_immune_to_concurrent_mutation_mid_scan() {
    // Arrange: a scan spanning two pages...
    let family = RouteFamily::new(1);
    let sink = new_list_test_sink();
    let routes = ["a", "b", "c"];
    let mut tokens = std::collections::HashMap::new();
    for route in routes {
        let token = acquire_immediate(
            &sink,
            family,
            &format!("lease://acme/renderers/{route}"),
            1,
            "owner",
        );
        tokens.insert(route, token);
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

    // Act: release one already-snapshotted lease and acquire a brand new
    // one that would also match, both before continuing the scan.
    let released_key = lease_key(family, "lease://acme/renderers/a");
    let scoped_owner = crate::domain::protocol::session_scoped_owner_id(1, "owner");
    let release_response = sink.release_for_bench(&released_key, &scoped_owner, tokens[&"a"]);
    assert!(
        matches!(release_response, LeaseResponse::Released),
        "expected release to succeed, got {release_response:?}"
    );
    acquire_immediate(&sink, family, "lease://acme/renderers/z-new", 1, "owner");

    // Assert: paging the rest of the scan still yields exactly the three
    // routes captured at snapshot time — not the released one dropped, and
    // not the new one added.
    let mut seen = vec![];
    let mut cursor = Some(cursor);
    while let Some(current) = cursor {
        let response = sink.list_for_tests(
            family,
            Route::new("lease://acme/renderers/*"),
            Some(current),
            Some(1),
            1,
        );
        let LeaseResponse::ListPage { items, next_cursor } = response else {
            panic!("expected a ListPage response, got {response:?}");
        };
        seen.extend(
            items
                .into_iter()
                .map(|item| item.route.as_str().to_string()),
        );
        cursor = next_cursor;
    }
    seen.sort();
    assert_eq!(
        seen,
        vec![
            "lease://acme/renderers/b".to_string(),
            "lease://acme/renderers/c".to_string(),
        ],
        "the released 'a' must still appear (captured at snapshot time) and the new 'z-new' must not"
    );
}
