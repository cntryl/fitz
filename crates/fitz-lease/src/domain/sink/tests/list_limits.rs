use super::*;
use crate::domain::protocol::{
    LEASE_LIST_MAX_CANDIDATES_PER_SCAN, LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION,
};

#[test]
fn should_list_a_narrow_selector_when_unrelated_leases_exceed_the_scan_limit() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    for index in 0..=LEASE_LIST_MAX_CANDIDATES_PER_SCAN {
        hold(&sink, family, &format!("lease://busy/jobs/job-{index}"), 1);
    }
    hold(&sink, family, "lease://quiet/renderers/doc", 2);

    // Act
    let pattern = Route::new("lease://quiet/renderers/*");
    let response = sink.list_for_tests(family, pattern, None, None, 2);

    // Assert
    let LeaseResponse::ListPage { items, .. } = response else {
        panic!("one matching lease must be listed, got {response:?}")
    };
    assert_eq!(items.len(), 1);
}

#[test]
fn should_list_every_match_when_selector_has_literal_leading_segments() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    for route in ["a/b/c", "a/b/d", "a/b-c/c", "a-b/b/c", "b/b/c"] {
        hold(&sink, family, &format!("lease://{route}"), 1);
    }
    hold(&sink, RouteFamily::new(2), "lease://a/b/other-family", 1);
    let list = |pattern: &str| {
        let response = sink.list_for_tests(family, Route::new(pattern), None, None, 2);
        let LeaseResponse::ListPage { items, .. } = response else {
            panic!("{pattern}: {response:?}")
        };
        let routes = items.iter().map(|item| item.route.as_str().to_string());
        routes.collect::<Vec<_>>()
    };

    // Act
    let by_area = list("lease://a/b/*");
    let by_realm = list("lease://a/**");
    let by_resource = list("lease://a/*/c");
    let by_any_realm = list("lease://*/b/c");

    // Assert
    assert_eq!(by_area, ["lease://a/b/c", "lease://a/b/d"]);
    assert_eq!(
        by_realm,
        ["lease://a/b/c", "lease://a/b/d", "lease://a/b-c/c"]
    );
    assert_eq!(by_resource, ["lease://a/b/c", "lease://a/b-c/c"]);
    assert_eq!(
        by_any_realm,
        ["lease://a/b/c", "lease://a-b/b/c", "lease://b/b/c"]
    );
}

#[test]
fn should_keep_other_sessions_scans_when_one_session_exceeds_its_own_budget() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    for index in 0..12 {
        let resource = "x".repeat(2_000);
        hold(
            &sink,
            family,
            &format!("lease://acme/renderers/{resource}-{index}"),
            9,
        );
    }
    let scan = |session_id, cursor| {
        let pattern = Route::new("lease://acme/renderers/*");
        sink.list_for_tests(family, pattern, cursor, Some(1), session_id)
    };
    let LeaseResponse::ListPage {
        next_cursor: bystander_cursor @ Some(_),
        ..
    } = scan(2, None)
    else {
        panic!("bystander scan")
    };

    // Act
    for _ in 0..2 {
        assert!(matches!(scan(1, None), LeaseResponse::ListPage { .. }));
    }
    let continued = scan(2, bystander_cursor);

    // Assert
    let snapshots = sink.config.list_snapshots.lock();
    let greedy_bytes: usize = snapshots
        .values()
        .filter(|snapshot| snapshot.session_id == 1)
        .map(|snapshot| snapshot.retained_bytes)
        .sum();
    assert!(greedy_bytes <= LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION);
    assert!(
        matches!(continued, LeaseResponse::ListPage { .. }),
        "another session's scan was evicted: {continued:?}"
    );
}
