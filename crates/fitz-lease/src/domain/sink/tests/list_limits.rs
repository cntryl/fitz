use super::*;
use crate::domain::protocol::{
    LEASE_LIST_MAX_CANDIDATES_PER_SCAN, LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION,
    LEASE_LIST_MAX_SNAPSHOTS, LEASE_LIST_MAX_SNAPSHOTS_PER_SESSION,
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

#[test]
fn should_suggest_a_larger_page_when_the_unserved_leases_exceed_the_session_limit() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    let resource = "x".repeat(2_000);
    for index in 0..18 {
        hold(
            &sink,
            family,
            &format!("lease://acme/renderers/{resource}-{index}"),
            9,
        );
    }
    let list = |limit| {
        let pattern = Route::new("lease://acme/renderers/*");
        sink.list_for_tests(family, pattern, None, Some(limit), 1)
    };

    // Act
    let small = list(1);
    let larger = list(4);

    // Assert
    let LeaseResponse::Error(message) = small else {
        panic!("the remaining 17 leases exceed the byte limit");
    };
    assert!(message.contains("page size") && message.contains("narrow"));
    let LeaseResponse::ListPage { items, next_cursor } = larger else {
        panic!("the remaining 14 leases fit");
    };
    assert_eq!(items.len(), 4);
    assert!(next_cursor.is_some());
}

#[test]
fn should_keep_other_sessions_scans_when_one_session_starts_many_small_scans() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    hold(&sink, family, "lease://acme/renderers/a", 9);
    hold(&sink, family, "lease://acme/renderers/b", 9);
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
    for _ in 0..LEASE_LIST_MAX_SNAPSHOTS {
        assert!(matches!(scan(1, None), LeaseResponse::ListPage { .. }));
    }
    let continued = scan(2, bystander_cursor);

    // Assert
    assert!(
        matches!(continued, LeaseResponse::ListPage { .. }),
        "another session's scan was evicted: {continued:?}"
    );
}

#[test]
fn should_replace_the_oldest_scan_when_every_snapshot_belongs_to_other_sessions() {
    // Arrange
    let limit = LEASE_LIST_MAX_SNAPSHOTS;
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    hold(&sink, family, "lease://acme/renderers/a", 9);
    hold(&sink, family, "lease://acme/renderers/b", 9);
    let scan = |session_id, cursor| {
        let pattern = Route::new("lease://acme/renderers/*");
        sink.list_for_tests(family, pattern, cursor, Some(1), session_id)
    };
    let cursors: Vec<_> = (0..limit as u64)
        .map(|index| match scan(100 + index, None) {
            LeaseResponse::ListPage { next_cursor, .. } => next_cursor,
            refused => panic!("{refused:?}"),
        })
        .collect();

    // Act
    let newcomer = scan(1, None);
    let retained = sink.config.list_snapshots.lock().len();
    let oldest = scan(100, cursors[0]);
    let second_oldest = scan(101, cursors[1]);

    // Assert
    assert!(matches!(
        newcomer,
        LeaseResponse::ListPage {
            next_cursor: Some(_),
            ..
        }
    ));
    assert_eq!(retained, limit);
    assert_eq!(oldest, LeaseResponse::InvalidListCursor);
    assert!(matches!(second_oldest, LeaseResponse::ListPage { .. }));
}

#[test]
fn should_scan_only_the_named_scope_when_neighbours_exceed_the_scan_limit() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    for index in 0..=LEASE_LIST_MAX_CANDIDATES_PER_SCAN {
        for scope in ["m/a", "m/z", "z/m"] {
            hold(&sink, family, &format!("lease://{scope}/job-{index}"), 1);
        }
    }
    hold(&sink, family, "lease://m/m/doc", 2);
    hold(&sink, family, "lease://n/m/doc", 2);

    // Act
    let counts = ["lease://m/m/*", "lease://n/**"].map(|pattern| {
        match sink.list_for_tests(family, Route::new(pattern), None, None, 2) {
            LeaseResponse::ListPage { items, .. } => Ok(items.len()),
            refused => Err(refused),
        }
    });

    // Assert
    assert_eq!(counts, [Ok(1), Ok(1)]);
}

#[test]
fn should_not_list_an_expired_lease_before_the_sweep_removes_it() {
    // Arrange
    let family = RouteFamily::new(1);
    let route = "lease://acme/locks/expired";
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    hold(&sink, family, route, 1);
    hold(&sink, family, "lease://acme/locks/live", 1);
    assert!(sink.expire_lease_for_tests(&lease_key(family, route)));

    // Act
    let response = sink.list_for_tests(family, Route::new("lease://acme/**"), None, None, 2);

    // Assert
    let LeaseResponse::ListPage { items, .. } = response else {
        panic!("{response:?}")
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].route.as_str(), "lease://acme/locks/live");
}

#[test]
fn should_let_a_session_run_two_scans_while_another_hoards_snapshots() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    hold(&sink, family, "lease://acme/renderers/a", 9);
    hold(&sink, family, "lease://acme/renderers/b", 9);
    let scan = |session_id, cursor| {
        let pattern = Route::new("lease://acme/renderers/*");
        sink.list_for_tests(family, pattern, cursor, Some(1), session_id)
    };
    for _ in 0..LEASE_LIST_MAX_SNAPSHOTS {
        let _ = scan(1, None);
    }

    // Act
    let LeaseResponse::ListPage {
        next_cursor: first, ..
    } = scan(2, None)
    else {
        panic!("first scan")
    };
    let _second = scan(2, None);
    let continued = scan(2, first);

    // Assert
    assert!(
        matches!(continued, LeaseResponse::ListPage { .. }),
        "{continued:?}"
    );
}

#[test]
fn should_drop_a_sessions_least_recent_scan_only_when_past_its_share() {
    // Arrange
    let share = LEASE_LIST_MAX_SNAPSHOTS_PER_SESSION;
    let family = RouteFamily::new(1);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    for resource in ["a", "b", "c"] {
        hold(
            &sink,
            family,
            &format!("lease://acme/renderers/{resource}"),
            9,
        );
    }
    let next_page = |cursor| {
        let pattern = Route::new("lease://acme/renderers/*");
        match sink.list_for_tests(family, pattern, cursor, Some(1), 1) {
            LeaseResponse::ListPage { next_cursor, .. } => Ok(next_cursor),
            refused => Err(refused),
        }
    };

    // Act
    let started: Vec<_> = (0..share)
        .map(|_| next_page(None).expect("scan within the share"))
        .collect();
    let still_paging = next_page(started[0]).expect("every scan is kept within the share");
    let one_more = next_page(None);
    let retained = sink.config.list_snapshots.lock().len();

    // Assert
    assert!(matches!(one_more, Ok(Some(_))));
    assert_eq!(retained, share);
    assert_eq!(next_page(started[1]), Err(LeaseResponse::InvalidListCursor));
    assert!(matches!(next_page(started[2]), Ok(Some(_))));
    assert_eq!(next_page(still_paging), Ok(None));
}
