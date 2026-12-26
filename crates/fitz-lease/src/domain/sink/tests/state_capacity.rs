use super::*;
use crate::domain::sink::model::{LEASE_MAX_HELD_KEYS, LEASE_MAX_PENDING_ACQUIRES};

fn acquire_request(
    family: RouteFamily,
    route: &str,
    session_id: u64,
    wait_seconds: u32,
) -> LeaseAcquireRequest {
    let route_address = RouteAddress::new(family, Route::new(route));
    LeaseAcquireRequest {
        key: lease_key(family, route),
        owner_session_id: session_id,
        owner_id: format!("session-{session_id}-owner"),
        ttl_secs: 300,
        wait_seconds,
        reply_source: route_address,
        reply_destination: Some(RouteAddress::new(
            family,
            Route::new(format!("inbox://session/{session_id}")),
        )),
        channel: ClientChannel::Lease,
        route_family: family,
        correlation: None,
    }
}

fn two_family_sink(first: RouteFamily, second: RouteFamily) -> LeaseDomain {
    LeaseDomain::new_with_families(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
        &[first, second],
    )
}

fn fill_held_key_capacity(
    sink: &LeaseDomain,
    first_family: RouteFamily,
    second_family: RouteFamily,
) -> (LeaseKey, u64) {
    let mut first_key = None;
    let mut first_token = None;
    for index in 0..LEASE_MAX_HELD_KEYS {
        let family = if index % 2 == 0 {
            first_family
        } else {
            second_family
        };
        let session_id = family.as_u64() + 10;
        let route = format!("lease://acme/locks/held-{index}");
        let acquired = sink.acquire_for_tests(acquire_request(family, &route, session_id, 0));
        let LeaseResponse::Acquired { fencing_token } = acquired else {
            panic!("lease key {index} should fit under the broker-wide limit");
        };
        if index == 0 {
            first_key = Some(lease_key(family, &route));
            first_token = Some(fencing_token);
        }
    }
    (
        first_key.expect("first lease key"),
        first_token.expect("first lease token"),
    )
}

fn fill_pending_acquire_capacity(
    sink: &LeaseDomain,
    first_family: RouteFamily,
    second_family: RouteFamily,
) -> (&'static str, &'static str) {
    let first_route = "lease://acme/locks/first-wait-queue";
    let second_route = "lease://acme/locks/second-wait-queue";
    assert!(matches!(
        sink.acquire_for_tests(acquire_request(first_family, first_route, 1, 0)),
        LeaseResponse::Acquired { .. }
    ));
    assert!(matches!(
        sink.acquire_for_tests(acquire_request(second_family, second_route, 2, 0)),
        LeaseResponse::Acquired { .. }
    ));
    for index in 0..LEASE_MAX_PENDING_ACQUIRES {
        let (family, route) = if index % 2 == 0 {
            (first_family, first_route)
        } else {
            (second_family, second_route)
        };
        assert!(matches!(
            sink.acquire_for_tests(acquire_request(family, route, 100 + index as u64, 30)),
            LeaseResponse::Queued { .. }
        ));
    }
    (first_route, second_route)
}

#[test]
fn should_enforce_held_key_limit_across_route_families() {
    // Arrange
    let first_family = RouteFamily::new(1);
    let second_family = RouteFamily::new(2);
    let sink = two_family_sink(first_family, second_family);
    fill_held_key_capacity(&sink, first_family, second_family);

    // Act
    let overflow = sink.acquire_for_tests(acquire_request(
        second_family,
        "lease://acme/locks/over-capacity",
        12,
        0,
    ));

    // Assert
    assert_eq!(overflow, LeaseResponse::Busy);
}

#[test]
fn should_return_held_key_capacity_after_release() {
    // Arrange
    let first_family = RouteFamily::new(1);
    let second_family = RouteFamily::new(2);
    let sink = two_family_sink(first_family, second_family);
    let (key, token) = fill_held_key_capacity(&sink, first_family, second_family);

    // Act
    let released = sink.release_for_bench(&key, "session-11-owner", token);
    let replacement = sink.acquire_for_tests(acquire_request(
        second_family,
        "lease://acme/locks/replacement",
        13,
        0,
    ));

    // Assert
    assert_eq!(released, LeaseResponse::Released);
    assert!(matches!(replacement, LeaseResponse::Acquired { .. }));
}

#[test]
fn should_return_held_key_capacity_after_session_cleanup() {
    // Arrange
    let first_family = RouteFamily::new(1);
    let second_family = RouteFamily::new(2);
    let sink = two_family_sink(first_family, second_family);
    fill_held_key_capacity(&sink, first_family, second_family);

    // Act
    sink.cleanup_session(first_family.as_u64() + 10)
        .expect("clean first-family holder session");
    sink.cleanup_session(second_family.as_u64() + 10)
        .expect("clean second-family holder session");
    let replacement = sink.acquire_for_tests(acquire_request(
        second_family,
        "lease://acme/locks/after-cleanup",
        12,
        0,
    ));

    // Assert
    assert!(matches!(replacement, LeaseResponse::Acquired { .. }));
}

#[test]
fn should_enforce_pending_acquire_limit_across_route_families() {
    // Arrange
    let first_family = RouteFamily::new(1);
    let second_family = RouteFamily::new(2);
    let sink = two_family_sink(first_family, second_family);
    let (first_route, _) = fill_pending_acquire_capacity(&sink, first_family, second_family);

    // Act
    let overflow = sink.acquire_for_tests(acquire_request(first_family, first_route, 10_000, 30));

    // Assert
    assert_eq!(overflow, LeaseResponse::Busy);
}

#[test]
fn should_return_pending_acquire_capacity_after_disconnect() {
    // Arrange
    let first_family = RouteFamily::new(1);
    let second_family = RouteFamily::new(2);
    let sink = two_family_sink(first_family, second_family);
    let (first_route, _) = fill_pending_acquire_capacity(&sink, first_family, second_family);

    // Act
    sink.cleanup_session(100).expect("clean queued session");
    let replacement =
        sink.acquire_for_tests(acquire_request(first_family, first_route, 10_001, 30));

    // Assert
    assert!(matches!(replacement, LeaseResponse::Queued { .. }));
}

#[test]
fn should_return_pending_acquire_capacity_after_timeout() {
    // Arrange
    let first_family = RouteFamily::new(1);
    let second_family = RouteFamily::new(2);
    let sink = two_family_sink(first_family, second_family);
    let (first_route, _) = fill_pending_acquire_capacity(&sink, first_family, second_family);
    let first_key = lease_key(first_family, first_route);
    sink.backdate_for_tests(
        &first_key,
        Duration::from_secs(1),
        &[Duration::from_secs(2); LEASE_MAX_PENDING_ACQUIRES / 2],
    );

    // Act
    sink.sweep_expired_state();
    let timed_out = sink.pending_waiter_count_for_tests(&first_key);
    let holder = sink.acquire_for_tests(acquire_request(first_family, first_route, 500, 0));
    let replacements = (0..LEASE_MAX_PENDING_ACQUIRES / 2)
        .map(|index| {
            sink.acquire_for_tests(acquire_request(
                first_family,
                first_route,
                20_000 + index as u64,
                30,
            ))
        })
        .collect::<Vec<_>>();
    let overflow = sink.acquire_for_tests(acquire_request(first_family, first_route, 30_000, 30));

    // Assert
    assert_eq!(timed_out, 0);
    assert!(matches!(holder, LeaseResponse::Acquired { .. }));
    assert!(replacements
        .iter()
        .all(|response| matches!(response, LeaseResponse::Queued { .. })));
    assert_eq!(overflow, LeaseResponse::Busy);
}

#[test]
fn should_return_failed_family_capacity_to_a_healthy_family() {
    // Arrange
    let failed_family = RouteFamily::new(1);
    let healthy_family = RouteFamily::new(2);
    let sink = two_family_sink(failed_family, healthy_family);
    for index in 0..LEASE_MAX_HELD_KEYS {
        let route = format!("lease://acme/locks/failed-{index}");
        assert!(matches!(
            sink.acquire_for_tests(acquire_request(failed_family, &route, 7, 0)),
            LeaseResponse::Acquired { .. }
        ));
    }
    for index in 0..LEASE_MAX_PENDING_ACQUIRES {
        assert!(matches!(
            sink.acquire_for_tests(acquire_request(
                failed_family,
                "lease://acme/locks/failed-0",
                100 + index as u64,
                30,
            )),
            LeaseResponse::Queued { .. }
        ));
    }

    // Act
    sink.panic_family_for_tests(failed_family);
    let deadline = Instant::now() + Duration::from_secs(1);
    while sink.is_family_running(failed_family) && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let healthy = sink.acquire_for_tests(acquire_request(
        healthy_family,
        "lease://acme/locks/after-family-failure",
        8,
        0,
    ));
    let healthy_waiters = (0..LEASE_MAX_PENDING_ACQUIRES)
        .map(|index| {
            sink.acquire_for_tests(acquire_request(
                healthy_family,
                "lease://acme/locks/after-family-failure",
                200 + index as u64,
                30,
            ))
        })
        .collect::<Vec<_>>();

    // Assert
    assert!(!sink.is_family_running(failed_family));
    assert!(matches!(healthy, LeaseResponse::Acquired { .. }));
    assert!(healthy_waiters
        .iter()
        .all(|response| matches!(response, LeaseResponse::Queued { .. })));
}
