use super::super::{RpcRequestDispatch, RpcRequestRejection, RpcState, ROUTE_CHECKS};
use super::*;
use proptest::prelude::*;

fn worker(route: &str, session_id: u64) -> RpcWorker {
    let family = RouteFamily::new(1);
    RpcWorker::new(
        RouteAddress::new(family, Route::new(route)),
        RouteAddress::new(family, Route::new(format!("inbox://session/{session_id}"))),
        session_id,
        1,
    )
}

fn insert(table: &mut RegistrationTable, route: &str, session_id: u64) -> RpcWorkerKey {
    let worker = worker(route, session_id);
    let key = RpcWorkerKey::from_parts(&worker.addr, session_id);
    table.insert(key.clone(), worker);
    key
}

fn call(state: &mut RpcState, id: uuid::Uuid, route: &str) -> RpcRequestDispatch {
    let family = RouteFamily::new(1);
    state.dispatch_or_queue_request_with_global_count(
        crate::domain::protocol::RpcRequest::new(
            family,
            id,
            Route::new(route),
            bytes::Bytes::new(),
        ),
        101,
        RouteAddress::new(family, Route::new("inbox://session/101")),
        std::time::Duration::from_secs(30),
        8,
        32,
        None,
    )
}

/// Registrations compared with a route during calls made one after the other
/// while `others` exact and `others` wildcard registrations serve other routes.
fn route_checks_during_calls(others: u64) -> usize {
    let mut state = RpcState::new();
    state.register_registration(worker("rpc://bench/system/target/run", 1));
    state.register_registration(worker("rpc://bench/system/*/run", 2));
    for index in 0..others {
        let exact = format!("rpc://bench/system/other-{index}/stop");
        let wildcard = format!("rpc://bench/area-{index}/*/run");
        state.register_registration(worker(&exact, 100 + index));
        state.register_registration(worker(&wildcard, 100 + index));
    }
    let before = ROUTE_CHECKS.get();
    for _ in 0..10 {
        let id = uuid::Uuid::new_v4();
        let served = call(&mut state, id, "rpc://bench/system/target/run");
        assert!(matches!(served, RpcRequestDispatch::Immediate { .. }));
        assert!(state
            .remove_pending_request_for_family(RouteFamily::new(1), &id)
            .is_some());
        let unserved = call(&mut state, id, "rpc://bench/system/nobody/here");
        assert!(matches!(
            unserved,
            RpcRequestDispatch::Rejected {
                reason: RpcRequestRejection::NoWorkers,
                ..
            }
        ));
    }
    ROUTE_CHECKS.get() - before
}

#[test]
fn should_not_check_more_registrations_as_unrelated_workers_register() {
    // Arrange
    let alone = route_checks_during_calls(0);

    // Act
    let crowded = route_checks_during_calls(500);

    // Assert
    assert_eq!(crowded, alone);
}

#[test]
fn should_list_matching_registrations_in_registration_order() {
    // Arrange
    let mut table = RegistrationTable::new();
    insert(&mut table, "rpc://bench/system/**", 1);
    insert(&mut table, "rpc://bench/system/orders/create", 2);
    insert(&mut table, "rpc://bench/*/orders/create", 3);
    let removed = insert(&mut table, "rpc://bench/system/orders/create", 4);
    insert(&mut table, "rpc://bench/system/orders/create", 5);
    table.remove_by_key(&removed);

    // Act
    let matched = table.matching_ids(
        RouteFamily::new(1),
        &Route::new("rpc://bench/system/orders/create"),
    );

    // Assert
    assert_eq!(matched, [1, 2, 3, 5]);
}

fn segment() -> impl Strategy<Value = &'static str> {
    prop_oneof![Just("a"), Just("b"), Just("*")]
}

fn pattern() -> impl Strategy<Value = String> {
    prop_oneof![
        [segment(), segment(), segment(), segment()]
            .prop_map(|segments| format!("rpc://{}", segments.join("/"))),
        (segment(), segment()).prop_map(|(first, last)| format!("rpc://{first}/**/{last}")),
        segment().prop_map(|first| format!("rpc://{first}/**")),
    ]
}

proptest! {
    #[test]
    fn should_find_the_same_workers_as_checking_every_registration(
        changes in prop::collection::vec((pattern(), 1_u64..4, any::<bool>()), 1..40),
        call in prop::collection::vec(prop_oneof![Just("a"), Just("b")], 4),
    ) {
        // Arrange
        let family = RouteFamily::new(1);
        let route = Route::new(format!("rpc://{}", call.join("/")));
        let mut table = RegistrationTable::new();
        for (pattern, session_id, register) in changes {
            let key = RpcWorkerKey::from_parts(
                &RouteAddress::new(family, Route::new(&pattern)),
                session_id,
            );
            table.remove_by_key(&key);
            if register {
                insert(&mut table, &pattern, session_id);
            }
        }
        let checked_one_by_one: Vec<_> = table
            .values()
            .filter(|registration| registration.matches(family, &route))
            .map(|registration| registration.registration_id)
            .collect();

        // Act
        let matched = table.matching_ids(family, &route);

        // Assert
        prop_assert_eq!(matched, checked_one_by_one);
    }
}

#[test]
fn should_count_refusals_as_one_run_only_while_calls_keep_coming() {
    // Arrange
    let limit = std::time::Duration::from_secs(30);
    let start = std::time::Instant::now();
    let refusals = |seconds: &[u64]| {
        let mut table = RegistrationTable::new();
        seconds
            .iter()
            .map(|at| table.record_refusal(7, start + std::time::Duration::from_secs(*at), limit))
            .collect::<Vec<_>>()
    };

    // Act
    let steady = refusals(&[0, 20, 29, 30]);
    let interrupted = refusals(&[0, 20, 51, 80, 81]);

    // Assert
    assert_eq!(steady, [false, false, false, true]);
    assert_eq!(interrupted, [false, false, false, false, true]);
}
