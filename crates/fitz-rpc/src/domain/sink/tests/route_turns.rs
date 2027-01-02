//! The order in which routes with waiting calls get a busy worker, and what
//! finding the next one costs.

use super::*;

const WORKER: u64 = 1;
const UNRELATED: u64 = 2;
const CALLER: u64 = 3;
const IMPATIENT: u64 = 4;
const PATTERN: &str = "rpc://acme/work/**";
const ROUTES: [&str; 3] = [
    "rpc://acme/work/orders/create",
    "rpc://acme/work/invoices/send",
    "rpc://acme/work/reports/build",
];
const BLOCKER: &str = "rpc://acme/work/control/block";
const OTHER_ROUTE: &str = "rpc://acme/other/task/run";
const LONG: Duration = Duration::from_secs(600);

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

fn subscribe(state: &mut RpcState, session_id: u64, pattern: &str) -> RouteAddress {
    let addr = RouteAddress::new(family(), Route::new(pattern));
    let inbox = session_inbox_address(family(), session_id);
    state.register_registration(RpcWorker::new(addr.clone(), inbox, session_id, 1));
    addr
}

fn call_from(state: &mut RpcState, session_id: u64, route: &str, timeout: Duration) -> uuid::Uuid {
    let id = uuid::Uuid::new_v4();
    let body = bytes::Bytes::from_static(b"request");
    state.dispatch_or_queue_request_with_global_count(
        crate::domain::RpcRequest::new(family(), id, Route::new(route), body),
        session_id,
        session_inbox_address(family(), session_id),
        timeout,
        1_000,
        10_000,
        None,
    );
    id
}

fn call(state: &mut RpcState, route: &str) -> uuid::Uuid {
    call_from(state, CALLER, route, LONG)
}

fn call_on_routes(state: &mut RpcState, routes: usize) {
    for index in 0..routes {
        call(state, &format!("rpc://acme/work/item/{index}"));
    }
}

/// Ends a running call and returns the waiting ones that start then.
fn finish(state: &mut RpcState, running: &uuid::Uuid) -> Vec<RpcQueuedDispatch> {
    state
        .remove_pending_request_for_family(family(), running)
        .expect("a running call");
    std::iter::from_fn(|| state.next_ready_dispatch_for_family(family())).collect()
}

type Event = (&'static str, fn(&mut RpcState));

/// What can happen between two calls without changing whose turn it is.
const EVENTS: [Event; 6] = [
    ("nothing", |_| {}),
    ("a waiting call is cancelled", |state| {
        let id = call_from(state, IMPATIENT, ROUTES[0], LONG);
        let grace = Duration::from_secs(5);
        state.cancel_request_for_caller(family(), &id, IMPATIENT, Instant::now(), grace);
    }),
    ("a waiting call times out", |state| {
        call_from(state, IMPATIENT, ROUTES[0], Duration::from_secs(60));
        state.expire_timed_out(Instant::now() + Duration::from_secs(61));
    }),
    ("the caller of a waiting call disconnects", |state| {
        call_from(state, IMPATIENT, ROUTES[0], LONG);
        state.cleanup_session(IMPATIENT);
    }),
    ("an unrelated worker unsubscribes", |state| {
        let addr = subscribe(state, UNRELATED, OTHER_ROUTE);
        state.unregister_registration(&addr, UNRELATED);
    }),
    ("an unrelated worker disconnects", |state| {
        subscribe(state, UNRELATED, OTHER_ROUTE);
        state.cleanup_session(UNRELATED);
    }),
];

#[test]
fn should_serve_waiting_routes_in_turn_whatever_else_happens() {
    for (name, event) in EVENTS {
        // Arrange
        let mut state = RpcState::new();
        subscribe(&mut state, WORKER, PATTERN);
        let mut running = call(&mut state, BLOCKER);
        for route in ROUTES.repeat(6) {
            call(&mut state, route);
        }

        // Act
        let mut served = Vec::new();
        for _ in 0..15 {
            event(&mut state);
            for started in finish(&mut state, &running) {
                running = started.request.correlation_id;
                served.push(started.request.route.as_str().to_owned());
            }
        }

        // Assert
        assert_eq!(served, ROUTES.repeat(5), "{name}");
    }
}

/// Workers looked at when one of `workers` busy ones ends a call while calls
/// wait on `routes` routes.
fn checks_per_finished_call(routes: usize, workers: u64) -> usize {
    let mut state = RpcState::new();
    for worker in 0..workers {
        subscribe(&mut state, 100 + worker, PATTERN);
    }
    let running: Vec<_> = (0..workers).map(|_| call(&mut state, BLOCKER)).collect();
    call_on_routes(&mut state, routes);
    WORKER_CHECKS.set(0);
    let started = finish(&mut state, &running[0]);
    assert_eq!(started.len(), 1);
    WORKER_CHECKS.get()
}

#[test]
fn should_not_look_at_more_workers_as_more_routes_wait() {
    for workers in [1, 20, 100] {
        // Arrange
        let few = checks_per_finished_call(10, workers);

        // Act
        let many = checks_per_finished_call(2_000, workers);

        // Assert
        println!("{workers} workers: {few} checks for 10 routes, {many} for 2,000");
        assert_eq!(few, many, "{workers} workers");
    }
}

#[test]
fn should_not_search_the_waiting_routes_for_a_worker_of_another_route() {
    // Arrange
    let mut state = RpcState::new();
    subscribe(&mut state, WORKER, PATTERN);
    subscribe(&mut state, UNRELATED, OTHER_ROUTE);
    call(&mut state, BLOCKER);
    call_on_routes(&mut state, 1_000);
    let running = call(&mut state, OTHER_ROUTE);
    WORKER_CHECKS.set(0);

    // Act
    let started = finish(&mut state, &running);

    // Assert
    assert!(started.is_empty());
    assert!(WORKER_CHECKS.get() <= 2, "{}", WORKER_CHECKS.get());
}

#[test]
fn should_give_each_freed_worker_the_first_route_that_it_serves() {
    // Arrange
    let mut state = RpcState::new();
    subscribe(&mut state, WORKER, PATTERN);
    let wide = call(&mut state, ROUTES[0]);
    subscribe(&mut state, UNRELATED, ROUTES[2]);
    let narrow = call(&mut state, ROUTES[2]);
    for route in ROUTES {
        call(&mut state, route);
    }

    // Act
    let by_narrow = finish(&mut state, &narrow);
    let by_wide = finish(&mut state, &wide);

    // Assert
    let started: Vec<_> = by_narrow
        .iter()
        .chain(&by_wide)
        .map(|call| (call.registration.session_id, call.request.route.as_str()))
        .collect();
    assert_eq!(started, [(UNRELATED, ROUTES[2]), (WORKER, ROUTES[0])]);
}
