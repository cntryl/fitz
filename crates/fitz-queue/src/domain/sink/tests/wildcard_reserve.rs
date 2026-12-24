//! A wildcard RESERVE looks at queues with ready messages, in memory or only
//! stored, and at no others.

use super::actor_delivery::decode_routed_reserve_response;
use super::client_bench::*;
use super::*;
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::QueueActor;

/// Enqueue one message and take it again, so that only the name is left.
fn use_and_drain(bench: &Bench, client: &Client, route: &str) {
    bench.call(client, ENQUEUE, encode_queue_send(route, b"x"));
    let leased = bench.call(client, RESERVE, encode_queue_reserve(route, 30, 1));
    let (id, token) = receive_response_first_message(&leased);
    bench.call(client, COMPLETE, encode_queue_ack(route, id, token));
}

fn reserved_routes(reply: &FrameContext) -> Vec<String> {
    decode_routed_reserve_response(reply)
        .into_iter()
        .map(|(route, _)| route)
        .collect()
}

#[test]
fn should_reserve_with_a_wildcard_after_thousands_of_names_were_drained() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    for index in 0..4_097 {
        use_and_drain(&bench, &client, &format!("queue://acme/jobs/q{index}"));
    }
    bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"work"));

    // Act
    let reply = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 30, 1));

    // Assert
    assert_eq!(reserved_routes(&reply), [ROUTE]);
}

#[test]
fn should_forget_a_drained_queue_that_only_wildcard_reserves_visit() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    use_and_drain(&bench, &client, ROUTE);
    bench.sweep(1);
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);

    // Act
    bench.call(&client, RESERVE, encode_queue_reserve(ANY, 30, 1));
    bench.sweep(1);

    // Assert
    assert_eq!(bench.sink.known_queue_count_for_tests(), 0);
}

#[test]
fn should_reserve_from_every_stored_queue_after_a_restart() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    let producer = before.client(2);
    let mut expected: Vec<_> = (0..100)
        .map(|index| format!("queue://acme/jobs/q{index}"))
        .collect();
    for route in &expected {
        before.call(&producer, ENQUEUE, encode_queue_send(route, b"work"));
    }
    drop(before);
    let restarted = Bench::on(store);
    let worker = restarted.client(3);

    // Act
    let reply = restarted.call(&worker, RESERVE, encode_queue_reserve(ANY, 30, 200));

    // Assert
    let mut routes = reserved_routes(&reply);
    routes.sort();
    expected.sort();
    assert_eq!(routes, expected);
}

#[test]
fn should_reserve_a_message_that_came_due_in_a_queue_the_sweep_has_not_visited() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.call(
        &client,
        ENQUEUE,
        encode_queue_send_with_delay(ROUTE, b"later", 1),
    );
    bench.sweep(1);
    std::thread::sleep(Duration::from_millis(1_050));

    // Act
    let reply = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 30, 1));

    // Assert
    assert_eq!(reserved_routes(&reply), [ROUTE]);
}

#[test]
fn should_take_turns_between_ready_queues_across_wildcard_reserves() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let routes = ["a", "b", "c"].map(|name| format!("queue://acme/jobs/{name}"));
    for route in &routes {
        for _ in 0..2 {
            bench.call(&client, ENQUEUE, encode_queue_send(route, b"x"));
        }
    }

    // Act
    let served: Vec<_> = (0..6)
        .flat_map(|_| {
            let reply = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 30, 1));
            reserved_routes(&reply)
        })
        .collect();

    // Assert
    assert_eq!(served, [routes.clone(), routes].concat());
}

/// Time of one ENQUEUE while 16 workers wait on a wildcard over `queues` queues.
fn enqueue_time(queues: usize) -> Duration {
    let bench = Bench::new();
    let client = bench.client(2);
    for index in 0..queues {
        let route = format!("queue://acme/jobs/q{index}");
        bench.call(&client, ENQUEUE, encode_queue_send(&route, b"x"));
        bench.call(&client, RESERVE, encode_queue_reserve(&route, 300, 1));
    }
    let waiter = bench.client(3);
    (0..9)
        .map(|_| {
            // One waiter is served each time, so the first round adds all.
            while bench.sink.inspect_family_for_tests(bench.family, |state| {
                state.reservation_book.pending_count()
            }) < 16
            {
                bench.send(
                    &waiter,
                    RESERVE,
                    encode_queue_reserve_wait(ANY, 300, 1, 300),
                );
            }
            let started = Instant::now();
            bench.call(
                &client,
                ENQUEUE,
                encode_queue_send("queue://acme/jobs/q0", b"x"),
            );
            // Ends after the waiting workers are served.
            bench.sink.inspect_family_for_tests(bench.family, |_| ());
            started.elapsed()
        })
        .min()
        .expect("measured")
}

/// Allowed growth: 8 times slower with 40 times as many queues.
#[test]
fn should_wake_wildcard_reserves_without_visiting_every_matching_queue() {
    // Arrange
    let few = enqueue_time(100);
    let many = enqueue_time(4_000);

    // Act
    let ratio = many.as_secs_f64() / few.as_secs_f64();

    // Assert
    assert!(
        ratio < 8.0,
        "100: {few:?}, 4,000: {many:?}, ratio {ratio:.0}"
    );
}

/// Fill 200 queues with messages that have expired. The queues still look ready
/// until they are visited, and come before any queue that gets a message later.
fn fill_queues_with_expired_messages(bench: &Bench) {
    let expired: Vec<_> = (0..200)
        .map(|index| bench.key(&format!("queue://acme/jobs/q{index}")))
        .collect();
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let clock = crate::testkit::clock::MockClock::new();
            for key in expired {
                let mut actor = crate::domain::QueueActor::with_clock(
                    key.family,
                    key.clone(),
                    state.store.clone(),
                    Box::new(clock.clone()),
                    None,
                    state.dedup_store.clone(),
                );
                actor.handle_send_with_ttl(Bytes::new(), None, std::num::NonZeroU32::new(1));
                state.actor_registry.insert_for_tests(&key, actor);
            }
            state.settle_arrivals(Instant::now());
            clock.advance(Duration::from_secs(3_601));
        });
}

#[test]
fn should_reach_a_live_message_behind_many_queues_that_only_hold_expired_ones() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    fill_queues_with_expired_messages(&bench);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"live"));

    // Act
    bench.send(&worker, RESERVE, encode_queue_reserve_wait(ANY, 30, 1, 30));
    bench.sweep(6);

    // Assert
    let replies = worker.frames();
    assert_eq!(replies.len(), 1);
    assert_eq!(reserved_routes(&replies[0]), [ROUTE]);
}

/// Workers stop at an empty answer until the next NOTIFY, so it must be true.
#[test]
fn should_not_answer_empty_before_every_queue_was_tried_given_a_reserve_without_a_wait() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    fill_queues_with_expired_messages(&bench);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"live"));

    // Act
    bench.send(&worker, RESERVE, encode_queue_reserve(ANY, 30, 1));
    bench.sweep(6);

    // Assert
    let replies = worker.frames();
    assert_eq!(replies.len(), 1);
    assert_eq!(reserved_routes(&replies[0]), [ROUTE]);
}

#[test]
fn should_answer_a_reserve_without_a_wait_once_every_queue_was_tried() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    fill_queues_with_expired_messages(&bench);

    // Act
    bench.send(&worker, RESERVE, encode_queue_reserve(ANY, 30, 1));
    bench.sweep(6);

    // Assert
    let replies = worker.frames();
    assert_eq!(replies.len(), 1);
    assert_eq!(reserved_routes(&replies[0]), Vec::<String>::new());
}

#[test]
fn should_answer_busy_when_time_runs_out_before_every_queue_was_tried() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    fill_queues_with_expired_messages(&bench);
    bench.send(&worker, RESERVE, encode_queue_reserve(ANY, 30, 1));

    // Act
    bench
        .sink
        .sweep_runtime_state_at(Instant::now() + Duration::from_mins(1));

    // Assert
    let replies = worker.frames();
    assert_eq!(replies.len(), 1);
    assert_eq!(error_code(&replies[0]), 4005);
}

const FRAME_LIMIT: usize = 2_000;

/// Three queues get a new small message whenever one is taken. A fourth holds
/// one message of `large_body` bytes. Returns what each of `rounds` RESERVE
/// requests for up to three messages got.
fn served_beside_busy_queues(large_body: usize, rounds: usize) -> Vec<Vec<String>> {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    let producer = before.client(2);
    let enqueue = |bench: &Bench, producer: &Client, route: &str, bytes: usize| {
        bench.call(producer, ENQUEUE, encode_queue_send(route, &vec![7; bytes]));
    };
    for (route, bytes) in [
        ("queue://acme/jobs/a", 400),
        ("queue://acme/jobs/b", 400),
        (ROUTE, large_body),
        ("queue://acme/jobs/c", 400),
    ] {
        enqueue(&before, &producer, route, bytes);
        std::thread::sleep(Duration::from_millis(2));
    }
    drop(before);
    let bench = Bench::with_message_limit(store, FRAME_LIMIT);
    let client = bench.client(3);
    (0..rounds)
        .map(|_| {
            let reply = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 300, 3));
            let routes = reserved_routes(&reply);
            for route in routes.iter().filter(|route| *route != ROUTE) {
                enqueue(&bench, &client, route, 400);
            }
            routes
        })
        .collect()
}

#[test]
fn should_serve_a_message_that_only_fits_an_answer_alone_while_other_queues_stay_busy() {
    // Arrange
    let large_body = 1_700;

    // Act
    let served = served_beside_busy_queues(large_body, 4);

    // Assert
    assert!(
        served.iter().flatten().any(|route| route == ROUTE),
        "{served:?}"
    );
}

#[test]
fn should_serve_busy_queues_in_turn_when_a_message_fits_no_wildcard_answer() {
    // Arrange
    let overhead = crate::wire::wire2::header::HEADER_LEN
        + crate::domain::protocol::RECEIVED_RESPONSE_HEADER_BYTES
        + crate::domain::protocol::RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES;
    let fits_an_exact_answer = FRAME_LIMIT - overhead;

    // Act
    let served = served_beside_busy_queues(fits_an_exact_answer, 12);

    // Assert
    let mut times = std::collections::BTreeMap::<&str, usize>::new();
    for route in served.iter().flatten() {
        *times.entry(route).or_default() += 1;
    }
    assert!(served.iter().all(|routes| !routes.is_empty()), "{served:?}");
    assert_eq!(times.len(), 3, "{times:?}");
    assert!(times.values().all(|count| *count >= 8), "{times:?}");
}

#[test]
fn should_find_a_message_that_came_due_since_the_last_sweep() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let request = encode_queue_send_with_delay(ROUTE, b"delayed", 1);
    bench.call(&client, ENQUEUE, request);
    std::thread::sleep(Duration::from_millis(1_100));
    bench.sink.inspect_family_for_tests(bench.family, |state| {
        // The next sweep is not due yet.
        state.maintenance_clock.idle_sweep_due(Instant::now());
    });

    // Act
    let answer = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 300, 1));

    // Assert
    assert_eq!(decode_routed_reserve_response(&answer)[0].1, b"delayed");
}

/// The operator lowered the message limit, so the second message only fits the
/// answer to an exact route. A wildcard worker waits behind it.
fn wildcard_worker_behind_a_large_message(large_expires_in: Duration) -> (Bench, Client) {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::with_message_limit(store.clone(), 4_000);
    let key = earlier.key(ROUTE);
    let written_ago = Duration::from_hours(1).checked_sub(large_expires_in);
    let mut writer = QueueActor::with_clock(
        key.family,
        key.clone(),
        earlier.sink.config.store.clone(),
        Box::new(LateClock(written_ago.expect("less than an hour"))),
        None,
        earlier.sink.config.dedup_store.clone(),
    );
    let one_hour = std::num::NonZeroU32::new(1);
    writer.handle_send(Bytes::from_static(b"first"), None);
    writer.handle_send_with_ttl(Bytes::from_static(&[b'x'; 1_950]), None, one_hour);
    writer.handle_send(Bytes::from_static(b"small"), None);
    drop((writer, earlier));
    let bench = Bench::with_message_limit(store, 2_000);
    let wildcard = bench.client(3);
    let first = bench.call(&wildcard, RESERVE, encode_queue_reserve(ROUTE, 300, 1));
    let (id, token) = receive_response_first_message(&first);
    bench.call(&wildcard, COMPLETE, encode_queue_ack(ROUTE, id, token));
    let request = encode_queue_reserve_wait(ANY, 300, 1, 300);
    bench.send(&wildcard, RESERVE, request);
    bench.sweep(2);
    assert_eq!(wildcard.frames().len(), 0);
    (bench, wildcard)
}

fn assert_got_the_small_message(wildcard: &Client) {
    let answers = wildcard.frames();
    assert_eq!(answers.len(), 1);
    assert_eq!(decode_routed_reserve_response(&answers[0])[0].1, b"small");
}

#[test]
fn should_wake_a_wildcard_worker_when_a_large_message_is_taken() {
    // Arrange
    let (bench, wildcard) = wildcard_worker_behind_a_large_message(Duration::from_mins(5));
    let exact = bench.client(4);

    // Act
    bench.call(&exact, RESERVE, encode_queue_reserve(ROUTE, 300, 1));

    // Assert
    assert_got_the_small_message(&wildcard);
}

#[test]
fn should_wake_a_wildcard_worker_when_a_large_message_of_an_unloaded_queue_is_taken() {
    // Arrange
    let (bench, wildcard) = wildcard_worker_behind_a_large_message(Duration::from_mins(5));
    let (exact, key) = (bench.client(4), bench.key(ROUTE));
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| state.actor_registry.evict(&key));

    // Act
    bench.call(&exact, RESERVE, encode_queue_reserve(ROUTE, 300, 1));

    // Assert
    assert_got_the_small_message(&wildcard);
}

#[test]
fn should_wake_a_wildcard_worker_when_a_large_message_expires() {
    // Arrange
    let (bench, wildcard) = wildcard_worker_behind_a_large_message(Duration::from_secs(2));
    std::thread::sleep(Duration::from_millis(2_100));

    // Act
    bench.sweep(2);

    // Assert
    assert_got_the_small_message(&wildcard);
}

/// The write for the second queue waits for longer than the lease that the
/// request got from the first one.
#[test]
fn should_give_each_lease_its_full_time_when_a_later_queue_waits_for_storage() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let routes = ["queue://acme/jobs/a", "queue://acme/jobs/b"];
    let clocks = routes.map(|route| bench.install_clocked_actor(route));
    for route in routes {
        bench.call(&client, ENQUEUE, encode_queue_send(route, b"x"));
    }
    let stalled = clocks.clone();
    bench.sink.inspect_family_for_tests(bench.family, |_| {
        QueueStore::during_next_commit_for_tests(|| {
            QueueStore::during_next_commit_for_tests(move || {
                for clock in stalled {
                    clock.advance(Duration::from_secs(40));
                }
            });
        });
    });
    let reply = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 30, 2));

    // Act
    let leases = [29, 2].map(|seconds| {
        for clock in &clocks {
            clock.advance(Duration::from_secs(seconds));
        }
        routes.map(|route| leases_after_due_work(&bench, route))
    });

    // Assert
    assert_eq!(reserved_routes(&reply), routes);
    assert_eq!(leases, [[1, 1], [0, 0]]);
}

fn leases_after_due_work(bench: &Bench, route: &str) -> usize {
    let key = bench.key(route);
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let mut queue = state.actor_registry.get_mut(&key).expect("queue in memory");
            queue.actor.process_due_work();
            queue.actor.live_counts().inflight
        })
}
