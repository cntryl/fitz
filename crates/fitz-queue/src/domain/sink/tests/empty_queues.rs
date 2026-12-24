//! How long empty queues stay in memory. Clients can use each name for one
//! message only, so just the queues that were used last may stay.

use super::client_bench::*;
use super::*;
use crate::wire::error_codes::queue::ERR_MESSAGE_NOT_FOUND;

fn route(resource: &str) -> String {
    format!("queue://acme/jobs/{resource}")
}

fn bench_with_limit(empty_queues: usize) -> (Bench, Client) {
    let bench = Bench::configured(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        |sink| sink.with_max_attempts(std::num::NonZeroU32::new(1)),
    );
    bench.limit_empty_queues(empty_queues);
    let client = bench.client(2);
    (bench, client)
}

fn in_memory(bench: &Bench) -> Vec<String> {
    let mut names: Vec<_> = bench.sink.inspect_family_for_tests(bench.family, |state| {
        let keys = state.actor_registry.iter().map(|(key, _)| key);
        keys.map(|key| key.resource.clone()).collect()
    });
    names.sort();
    names
}

/// Returns the ID and the token of the message.
fn lease(bench: &Bench, client: &Client, route: &str) -> (u64, u64) {
    bench.call(client, ENQUEUE, encode_queue_send(route, b"work"));
    reserve(bench, client, route)
}

fn reserve(bench: &Bench, client: &Client, route: &str) -> (u64, u64) {
    let reserved = bench.call(client, RESERVE, encode_queue_reserve(route, 30, 1));
    receive_response_first_message(&reserved)
}

#[test]
fn should_unload_the_empty_queues_that_were_not_used_for_the_longest_time() {
    // Arrange
    let (bench, client) = bench_with_limit(2);

    // Act
    for name in ["a", "b", "c", "d"] {
        use_queue(&bench, &client, &route(name));
    }

    // Assert
    assert_eq!(in_memory(&bench), ["c", "d"]);
    assert_eq!(bench.sink.known_queue_count_for_tests(), 2);
}

#[test]
fn should_keep_an_empty_queue_that_a_worker_polls() {
    // Arrange
    let (bench, client) = bench_with_limit(2);
    use_queue(&bench, &client, &route("polled"));
    use_queue(&bench, &client, &route("other"));

    // Act
    let request = encode_queue_reserve(&route("polled"), 30, 1);
    bench.call(&client, RESERVE, request);
    use_queue(&bench, &client, &route("new"));

    // Assert
    assert_eq!(in_memory(&bench), ["new", "polled"]);
}

#[test]
fn should_not_count_a_sweep_as_a_use_of_an_empty_queue() {
    // Arrange
    let (bench, client) = bench_with_limit(2);
    use_queue(&bench, &client, &route("a"));
    use_queue(&bench, &client, &route("b"));

    // Act
    bench.sweep(3);
    use_queue(&bench, &client, &route("c"));

    // Assert
    assert_eq!(in_memory(&bench), ["b", "c"]);
}

#[test]
fn should_keep_every_queue_with_a_message_in_memory() {
    // Arrange
    let (bench, client) = bench_with_limit(0);
    let (id, token) = lease(&bench, &client, &route("dead"));

    // Act
    let returned = encode_queue_nack(&route("dead"), id, token, 0);
    bench.call(&client, NACK, returned);
    let delayed = encode_queue_send_with_delay(&route("delayed"), b"work", 60);
    bench.call(&client, ENQUEUE, delayed);
    lease(&bench, &client, &route("leased"));
    let ready = encode_queue_send(&route("ready"), b"work");
    bench.call(&client, ENQUEUE, ready);
    bench.sweep(2);

    // Assert
    assert_eq!(in_memory(&bench), ["dead", "delayed", "leased", "ready"]);
}

#[test]
fn should_keep_a_queue_that_got_a_message_after_it_was_empty() {
    // Arrange
    let (bench, client) = bench_with_limit(1);
    use_queue(&bench, &client, &route("busy"));

    // Act
    lease(&bench, &client, &route("busy"));
    use_queue(&bench, &client, &route("a"));
    use_queue(&bench, &client, &route("b"));

    // Assert
    assert_eq!(in_memory(&bench), ["b", "busy"]);
}

#[test]
fn should_repeat_the_answer_to_a_complete_after_its_queue_left_memory() {
    // Arrange
    let (bench, client) = bench_with_limit(0);
    let (id, token) = lease(&bench, &client, ROUTE);
    let request = encode_queue_ack(ROUTE, id, token);
    let first = bench.call(&client, COMPLETE, request.clone());
    let unloaded = in_memory(&bench).is_empty();

    // Act
    let repeated = bench.call(&client, COMPLETE, request.clone());
    let from_another = bench.call(&bench.client(3), COMPLETE, request);

    // Assert
    assert!(unloaded);
    assert_eq!((first.payload[0], repeated.payload), (0, first.payload));
    assert_eq!(error_code(&from_another), ERR_MESSAGE_NOT_FOUND);
}

#[test]
fn should_repeat_the_answer_to_a_nack_after_its_queue_left_memory() {
    // Arrange
    let bench = Bench::new();
    bench.limit_empty_queues(0);
    let (client, other) = (bench.client(2), bench.client(3));
    let (id, token) = lease(&bench, &client, ROUTE);
    let request = encode_queue_nack(ROUTE, id, token, 0);
    let first = bench.call(&client, NACK, request.clone());
    let (id, token) = reserve(&bench, &other, ROUTE);
    bench.call(&other, COMPLETE, encode_queue_ack(ROUTE, id, token));
    let unloaded = in_memory(&bench).is_empty();

    // Act
    let repeated = bench.call(&client, NACK, request);

    // Assert
    assert!(unloaded);
    assert_eq!((first.payload[0], repeated.payload), (0, first.payload));
}

#[test]
fn should_serve_a_worker_that_waits_while_its_queue_leaves_memory() {
    for selector in [ROUTE, ANY] {
        // Arrange
        let (bench, client) = bench_with_limit(1);
        let worker = bench.client(3);
        use_queue(&bench, &client, ROUTE);
        let wait = encode_queue_reserve_wait(selector, 30, 1, 300);
        bench.send(&worker, RESERVE, wait);
        use_queue(&bench, &client, "queue://acme/other/q");
        let while_waiting = in_memory(&bench);

        // Act
        bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"next"));

        // Assert
        assert_eq!(while_waiting, ["q"]);
        assert_eq!(worker.frames().len(), 1, "{selector}");
    }
}

#[test]
fn should_notify_subscribers_each_time_an_unloaded_queue_gets_a_message() {
    // Arrange
    let (bench, client) = bench_with_limit(0);
    let subscriber = bench.client(3);
    bench.call(&subscriber, SUBSCRIBE, encode_queue_watch(ANY));

    // Act
    use_queue(&bench, &client, ROUTE);
    use_queue(&bench, &client, ROUTE);

    // Assert
    assert_eq!(subscriber.notified_routes(), [ROUTE, ROUTE]);
}

/// Otherwise the limit would say nothing about the memory it takes.
#[test]
fn should_give_back_the_room_for_messages_that_are_gone() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client_with_inbox(2, 1_024);
    let jobs: Vec<_> = (0..200).map(|_| lease(&bench, &client, ROUTE)).collect();
    let room = |bench: &Bench| {
        let key = bench.key(ROUTE);
        bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                let queue = state.actor_registry.get(&key).expect("queue in memory");
                queue.actor.room_for_tests()
            })
    };
    let while_full = room(&bench);

    // Act
    for (id, token) in jobs {
        bench.call(&client, COMPLETE, encode_queue_ack(ROUTE, id, token));
    }

    // Assert
    assert!(while_full >= 1_000, "room for {while_full} entries");
    assert!(room(&bench) < 50, "room for {} entries", room(&bench));
}

/// Many names can hold a message at the same time, for example while no worker
/// runs. The list that they were in stays as long as it was.
#[test]
fn should_keep_little_room_for_queues_that_left_memory() {
    // Arrange
    const NAMES: usize = 500;
    let (bench, client) = bench_with_limit(0);
    let jobs: Vec<_> = (0..NAMES)
        .map(|name| route(&name.to_string()))
        .map(|route| (lease(&bench, &client, &route), route))
        .collect();

    // Act
    for ((id, token), route) in jobs {
        bench.call(&client, COMPLETE, encode_queue_ack(&route, id, token));
    }

    // Assert
    let (left, bytes) = bench.sink.inspect_family_for_tests(bench.family, |state| {
        let registry = &state.actor_registry;
        (registry.known_count(), registry.list_bytes_for_tests())
    });
    assert_eq!(left, 0);
    assert!(bytes < NAMES * 100, "{bytes} bytes for {NAMES} names");
}

/// Names that left memory and names that came back must not make the rotation
/// of the idle sweep longer.
#[test]
fn should_visit_each_queue_in_memory_once_in_a_rotation() {
    // Arrange
    let (bench, client) = bench_with_limit(1);
    for _ in 0..5 {
        for name in ["a", "b", "c"] {
            use_queue(&bench, &client, &route(name));
        }
    }
    bench.call(&client, ENQUEUE, encode_queue_send(&route("a"), b"work"));

    // Act
    let visited = bench.sink.inspect_family_for_tests(bench.family, |state| {
        state.actor_registry.next_in_rotation(usize::MAX)
    });

    // Assert
    let visited: Vec<_> = visited.iter().map(|key| key.resource.clone()).collect();
    assert_eq!(visited, ["c", "a"]);
}
