//! Requests on queue names under which nothing is stored. A client can make
//! up any number of names, so none of them may stay in memory.

use super::client_bench::*;
use super::*;
use crate::domain::{MessageId, QueueActor};

/// No queue has this ID.
const NO_ID: u64 = 999_999;

/// Each kind of request that names one queue. An empty queue has nothing for
/// any of them, and refuses the lease time and the delay that are too large.
fn requests(route: &str) -> [(u16, Bytes); 7] {
    [
        (RESERVE, encode_queue_reserve(route, 30, 1)),
        (RESERVE, encode_queue_reserve(route, u64::MAX, 1)),
        (RESERVE, encode_queue_reserve_wait(route, u64::MAX, 1, 30)),
        (ENQUEUE, encode_queue_send_with_delay(route, b"x", u64::MAX)),
        (COMPLETE, encode_queue_ack(route, NO_ID, 1)),
        (NACK, encode_queue_nack(route, NO_ID, 1, 0)),
        (EXTEND, encode_queue_extend(route, NO_ID, 1, 30)),
    ]
}

fn name(number: usize) -> String {
    format!("queue://acme/jobs/n{number}")
}

/// Send a message and complete it, so that the queue is empty.
fn use_queue(bench: &Bench, client: &Client, route: &str) {
    bench.call(client, ENQUEUE, encode_queue_send(route, b"work"));
    let reserved = bench.call(client, RESERVE, encode_queue_reserve(route, 30, 1));
    let (id, token) = receive_response_first_message(&reserved);
    let completed = bench.call(client, COMPLETE, encode_queue_ack(route, id, token));
    assert_eq!(completed.payload[0], 0);
}

fn unload(bench: &Bench, route: &str) {
    bench.sink.force_actor_idle_for_tests(bench.family, route);
    bench.sweep(2);
    assert!(bench.sink.actors_are_empty_for_tests());
}

/// Routes and bodies are of no interest here, only whether there is a message.
fn message_count(reply: &FrameContext) -> u8 {
    assert_eq!((reply.msg_type.as_u16(), reply.payload[0]), (RESERVE, 0));
    reply.payload[4]
}

#[test]
fn should_keep_no_queue_in_memory_for_requests_on_unknown_names() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);

    // Act
    for (number, (message, request)) in requests(ROUTE).into_iter().enumerate() {
        bench.call(&client, message, request);
        assert!(
            bench.sink.actors_are_empty_for_tests(),
            "request {number} of type {message}"
        );
    }

    // Assert
    assert_eq!(bench.sink.known_queue_count_for_tests(), 0);
}

#[test]
fn should_answer_requests_on_an_unknown_name_like_those_on_an_empty_queue() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    use_queue(&bench, &client, ROUTE);

    // Act
    let [known, unknown] = [ROUTE, "queue://acme/jobs/unknown"].map(|route| {
        requests(route).map(|(message, request)| bench.call(&client, message, request).payload)
    });

    // Assert
    assert!(!bench.sink.actors_are_empty_for_tests());
    assert_eq!(unknown, known);
}

#[test]
fn should_keep_no_queue_in_memory_for_admin_commands_on_unknown_names() {
    // Arrange
    let bench = Bench::new();
    let id = MessageId::new(NO_ID);

    // Act
    let inspected = bench.sink.inspect_dead_letter(&bench.key(&name(1)), id);
    let replayed = bench.sink.replay_dead_letter(&bench.key(&name(2)), id);
    let purged = bench.sink.purge_dead_letter(&bench.key(&name(3)), id);

    // Assert
    assert!(matches!(inspected, Ok(None)));
    assert_eq!((replayed, purged), (Ok(false), Ok(false)));
    assert!(bench.sink.actors_are_empty_for_tests());
}

#[test]
fn should_keep_no_queue_in_memory_for_workers_that_wait_on_unknown_names() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);

    // Act
    for number in 0..16 {
        let request = encode_queue_reserve_wait(&name(number), 30, 1, 300);
        bench.send(&worker, RESERVE, request);
    }
    bench.sweep(2);

    // Assert
    assert_eq!(worker.frames().len(), 0);
    assert!(bench.sink.actors_are_empty_for_tests());
}

#[test]
fn should_give_the_first_message_of_a_new_queue_to_the_worker_that_waits() {
    // Arrange
    let bench = Bench::new();
    let (client, worker) = (bench.client(2), bench.client(3));
    let request = encode_queue_reserve_wait(ROUTE, 30, 1, 300);
    bench.send(&worker, RESERVE, request);

    // Act
    bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"first"));

    // Assert
    let answers: Vec<_> = worker.frames().iter().map(message_count).collect();
    assert_eq!(answers, [1]);
}

/// The name was in use before the restart. Its queue is empty.
#[test]
fn should_give_a_waiting_worker_the_first_message_after_a_restart() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::on(store.clone());
    use_queue(&earlier, &earlier.client(2), ROUTE);
    let bench = Bench::on(store);
    let (client, worker) = (bench.client(2), bench.client(3));
    let request = encode_queue_reserve_wait(ROUTE, 30, 1, 300);
    bench.send(&worker, RESERVE, request);

    // Act
    bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"first"));

    // Assert
    let answers: Vec<_> = worker.frames().iter().map(message_count).collect();
    assert_eq!(answers, [1]);
}

/// A worker that polls would otherwise cost a read for each poll. Here every
/// read of the queue fails, and an ENQUEUE has to report that.
#[test]
fn should_answer_polls_of_an_unloaded_empty_queue_without_a_read() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    use_queue(&bench, &client, ROUTE);
    unload(&bench, ROUTE);
    let store = &bench.sink.config.store;
    store.remove_id_reservation_for_tests(&bench.key(ROUTE));

    // Act
    let polled = bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 30, 1));
    let enqueued = bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"work"));

    // Assert
    assert_eq!(message_count(&polled), 0);
    let backend_error = crate::wire::error_codes::queue::ERR_BACKEND_ERROR;
    assert_eq!(error_code(&enqueued), backend_error);
}

/// The next ENQUEUE would otherwise load it from storage.
#[test]
fn should_keep_an_empty_queue_in_memory_while_a_worker_polls_it() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    use_queue(&bench, &client, ROUTE);
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);

    // Act
    bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 30, 1));
    bench.sweep(2);

    // Assert
    assert!(!bench.sink.actors_are_empty_for_tests());
}

/// If the inventory at startup failed, a name can have messages that nobody
/// knows about.
#[test]
fn should_read_storage_for_an_unknown_name_after_a_failed_inventory() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.sink.set_inventory_error_for_tests("scan failed");
    let mut missed = QueueActor::with_clock(
        bench.family,
        bench.key(ROUTE),
        bench.sink.config.store.clone(),
        Box::new(fitz_core::runtime::clock::SystemClock),
        None,
        bench.sink.config.dedup_store.clone(),
    );
    missed.handle_send(Bytes::from_static(b"missed"), None);

    // Act
    let [found, empty] = [ROUTE, "queue://acme/jobs/unknown"].map(|route| {
        let answer = bench.call(&client, RESERVE, encode_queue_reserve(route, 30, 1));
        message_count(&answer)
    });

    // Assert
    assert_eq!((found, empty), (1, 0));
    assert_eq!(bench.sink.known_queue_count_for_tests(), 1);
}
