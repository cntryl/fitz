//! What COMPLETE, EXTEND and NACK answer without a valid lease.

use super::client_bench::*;
use super::*;

/// A worker with a lease that ended, on a message that is still stored.
fn ended_lease() -> (Bench, Client, u64, u64) {
    let bench = Bench::new();
    let clock = bench.install_clocked_actor(ROUTE);
    let worker = bench.client(2);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"job"));
    let leased = bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 10, 1));
    let (id, token) = receive_response_first_message(&leased);
    clock.advance(Duration::from_secs(11));
    (bench, worker, id, token)
}

#[test]
fn should_answer_inflight_expired_for_a_complete_after_the_lease_ended() {
    // Arrange
    let (bench, worker, id, token) = ended_lease();

    // Act
    let reply = bench.call(&worker, COMPLETE, encode_queue_ack(ROUTE, id, token));

    // Assert
    assert_eq!(error_code(&reply), 4051);
}

#[test]
fn should_answer_inflight_expired_for_an_extend_after_the_lease_ended() {
    // Arrange
    let (bench, worker, id, token) = ended_lease();

    // Act
    let reply = bench.call(&worker, EXTEND, encode_queue_extend(ROUTE, id, token, 60));

    // Assert
    assert_eq!(error_code(&reply), 4051);
}

#[test]
fn should_answer_inflight_expired_when_another_worker_got_the_message_meanwhile() {
    // Arrange
    let (bench, worker, id, token) = ended_lease();
    let other = bench.client(3);
    let second_lease = bench.call(&other, RESERVE, encode_queue_reserve(ROUTE, 10, 1));
    assert_eq!(receive_response_first_message(&second_lease).0, id);

    // Act
    let reply = bench.call(&worker, COMPLETE, encode_queue_ack(ROUTE, id, token));

    // Assert
    assert_eq!(error_code(&reply), 4051);
}

#[test]
fn should_answer_invalid_token_for_a_message_id_that_was_never_assigned() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"job"));
    let leased = bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 10, 1));
    let (id, token) = receive_response_first_message(&leased);

    // Act
    let reply = bench.call(&worker, COMPLETE, encode_queue_ack(ROUTE, id + 1, token));

    // Assert
    assert_eq!(error_code(&reply), 4050);
}

#[test]
fn should_answer_not_found_for_a_message_that_was_completed_by_another_worker() {
    // Arrange
    let (bench, worker, id, token) = ended_lease();
    let other = bench.client(3);
    let second_lease = bench.call(&other, RESERVE, encode_queue_reserve(ROUTE, 10, 1));
    let (_, other_token) = receive_response_first_message(&second_lease);
    bench.call(&other, COMPLETE, encode_queue_ack(ROUTE, id, other_token));

    // Act
    let reply = bench.call(&worker, COMPLETE, encode_queue_ack(ROUTE, id, token));

    // Assert
    assert_eq!(error_code(&reply), 4052);
}

#[test]
fn should_not_store_a_retry_record_for_each_complete_of_an_unknown_message() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"job"));

    // Act
    for id in 0..1_000 {
        bench.call(&client, COMPLETE, encode_queue_ack(ROUTE, id, 1));
    }

    // Assert
    assert_eq!(bench.sink.config.dedup_store.len(), 0);
}

#[test]
fn should_repeat_the_answer_of_a_successful_complete() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"job"));
    let leased = bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 10, 1));
    let (id, token) = receive_response_first_message(&leased);
    let complete = encode_queue_ack(ROUTE, id, token);
    let first = bench.call(&client, COMPLETE, complete.clone());

    // Act
    let second = bench.call(&client, COMPLETE, complete);

    // Assert
    assert_eq!(first.payload[0], 0);
    assert_eq!(second.payload, first.payload);
}
