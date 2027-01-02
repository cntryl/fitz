//! ENQUEUE requests that wait together share a commit for each queue.

use super::client_bench::*;
use super::reply_deadlines::block_family;
use super::*;
use crate::domain::actor::recovery_store::QueueStore;
use crate::wire::error_codes::queue::{ERR_BACKEND_ERROR, ERR_BAD_REQUEST};
use cntryl_midge::MidgeError;

const OTHER: &str = "queue://acme/jobs/reports";

/// Let these requests wait together, and return their answers.
fn answers_to(bench: &Bench, client: &Client, requests: Vec<(u16, Bytes)>) -> Vec<FrameContext> {
    let release = block_family(&bench.sink);
    let (done_tx, done_rx) = crossbeam_channel::unbounded();
    let count = requests.len();
    for (message, body) in requests {
        let envelope = Envelope::from_route(
            client.inbox.clone(),
            RouteAddress::new(bench.family, Route::new("queue://inbound")),
            FrameContext::new(
                client.session,
                ChannelId::Pub,
                MessageType::new(message),
                body,
                bench.family,
            ),
        );
        bench
            .sink
            .admit(envelope, done_tx.clone().into())
            .expect("admit request");
    }
    release.send(()).expect("release family");
    for _ in 0..count {
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("finish request")
            .expect("deliver request");
    }
    client.frames()
}

fn sends(bodies: &[&[u8]]) -> Vec<(u16, Bytes)> {
    bodies
        .iter()
        .map(|body| (ENQUEUE, encode_queue_send(ROUTE, body)))
        .collect()
}

fn fail_next_commit(bench: &Bench, fail: impl FnOnce() + Send + 'static) {
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |_| fail());
}

fn sent_id(answer: &FrameContext) -> u64 {
    assert_eq!(answer.payload[0], 0, "ENQUEUE must succeed");
    u64::from_be_bytes(answer.payload[1..9].try_into().expect("message ID"))
}

fn sent_ids(answers: &[FrameContext]) -> Vec<u64> {
    answers.iter().map(sent_id).collect()
}

fn stored_count(bench: &Bench, client: &Client) -> u32 {
    let reply = bench.call(client, RESERVE, encode_queue_reserve(ROUTE, 30, 10));
    receive_response_message_count(&reply)
}

#[test]
fn should_answer_waiting_sends_in_order_of_arrival_across_queues() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(7);
    let requests = [ROUTE, OTHER, ROUTE]
        .map(|route| (ENQUEUE, encode_queue_send(route, b"work")))
        .to_vec();

    // Act
    let answers = answers_to(&bench, &client, requests);

    // Assert
    assert_eq!(sent_ids(&answers), [1, 1, 2]);
}

#[test]
fn should_refuse_all_sends_of_a_commit_that_storage_refuses() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(7);
    fail_next_commit(&bench, || {
        QueueStore::fail_next_commit_for_tests(MidgeError::NoSpace("disk is full".into()));
    });

    // Act
    let answers = answers_to(&bench, &client, sends(&[b"a", b"b", b"c"]));

    // Assert
    let codes: Vec<_> = answers.iter().map(error_code).collect();
    assert_eq!(codes, [ERR_BACKEND_ERROR; 3]);
    assert_eq!(stored_count(&bench, &client), 0);
}

#[test]
fn should_store_each_send_alone_when_they_are_too_large_together() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(7);
    fail_next_commit(&bench, || {
        QueueStore::fail_next_commit_for_tests(MidgeError::resource_limit(
            cntryl_midge::ResourceLimitReason::TransactionTooLarge { bytes: 9, limit: 8 },
            "transaction too large".into(),
        ));
    });

    // Act
    let answers = answers_to(&bench, &client, sends(&[b"a", b"b", b"c"]));

    // Assert
    assert_eq!(sent_ids(&answers), [1, 2, 3]);
    assert_eq!(stored_count(&bench, &client), 3);
}

#[test]
fn should_refuse_an_invalid_send_without_the_ones_that_wait_with_it() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(7);
    let mut requests = sends(&[b"a", b"b"]);
    let invalid = encode_queue_send_with_delay(ROUTE, b"never", u64::MAX);
    requests.insert(1, (ENQUEUE, invalid));

    // Act
    let answers = answers_to(&bench, &client, requests);

    // Assert
    assert_eq!(error_code(&answers[1]), ERR_BAD_REQUEST);
    assert_eq!([sent_id(&answers[0]), sent_id(&answers[2])], [1, 2]);
}

#[test]
fn should_reserve_only_messages_whose_send_arrived_before() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(7);
    let mut requests = sends(&[b"before", b"after"]);
    requests.insert(1, (RESERVE, encode_queue_reserve(ROUTE, 30, 10)));

    // Act
    let answers = answers_to(&bench, &client, requests);

    // Assert
    assert_eq!(receive_response_message_count(&answers[1]), 1);
}

#[test]
fn should_keep_all_sends_of_a_commit_whose_outcome_was_unknown() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(7);
    fail_next_commit(&bench, || {
        QueueStore::fail_next_commit_after_apply_for_tests(MidgeError::Internal(
            "event loop is gone".into(),
        ));
    });

    // Act
    let answers = answers_to(&bench, &client, sends(&[b"a", b"b", b"c"]));
    bench.settle();

    // Assert
    let codes: Vec<_> = answers.iter().map(error_code).collect();
    assert_eq!(codes, [ERR_BACKEND_ERROR; 3]);
    assert_eq!(stored_count(&bench, &client), 3);
}
