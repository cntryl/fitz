//! Requests that nobody else answers when their route family fails.

use super::broker::{Answer, Broker};
use super::*;

const ROUTE: &str = "kv://acme/app/users";

/// Answers that session 7 gets after its family has failed.
fn answers(broker: &Broker) -> Vec<u16> {
    let family = RouteFamily::new(1);
    let ingress = broker.sink.family_runtime.ingress();
    let deadline = Instant::now() + Duration::from_secs(5);
    while broker.sink.family_runtime.is_family_running(family) || ingress.queued_len(family) > 0 {
        assert!(Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }
    std::iter::from_fn(|| broker.receive_within(1, 7, Duration::from_millis(100)))
        .map(|frame| {
            assert_eq!(frame.payload[0], 1, "an error answer");
            u16::from_be_bytes([frame.payload[1], frame.payload[2]])
        })
        .collect()
}

/// Run `while_waiting` after a BEGIN of session 7 has reached a family that is
/// going to fail before it serves the request.
fn fail_before_a_waiting_begin(while_waiting: impl FnOnce(&Broker)) -> Vec<u16> {
    let mut broker = Broker::new(&[1, 2], |sink| sink);
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    broker.sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx.recv().expect("the family should block");
    broker
        .sink
        .panic_family_actor_for_failpoint(RouteFamily::new(1));
    broker.send(1, 7, 100, encode_kv_begin(ROUTE, 1));
    while_waiting(&broker);
    release_tx.send(()).expect("release the family");
    answers(&broker)
}

#[test]
fn should_answer_a_waiting_request_once_when_its_family_fails() {
    assert_eq!(fail_before_a_waiting_begin(|_| ()), [1006]);
}

#[test]
fn should_not_answer_a_waiting_request_whose_session_has_ended() {
    let answers = fail_before_a_waiting_begin(|broker| broker.end_session(1, 7));

    assert_eq!(answers, Vec::<u16>::new());
}

#[test]
fn should_answer_a_running_commit_once_when_its_family_fails() {
    // Arrange
    let mut broker = Broker::new(&[1, 2], |sink| sink);
    let tx = broker.begin(1, 7, ROUTE, 1);
    broker
        .put(1, 7, tx, ROUTE, (b"key", b"value"))
        .expect("PUT");
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |_| {
            crate::domain::KvActor::panic_after_next_data_commit_for_tests();
        });

    // Act
    let commit: Answer = broker.commit(1, 7, tx, ROUTE);
    let more = answers(&broker);

    // Assert
    let (code, message) = commit.expect_err("the family failed during the COMMIT");
    assert_eq!(code, 1006);
    assert!(message.contains("outcome is unknown"), "{message}");
    assert_eq!(more, Vec::<u16>::new());
}

#[test]
fn should_leave_a_refused_request_to_its_caller() {
    // Arrange
    let mut broker = Broker::new(&[1, 2], |sink| sink);
    broker.sink.fail_family_for_tests(RouteFamily::new(1));

    // Act
    let request = (100, encode_kv_begin(ROUTE, 1));
    let sent = broker.try_send(1, 7, request, Instant::now());

    // Assert
    assert_eq!(sent, Err(fitz_core::runtime::DeliveryError::ActorStopped));
    assert_eq!(answers(&broker), Vec::<u16>::new());
}
