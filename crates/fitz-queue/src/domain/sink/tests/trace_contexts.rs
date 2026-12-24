//! Trace contexts of queue messages in the answers to RESERVE.

use super::client_bench::*;
use super::*;
use fitz_core::observability::operation::RequestContext;
use fitz_core::protocol::wire3::extensions::{decode_core_payload, ExtensionDirection};

/// `[string traceparent][string tracestate]`, opaque to the domain.
const TRACE: &[u8] = b"\0\0\0\x0200\0\0\0\0";
const OTHER: &str = "queue://acme/jobs/reports";

/// Send a request whose session negotiated the capability.
fn send_traced(
    bench: &Bench,
    client: &Client,
    message: u16,
    body: Bytes,
    trace_context: Option<&'static [u8]>,
) {
    let mut envelope = Envelope::from_route(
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
    envelope.set_request_context(Arc::new(RequestContext {
        operation: None,
        trace_context: trace_context.map(Bytes::from_static),
        accepts_trace_contexts: message == RESERVE,
    }));
    bench.sink.deliver(envelope).expect("deliver queue frame");
}

fn call_traced(
    bench: &Bench,
    client: &Client,
    message: u16,
    body: Bytes,
    trace_context: Option<&'static [u8]>,
) -> FrameContext {
    send_traced(bench, client, message, body, trace_context);
    receive_queue_frame(&client.mailbox, "queue reply")
}

fn enqueue_traced(bench: &Bench, client: &Client, route: &str, body: &[u8]) {
    let request = encode_queue_send(route, body);
    call_traced(bench, client, ENQUEUE, request, Some(TRACE));
}

/// The core of an answer with extension fields.
fn core(reply: &FrameContext) -> FrameContext {
    let mut frame = reply.clone();
    let range = decode_core_payload(
        &reply.payload,
        RESERVE,
        ExtensionDirection::BrokerToClient,
        true,
    )
    .expect("extension payload")
    .as_range()
    .expect("core range");
    frame.payload = reply.payload.slice(range);
    frame
}

/// The extension field when the messages at `indexes` have [`TRACE`].
fn field(indexes: &[u32]) -> Vec<u8> {
    let mut value = u32::try_from(indexes.len()).unwrap().to_be_bytes().to_vec();
    for index in indexes {
        value.extend_from_slice(&index.to_be_bytes());
        value.extend_from_slice(TRACE);
    }
    let mut field = 1_u16.to_be_bytes().to_vec();
    field.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
    field.extend_from_slice(&value);
    field
}

#[test]
fn should_answer_a_reserve_with_the_stored_trace_context() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    enqueue_traced(&bench, &client, ROUTE, b"work");

    // Act
    let request = encode_queue_reserve(ROUTE, 30, 1);
    let reply = call_traced(&bench, &client, RESERVE, request, None);

    // Assert
    assert_eq!(receive_response_message_count(&core(&reply)), 1);
    assert!(reply.payload.ends_with(&field(&[0])));
}

#[test]
fn should_answer_a_reserve_that_waited_with_the_stored_trace_context() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    let producer = bench.client(3);
    let request = encode_queue_reserve_wait(ROUTE, 30, 1, 5);
    send_traced(&bench, &worker, RESERVE, request, None);

    // Act
    enqueue_traced(&bench, &producer, ROUTE, b"work");
    let reply = receive_queue_frame(&worker.mailbox, "waiting reserve");

    // Assert
    assert!(reply.payload.ends_with(&field(&[0])));
}

/// The queue is read again after a RESERVE that storage did not confirm. One
/// attempt is allowed, and nobody got the message.
#[test]
fn should_deliver_a_traced_message_after_a_reserve_without_confirmation() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let limit = std::num::NonZeroU32::new(1);
    let bench = Bench::configured(store, |sink| sink.with_max_attempts(limit));
    let client = bench.client(2);
    enqueue_traced(&bench, &client, ROUTE, b"work");
    let request = encode_queue_reserve(ROUTE, 30, 1);
    bench.sink.config.store.late_writes().delay_next();
    let unconfirmed = call_traced(&bench, &client, RESERVE, request.clone(), None);
    bench.settle();

    // Act
    let reply = call_traced(&bench, &client, RESERVE, request, None);

    // Assert
    assert_eq!(unconfirmed.payload[0], 1);
    assert_eq!(receive_response_message_count(&core(&reply)), 1);
    assert!(reply.payload.ends_with(&field(&[0])));
}

#[test]
fn should_answer_a_wildcard_reserve_with_the_trace_contexts_of_each_queue() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    enqueue_traced(&bench, &client, ROUTE, b"mail");
    enqueue_traced(&bench, &client, OTHER, b"report");

    // Act
    let request = encode_queue_reserve(ANY, 30, 10);
    let reply = call_traced(&bench, &client, RESERVE, request, None);

    // Assert
    let messages = super::actor_delivery::decode_routed_reserve_response(&core(&reply));
    assert_eq!(messages.len(), 2);
    assert!(reply.payload.ends_with(&field(&[0, 1])));
}

#[test]
fn should_answer_without_the_field_when_the_session_did_not_negotiate_it() {
    // Arrange
    let traced = Bench::new();
    let plain = Bench::new();
    let traced_client = traced.client(2);
    let plain_client = plain.client(2);
    enqueue_traced(&traced, &traced_client, ROUTE, b"work");
    plain.call(&plain_client, ENQUEUE, encode_queue_send(ROUTE, b"work"));
    let request = encode_queue_reserve(ROUTE, 30, 1);

    // Act
    let reply = traced.call(&traced_client, RESERVE, request.clone());

    // Assert
    let expected = plain.call(&plain_client, RESERVE, request);
    assert_eq!(
        without_lease_token(&reply.payload),
        without_lease_token(&expected.payload)
    );
}

/// The payload without the random lease token of its first message.
fn without_lease_token(payload: &[u8]) -> Vec<u8> {
    [&payload[..13], &payload[21..]].concat()
}

#[test]
fn should_return_every_message_when_their_trace_contexts_do_not_fit() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let bench = Bench::with_message_limit(store, 4_096);
    let client = bench.client(2);
    // Two bodies and one trace context fill the answer up to 8 bytes.
    for _ in 0..2 {
        enqueue_traced(&bench, &client, ROUTE, &[b'x'; 2_000]);
    }

    // Act
    let request = encode_queue_reserve(ROUTE, 30, 2);
    let reply = call_traced(&bench, &client, RESERVE, request, None);

    // Assert
    assert_eq!(receive_response_message_count(&core(&reply)), 2);
    assert!(reply.payload.ends_with(&field(&[0])));
}
