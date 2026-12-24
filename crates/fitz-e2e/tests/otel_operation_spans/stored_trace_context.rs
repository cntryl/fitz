//! Trace contexts of queue messages and stream events, which are delivered
//! long after the request that stored them.

use super::super::fixtures::transport::{
    build_queue_dequeue, build_queue_enqueue, build_stream_append, build_stream_begin,
    build_stream_commit, build_stream_read, build_stream_subscribe, extract_queue_messages,
    parse_stream_session_id, TestClient,
};
use super::harness::{call, connect, one, server, trace_value, with_trace, TRACE_CONTEXT};
use super::spans::correlated;
use super::trace_context::{delivered_trace, PARENT, TRACE_ID};
use fitz::protocol::wire3::header::decode_message;
use serial_test::serial;

const QUEUE: &str = "queue://acme/app/jobs";
const STREAM: &str = "stream://acme/app/orders";

/// The `trace_contexts` value of an answer whose first item has `value`.
fn for_first_item(value: &[u8]) -> Vec<u8> {
    [&1_u32.to_be_bytes()[..], &0_u32.to_be_bytes(), value].concat()
}

async fn enqueue(client: &mut TestClient, value: &[u8]) {
    let frame = correlated(&build_queue_enqueue(QUEUE, b"job"), 1);
    let answer = call(client, &with_trace(&frame, value)).await;
    assert_eq!(answer.first(), Some(&0), "ENQUEUE succeeds");
}

/// Commit one event that was appended with `value`.
async fn write_event(client: &mut TestClient, value: &[u8]) {
    let begun = call(client, &correlated(&build_stream_begin(STREAM), 1)).await;
    let session = parse_stream_session_id(&begun).expect("append session");
    let append = correlated(&build_stream_append(session, 0, b"placed"), 2);
    call(client, &with_trace(&append, value)).await;
    let commit = correlated(&build_stream_commit(session), 3);
    let committed = call(client, &commit).await;
    assert_eq!(committed.first(), Some(&0), "stream COMMIT succeeds");
}

async fn answer(client: &mut TestClient, request: &[u8]) -> Vec<u8> {
    client
        .request(&correlated(request, 9), 5_000)
        .await
        .expect("answer")
}

#[tokio::test]
#[serial]
async fn should_return_the_stored_trace_context_on_reserve() {
    // Arrange
    let server = server().await;
    let mut producer = connect(&server, &[TRACE_CONTEXT]).await;
    let mut consumer = connect(&server, &[TRACE_CONTEXT]).await;
    let value = trace_value(PARENT, "vendor=1");
    enqueue(&mut producer, &value).await;

    // Act
    let reserved = answer(&mut consumer, &build_queue_dequeue(QUEUE)).await;

    // Assert
    assert_eq!(delivered_trace(&reserved), Some(for_first_item(&value)));
}

#[tokio::test]
#[serial]
async fn should_answer_reserve_without_the_field_given_no_negotiated_capability() {
    // Arrange
    let server = server().await;
    let mut producer = connect(&server, &[TRACE_CONTEXT]).await;
    let mut consumer = connect(&server, &[]).await;
    enqueue(&mut producer, &trace_value(PARENT, "")).await;

    // Act
    let reserved = answer(&mut consumer, &build_queue_dequeue(QUEUE)).await;

    // Assert
    let (header, payload) = decode_message(&reserved, u32::MAX).expect("answer frame");
    assert!(!header.flags.is_extensions_present());
    assert_eq!(
        extract_queue_messages(payload).expect("messages"),
        [b"job".to_vec()]
    );
}

#[tokio::test]
#[serial]
async fn should_not_make_the_reserve_span_a_child_of_the_producer_span() {
    // Arrange
    let server = server().await;
    let mut producer = connect(&server, &[TRACE_CONTEXT]).await;
    let mut consumer = connect(&server, &[TRACE_CONTEXT]).await;
    enqueue(&mut producer, &trace_value(PARENT, "")).await;

    // Act
    answer(&mut consumer, &build_queue_dequeue(QUEUE)).await;

    // Assert
    let span = one("fitz.queue.reserve").await;
    assert_ne!(span.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
}

#[tokio::test]
#[serial]
async fn should_return_the_stored_trace_context_on_read() {
    // Arrange
    let server = server().await;
    let mut producer = connect(&server, &[TRACE_CONTEXT]).await;
    let mut consumer = connect(&server, &[TRACE_CONTEXT]).await;
    let value = trace_value(PARENT, "vendor=1");
    write_event(&mut producer, &value).await;

    // Act
    let page = answer(&mut consumer, &build_stream_read(STREAM, 0)).await;

    // Assert
    assert_eq!(delivered_trace(&page), Some(for_first_item(&value)));
}

#[tokio::test]
#[serial]
async fn should_answer_read_without_the_field_given_no_negotiated_capability() {
    // Arrange
    let server = server().await;
    let mut producer = connect(&server, &[TRACE_CONTEXT]).await;
    let mut consumer = connect(&server, &[]).await;
    write_event(&mut producer, &trace_value(PARENT, "")).await;

    // Act
    let page = answer(&mut consumer, &build_stream_read(STREAM, 0)).await;

    // Assert
    let (_, payload) = decode_message(&page, u32::MAX).expect("answer frame");
    assert_eq!(payload.first(), Some(&0));
    assert_eq!(delivered_trace(&page), None);
}

#[tokio::test]
#[serial]
async fn should_pass_trace_context_only_to_stream_subscribers_that_negotiated_it() {
    // Arrange
    let server = server().await;
    let mut traced = connect(&server, &[TRACE_CONTEXT]).await;
    let mut plain = connect(&server, &[]).await;
    let mut producer = connect(&server, &[TRACE_CONTEXT]).await;
    for subscriber in [&mut traced, &mut plain] {
        call(subscriber, &correlated(&build_stream_subscribe(STREAM), 1)).await;
    }
    let value = trace_value(PARENT, "vendor=1");

    // Act
    write_event(&mut producer, &value).await;
    let traced_delivery = traced.recv_frame(5_000).await.expect("delivery");
    let plain_delivery = plain.recv_frame(5_000).await.expect("delivery");

    // Assert
    assert_eq!(delivered_trace(&traced_delivery), Some(value));
    assert_eq!(delivered_trace(&plain_delivery), None);
}
