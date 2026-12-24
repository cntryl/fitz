use super::super::fixtures::transport::{
    build_kv_begin, build_notice_publish, build_notice_subscribe, build_queue_enqueue,
    build_rpc_request, build_rpc_subscribe,
};
use super::harness::{
    attribute, call, connect, one, server, trace_value, with_trace, TRACE_CONTEXT,
};
use super::spans::correlated;
use fitz::protocol::wire3::extensions::{decode_payload, ExtensionDirection};
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use serial_test::serial;
use std::num::NonZeroU64;

pub const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
pub const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// The value of field 1 on a delivery or an answer, if it carries one.
pub fn delivered_trace(frame: &[u8]) -> Option<Vec<u8>> {
    let (header, payload) = decode_message(frame, u32::MAX).expect("delivery frame");
    if !header.flags.is_extensions_present() {
        return None;
    }
    // Broker-to-client fields are not decoded as known fields: read field 1.
    let core = decode_payload(
        payload,
        header.message_type,
        ExtensionDirection::BrokerToClient,
        true,
    )
    .expect("extension envelope")
    .core;
    let field = &payload[core.offset + core.length..];
    assert_eq!(&field[..2], &1_u16.to_be_bytes(), "field ID 1");
    Some(field[6..].to_vec())
}

#[tokio::test]
#[serial]
async fn should_join_the_caller_trace_given_a_negotiated_trace_context() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[TRACE_CONTEXT]).await;
    let begin = correlated(&build_kv_begin("kv://acme/app/users", 1), 1);
    let frame = with_trace(&begin, &trace_value(PARENT, ""));

    // Act
    let answer = call(&mut client, &frame).await;

    // Assert
    let span = one("fitz.kv.begin").await;
    assert_eq!(answer.first(), Some(&0));
    assert_eq!(span.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(span.parent_span_id.to_string(), "00f067aa0ba902b7");
}

#[tokio::test]
#[serial]
async fn should_start_a_new_trace_given_a_malformed_trace_context() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[TRACE_CONTEXT]).await;
    let begin = correlated(&build_kv_begin("kv://acme/app/users", 1), 1);
    let frame = with_trace(&begin, &[0xff; 1_500]);

    // Act
    let answer = call(&mut client, &frame).await;

    // Assert
    let span = one("fitz.kv.begin").await;
    assert_eq!(answer.first(), Some(&0), "the frame is not rejected");
    assert_ne!(span.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
}

#[tokio::test]
#[serial]
async fn should_ignore_trace_context_given_no_negotiated_capability() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[]).await;
    let enqueue = correlated(&build_queue_enqueue("queue://acme/app/jobs", b"job"), 1);
    let frame = with_trace(&enqueue, &trace_value(PARENT, ""));

    // Act
    let answer = call(&mut client, &frame).await;

    // Assert
    let span = one("fitz.queue.enqueue").await;
    assert_eq!(answer.first(), Some(&0));
    assert_ne!(span.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(attribute(&span, "fitz.outcome").as_deref(), Some("ok"));
}

#[tokio::test]
#[serial]
async fn should_pass_trace_context_only_to_notice_subscribers_that_negotiated_it() {
    // Arrange
    let server = server().await;
    let mut traced = connect(&server, &[TRACE_CONTEXT]).await;
    let mut plain = connect(&server, &[]).await;
    let mut publisher = connect(&server, &[TRACE_CONTEXT]).await;
    let route = "notice://acme/app/events";
    for subscriber in [&mut traced, &mut plain] {
        call(subscriber, &correlated(&build_notice_subscribe(route), 1)).await;
    }
    let value = trace_value(PARENT, "vendor=1");
    let publish = build_notice_publish(route, "acme", b"event");
    let (_, core) = decode_message(&publish, u32::MAX).expect("publish frame");
    let publish = encode_message(500, HeaderFlags::none(), None, core);

    // Act
    publisher
        .send_frame(&with_trace(&publish, &value))
        .await
        .expect("publish");
    let traced_delivery = traced.recv_frame(5_000).await.expect("delivery");
    let plain_delivery = plain.recv_frame(5_000).await.expect("delivery");

    // Assert
    assert_eq!(delivered_trace(&traced_delivery), Some(value));
    assert_eq!(delivered_trace(&plain_delivery), None);
    let span = one("fitz.notice.publish").await;
    assert_eq!(span.span_context.trace_id().to_string(), TRACE_ID);
}

#[tokio::test]
#[serial]
async fn should_pass_trace_context_to_the_rpc_worker_unaltered() {
    // Arrange
    let server = server().await;
    let mut worker = connect(&server, &[TRACE_CONTEXT]).await;
    let mut caller = connect(&server, &[TRACE_CONTEXT]).await;
    call(
        &mut worker,
        &correlated(&build_rpc_subscribe("rpc://acme/app/users/get"), 1),
    )
    .await;
    let value = trace_value(PARENT, "");
    let call_frame = build_rpc_request("rpc://acme/app/users/get", "get", b"call");
    let (_, core) = decode_message(&call_frame, u32::MAX).expect("request frame");
    let call_frame = encode_message(302, HeaderFlags::none(), NonZeroU64::new(1), core);

    // Act
    caller
        .send_frame(&with_trace(&call_frame, &value))
        .await
        .expect("call");
    let delivery = worker.recv_frame(5_000).await.expect("delivery");

    // Assert
    assert_eq!(delivered_trace(&delivery), Some(value));
}
