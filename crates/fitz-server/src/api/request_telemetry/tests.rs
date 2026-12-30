use super::{begin, remote_context, MAX_TRACE_CONTEXT_BYTES};
use crate::protocol::frame::ChannelId;
use crate::protocol::message::MessageType;
use crate::protocol::mux::ChannelMessage;
use bytes::Bytes;
use opentelemetry::trace::TraceContextExt;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn value(traceparent: &str, tracestate: &str) -> Bytes {
    let mut value = Vec::new();
    for text in [traceparent, tracestate] {
        value.extend_from_slice(&u32::try_from(text.len()).unwrap().to_be_bytes());
        value.extend_from_slice(text.as_bytes());
    }
    value.into()
}

#[test]
fn should_read_the_caller_trace_given_a_valid_value() {
    // Arrange
    let value = value(PARENT, "vendor=1");

    // Act
    let context = remote_context(&value).expect("valid trace context");

    // Assert
    let span = context.span().span_context().clone();
    assert_eq!(
        span.trace_id().to_string(),
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    assert_eq!(span.trace_state().get("vendor"), Some("1"));
    assert!(span.is_remote());
}

#[test]
fn should_ignore_malformed_or_oversized_values() {
    // Arrange
    let mut trailing = value(PARENT, "").to_vec();
    trailing.push(0);
    let cases = [
        Bytes::new(),
        Bytes::from_static(b"\xff\xff\xff\xff"),
        Bytes::from(trailing),
        value("not-a-traceparent", ""),
        value(PARENT, &"a".repeat(MAX_TRACE_CONTEXT_BYTES)),
    ];

    // Act
    let accepted = cases.iter().filter_map(remote_context).count();

    // Assert
    assert_eq!(accepted, 0);
}

/// Whether the answer to a request may carry stored trace contexts.
fn accepts_trace_contexts(message_type: u16, negotiated: bool) -> bool {
    let kind = MessageType::new(message_type);
    let message = ChannelMessage::new(ChannelId::Pub, kind, Bytes::new());
    begin(&message, negotiated).is_some_and(|context| context.accepts_trace_contexts)
}

#[test]
fn should_accept_stored_trace_contexts_in_answers_to_reserve_or_read_only() {
    // Arrange
    let requests = [
        100, 200, 202, 204, 302, 500, 601, 604, 605, 607, 611, 612, 613,
    ];

    // Act
    let accepting = requests.map(|kind| (kind, accepts_trace_contexts(kind, true)));

    // Assert
    let accepting: Vec<u16> = accepting
        .into_iter()
        .filter_map(|(kind, accepts)| accepts.then_some(kind))
        .collect();
    assert_eq!(accepting, [202, 604, 613]);
}

#[test]
fn should_not_accept_stored_trace_contexts_given_no_negotiated_capability() {
    // Arrange
    let requests = [202, 604, 613];

    // Act
    let accepting = requests.map(|kind| accepts_trace_contexts(kind, false));

    // Assert
    assert_eq!(accepting, [false; 3]);
}
