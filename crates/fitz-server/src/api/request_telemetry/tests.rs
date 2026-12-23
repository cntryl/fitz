use super::{remote_context, MAX_TRACE_CONTEXT_BYTES};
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
