//! Trace contexts of stream events in the answers to READ and in NOTIFY.

use super::group_commit::run_queued;
use super::*;
use fitz_core::observability::operation::RequestContext;
use fitz_core::protocol::message::MessageType;
use fitz_core::protocol::wire3::extensions::{decode_core_payload, ExtensionDirection};
use fitz_core::protocol::FrameContext;

/// `[string traceparent][string tracestate]`, opaque to the domain.
const TRACE: &[u8] = b"\0\0\0\x0200\0\0\0\0";
const OTHER_TRACE: &[u8] = b"\0\0\0\x0201\0\0\0\0";
const ROUTE: &str = "stream://bench/events/orders";
const OTHER: &str = "stream://bench/events/payments";
const READ: u16 = 604;
const NOTIFY: u16 = 609;

/// Send a request whose session negotiated the capability.
fn request_traced(
    context: &TestContext,
    route: &str,
    frame: &[u8],
    trace_context: Option<&'static [u8]>,
) -> FrameContext {
    let (kind, payload) = extract_single_tlv_field(frame);
    let mut envelope = Envelope::from_route(
        context.source.clone(),
        RouteAddress::new(context.family, Route::new(route)),
        FrameContext::new(
            TEST_CLIENT_SESSION_ID,
            ChannelId::Pub,
            MessageType::new(kind),
            payload,
            context.family,
        ),
    );
    envelope.set_request_context(Arc::new(RequestContext {
        operation: None,
        trace_context: trace_context.map(Bytes::from_static),
        accepts_trace_contexts: kind == READ,
    }));
    context.sink.deliver(envelope).expect("deliver frame");
    context
        .inbox
        .drain()
        .into_iter()
        .rev()
        .find(|frame| frame.msg_type.as_u16() != NOTIFY)
        .expect("stream response")
}

/// Stage one event for each trace context in a new session on `route`.
fn append(context: &TestContext, route: &str, traces: &[Option<&'static [u8]>]) -> u64 {
    let session = begin_stream(context, route);
    for (offset, trace_context) in (0..).zip(traces) {
        let frame = build_stream_append(session, offset, b"placed");
        request_traced(context, route, &frame, *trace_context);
    }
    session
}

fn commit(context: &TestContext, route: &str, traces: &[Option<&'static [u8]>]) {
    let session = append(context, route, traces);
    let (kind, payload) = extract_single_tlv_field(&build_stream_commit(session, 1));
    request(context, route, kind, payload);
}

fn read_traced(context: &TestContext, route: &str) -> FrameContext {
    let frame = build_stream_read_with_limit(route, 0, 10);
    request_traced(context, route, &frame, None)
}

/// The core of an answer with extension fields.
fn core(reply: &FrameContext) -> Bytes {
    let kind = reply.msg_type.as_u16();
    let range = decode_core_payload(
        &reply.payload,
        kind,
        ExtensionDirection::BrokerToClient,
        true,
    )
    .expect("extension payload")
    .as_range()
    .expect("core range");
    reply.payload.slice(range)
}

fn field(value: &[u8]) -> Vec<u8> {
    let length = u32::try_from(value.len()).unwrap().to_be_bytes();
    [&1_u16.to_be_bytes()[..], &length, value].concat()
}

/// The field of an answer when the items at these indexes have trace contexts.
fn listed(items: &[(u32, &[u8])]) -> Vec<u8> {
    let mut value = u32::try_from(items.len()).unwrap().to_be_bytes().to_vec();
    for (index, trace_context) in items {
        value.extend_from_slice(&index.to_be_bytes());
        value.extend_from_slice(trace_context);
    }
    field(&value)
}

fn subscribe(context: &TestContext) -> Arc<FrameQueueSink> {
    let session = 2;
    let (source, inbox) = register_session_queue_sink(&context.router, context.family, session);
    let (kind, payload) = extract_single_tlv_field(&build_stream_subscribe(ROUTE));
    let reply = request_from_session(context, &source, &inbox, session, ROUTE, kind, payload);
    assert_eq!(reply[0], 0);
    inbox
}

#[test]
fn should_answer_a_read_with_the_stored_trace_contexts() {
    // Arrange
    let context = setup_test_context();
    commit(&context, ROUTE, &[Some(TRACE), None, Some(OTHER_TRACE)]);

    // Act
    let reply = read_traced(&context, ROUTE);

    // Assert
    let read = decode_stream_read_payload(&decode_stream_success_data(&core(&reply)));
    assert_eq!(read.records.len(), 3);
    assert!(reply
        .payload
        .ends_with(&listed(&[(0, TRACE), (2, OTHER_TRACE)])));
}

#[test]
fn should_answer_a_read_with_the_core_only_when_no_event_has_a_trace_context() {
    // Arrange
    let context = setup_test_context();
    commit(&context, ROUTE, &[None]);

    // Act
    let reply = read_traced(&context, ROUTE);

    // Assert
    let read = decode_stream_read_payload(&decode_stream_success_data(&reply.payload));
    assert_eq!(read.records.len(), 1);
}

#[test]
fn should_answer_a_read_with_the_core_only_when_the_session_did_not_negotiate_it() {
    // Arrange
    let context = setup_test_context();
    commit(&context, ROUTE, &[Some(TRACE)]);
    let with_field = read_traced(&context, ROUTE);
    let (kind, payload) = extract_single_tlv_field(&build_stream_read_with_limit(ROUTE, 0, 10));

    // Act
    let reply = request(&context, ROUTE, kind, payload);

    // Assert
    assert_eq!(reply, core(&with_field));
}

#[test]
fn should_keep_the_trace_contexts_of_commits_that_share_a_storage_commit() {
    // Arrange
    let context = setup_test_context();
    let first = append(&context, ROUTE, &[Some(TRACE)]);
    let second = append(&context, OTHER, &[Some(OTHER_TRACE)]);

    // Act
    run_queued(
        &context,
        &[
            (ROUTE, build_stream_commit(first, 1)),
            (OTHER, build_stream_commit(second, 1)),
        ],
    );

    // Assert
    let first = read_traced(&context, ROUTE);
    let second = read_traced(&context, OTHER);
    assert!(first.payload.ends_with(&listed(&[(0, TRACE)])));
    assert!(second.payload.ends_with(&listed(&[(0, OTHER_TRACE)])));
}

#[test]
fn should_notify_with_the_first_trace_context_of_a_commit() {
    // Arrange
    let context = setup_test_context();
    let subscriber = subscribe(&context);

    // Act
    commit(&context, ROUTE, &[None, Some(TRACE), Some(OTHER_TRACE)]);

    // Assert
    let frames = subscriber.drain_after_count(1, Duration::from_secs(2));
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].msg_type.as_u16(), NOTIFY);
    assert!(frames[0].payload.ends_with(&field(TRACE)));
}

#[test]
fn should_keep_the_trace_context_of_the_accepted_append_after_a_refused_one() {
    // Arrange
    let context = setup_test_context();
    let session = append(&context, ROUTE, &[Some(TRACE)]);
    let repeated = build_stream_append(session, 0, b"placed");

    // Act
    let refused = request_traced(&context, ROUTE, &repeated, Some(OTHER_TRACE));

    // Assert
    assert_ne!(refused.payload[0], 0);
    let (kind, payload) = extract_single_tlv_field(&build_stream_commit(session, 1));
    request(&context, ROUTE, kind, payload);
    let reply = read_traced(&context, ROUTE);
    assert!(reply.payload.ends_with(&listed(&[(0, TRACE)])));
}
