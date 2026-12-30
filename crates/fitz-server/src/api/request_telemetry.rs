// LAYER: API
//! The server span of each client request, and the caller's trace context.

use crate::protocol::mux::ChannelMessage;
use bytes::Bytes;
use fitz_core::observability::operation::{Operation, RequestContext};
use fitz_core::observability::OPERATION_SPAN_TARGET;
use fitz_core::runtime::Envelope;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TraceContextExt;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use tracing::{field::Empty, Instrument};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// Largest accepted `trace_context` field value.
const MAX_TRACE_CONTEXT_BYTES: usize = 1_024;

tokio::task_local! {
    static REQUEST: Arc<RequestContext>;
}

/// The context of the request being handled by this task.
pub(crate) fn current() -> Option<Arc<RequestContext>> {
    REQUEST.try_with(Arc::clone).ok()
}

/// Run ingress for one request with its context and span current.
pub(crate) async fn scope<F: Future>(context: Option<Arc<RequestContext>>, work: F) -> F::Output {
    let Some(context) = context else {
        return work.await;
    };
    match context.operation.as_ref().and_then(Operation::span) {
        Some(span) => REQUEST.scope(context, work.instrument(span)).await,
        None => REQUEST.scope(context, work).await,
    }
}

/// Give `envelope` the current request's telemetry and start its mailbox wait.
pub(crate) fn hand_off(envelope: &mut Envelope) {
    let Some(context) = current() else {
        return;
    };
    if let Some(operation) = &context.operation {
        operation.mark_handoff();
    }
    envelope.set_request_context(context);
}

/// Start the telemetry of one decoded client request. A malformed or oversized
/// trace context is ignored: the span starts a new trace, and nothing is passed
/// through or stored. `trace_context_negotiated` is the session's capability.
pub(crate) fn begin(
    message: &ChannelMessage,
    trace_context_negotiated: bool,
) -> Option<Arc<RequestContext>> {
    let entry = crate::protocol::manifest::client_entry(message.msg_type).ok()?;
    if entry.domain == "control" {
        return None;
    }
    let caller = message
        .trace_context
        .as_ref()
        .and_then(|value| Some((remote_context(value)?, value.clone())));
    let (parent, trace_context) = match caller {
        Some((parent, value)) => (Some(parent), Some(value)),
        None => (None, None),
    };
    let operation = operation(message, entry.domain, parent);
    let context = RequestContext {
        operation,
        trace_context,
        accepts_trace_contexts: trace_context_negotiated
            && answers_with_stored_records(message.msg_type.as_u16()),
    };
    (!context.is_empty()).then(|| Arc::new(context))
}

/// Queue RESERVE and Stream READ.
fn answers_with_stored_records(message_type: u16) -> bool {
    matches!(message_type, 202 | 604 | 613)
}

fn operation(
    message: &ChannelMessage,
    domain: &'static str,
    parent: Option<opentelemetry::Context>,
) -> Option<Operation> {
    let name = operation_name(message.msg_type.as_u16());
    let span = tracing::info_span!(
        target: OPERATION_SPAN_TARGET,
        parent: None,
        "fitz.operation",
        otel.name = Empty,
        otel.kind = "server",
        otel.status_code = Empty,
        fitz.domain = domain,
        fitz.operation = name,
        fitz.outcome = Empty,
        fitz.error.code = Empty,
        error.type = Empty,
        fitz.request.bytes = message.payload.len(),
        fitz.response.bytes = Empty,
        fitz.route.scheme = domain,
        fitz.route = Empty,
        fitz.mailbox.wait_us = Empty,
        fitz.commit_queue.wait_us = Empty,
    );
    if span.is_disabled() {
        return None;
    }
    span.record("otel.name", format!("fitz.{domain}.{name}").as_str());
    if let Some(parent) = parent {
        // Fails only without a trace layer, where there is nothing to join.
        let _ = span.set_parent(parent);
    }
    Some(Operation::new(span, false))
}

fn take_string<'a>(value: &mut &'a [u8]) -> Option<&'a str> {
    let (length, rest) = value.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    let (text, rest) = rest.split_at_checked(length)?;
    *value = rest;
    std::str::from_utf8(text).ok()
}

/// Decode `[string traceparent][string tracestate]` into a remote parent.
fn remote_context(value: &Bytes) -> Option<opentelemetry::Context> {
    if value.len() > MAX_TRACE_CONTEXT_BYTES {
        return None;
    }
    let mut rest = value.as_ref();
    let traceparent = take_string(&mut rest)?;
    let tracestate = take_string(&mut rest)?;
    if !rest.is_empty() {
        return None;
    }
    let mut carrier = HashMap::from([("traceparent".to_string(), traceparent.to_string())]);
    if !tracestate.is_empty() {
        carrier.insert("tracestate".to_string(), tracestate.to_string());
    }
    let context = TraceContextPropagator::new()
        .extract_with_context(&opentelemetry::Context::new(), &carrier);
    context.span().span_context().is_valid().then_some(context)
}

fn operation_name(message_type: u16) -> &'static str {
    match message_type {
        100 | 600 => "begin",
        101 | 602 => "commit",
        102 | 603 => "rollback",
        103 => "get",
        104 => "put",
        105 => "insert",
        106 => "delete",
        107 => "delete_range",
        108 => "scan",
        109 | 207 | 407 | 501 | 607 | 703 => "subscribe",
        110 | 208 | 408 | 502 | 608 | 704 => "unsubscribe",
        112 | 610 => "drop",
        113 => "get_batch",
        200 => "enqueue",
        202 => "reserve",
        203 => "extend",
        204 => "complete",
        210 => "nack",
        300 => "register_worker",
        301 => "unregister_worker",
        302 => "request",
        303 => "respond",
        304 | 701 => "cancel",
        400 => "acquire",
        401 => "renew",
        402 => "release",
        403 => "query",
        410 | 702 => "list",
        500 => "publish",
        503 => "unsubscribe_all",
        601 => "append",
        604 | 613 => "read",
        611 => "register_read_filter",
        612 => "release_read_filter",
        605 => "last",
        606 => "get_metadata",
        700 => "create",
        706 => "create_batch",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests;
