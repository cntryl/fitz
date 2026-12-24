//! Per-request telemetry carried with an envelope through the synchronous
//! runtime.
//!
//! An [`Operation`] owns the server span of one client request. The span ends
//! when the response is queued for the client, or when the last holder of the
//! operation is dropped. A [`RequestContext`] pairs it with the caller's
//! `trace_context` value, which is passed through to live deliveries and stored
//! with queue messages and stream events even when the broker itself records no
//! spans.

use bytes::Bytes;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tracing::{field, Span};

static RECORD_ROUTES: AtomicBool = AtomicBool::new(false);
static SPAN_END: OnceLock<fn(&Span)> = OnceLock::new();

/// Whether concrete routes may be recorded on spans.
#[must_use]
pub fn record_routes() -> bool {
    RECORD_ROUTES.load(Ordering::Relaxed)
}

/// Set from `FITZ_OTEL_RECORD_ROUTES` at boot.
pub fn set_record_routes(enabled: bool) {
    RECORD_ROUTES.store(enabled, Ordering::Relaxed);
}

/// Install the exporter's way of ending a span while handles to it remain.
pub fn set_span_end(end: fn(&Span)) {
    let _ = SPAN_END.set(end);
}

/// End `span` now, with what it has recorded so far.
///
/// Dropping a `tracing` span does not end it while anything still holds a
/// clone, and the storage engine keeps the span of the last committer of each
/// column family until its next flush.
pub fn end_span(span: &Span) {
    if let Some(end) = SPAN_END.get() {
        end(span);
    }
}

/// How an operation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    /// Failed with a Fitz error code.
    Error(u16),
    /// The caller withdrew the request.
    Cancelled,
}

fn microseconds(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn record_outcome(span: &Span, outcome: &'static str, code: Option<u16>) {
    span.record("fitz.outcome", outcome);
    if let Some(code) = code {
        let code_text = code.to_string();
        span.record("fitz.error.code", code);
        span.record("error.type", code_text.as_str());
        span.record("otel.status_code", "ERROR");
    }
}

struct OperationState {
    span: Mutex<Option<Span>>,
    expects_reply: AtomicBool,
    handed_off: OnceLock<Instant>,
    dequeued: AtomicBool,
    response_bytes: AtomicU64,
    error_code: AtomicU64,
    commit_waits: AtomicU8,
}

impl Drop for OperationState {
    fn drop(&mut self) {
        let Some(span) = self.span.get_mut().take() else {
            return;
        };
        let code = u16::try_from(*self.error_code.get_mut())
            .ok()
            .filter(|code| *code != 0);
        let outcome = match code {
            Some(_) => "error",
            None if *self.expects_reply.get_mut() => "abandoned",
            None => "accepted",
        };
        record_outcome(&span, outcome, code);
        end_span(&span);
    }
}

/// Shared handle on the server span of one request.
#[derive(Clone)]
pub struct Operation(Arc<OperationState>);

impl Operation {
    /// Wrap a server span. `expects_reply` says whether a response ends it.
    #[must_use]
    pub fn new(span: Span, expects_reply: bool) -> Self {
        Self(Arc::new(OperationState {
            span: Mutex::new(Some(span)),
            expects_reply: AtomicBool::new(expects_reply),
            handed_off: OnceLock::new(),
            dequeued: AtomicBool::new(false),
            response_bytes: AtomicU64::new(0),
            error_code: AtomicU64::new(0),
            commit_waits: AtomicU8::new(0),
        }))
    }

    /// A response slot was taken: dropping without a reply means abandonment.
    pub fn expect_reply(&self) {
        self.0.expects_reply.store(true, Ordering::Relaxed);
    }

    /// The span, while the operation is still open.
    #[must_use]
    pub fn span(&self) -> Option<Span> {
        self.0.span.lock().clone()
    }

    /// Start the mailbox wait: the request is being handed to its domain.
    pub fn mark_handoff(&self) {
        let _ = self.0.handed_off.set(Instant::now());
    }

    /// Enter the span on the thread that does the work, recording the mailbox
    /// wait the first time.
    #[must_use]
    pub fn enter(&self) -> Option<tracing::span::EnteredSpan> {
        let span = self.span()?;
        if !self.0.dequeued.swap(true, Ordering::Relaxed) {
            if let Some(handed_off) = self.0.handed_off.get() {
                span.record("fitz.mailbox.wait_us", microseconds(handed_off.elapsed()));
            }
        }
        Some(span.entered())
    }

    /// Record how long a request was held before its storage commit started.
    pub fn record_commit_queue_wait(&self, wait: Duration) {
        if self.0.commit_waits.fetch_add(1, Ordering::Relaxed) == 0 {
            if let Some(span) = self.span() {
                span.record("fitz.commit_queue.wait_us", microseconds(wait));
            }
        }
    }

    pub fn record_route(&self, route: &str) {
        if record_routes() {
            if let Some(span) = self.span() {
                span.record("fitz.route", field::display(route));
            }
        }
    }

    /// Remember a failure for an operation that ends without a matched reply.
    pub fn note_error(&self, code: u16) {
        self.0.error_code.store(u64::from(code), Ordering::Relaxed);
    }

    /// Count the bytes of one response frame.
    pub fn add_response_bytes(&self, bytes: usize) {
        self.0
            .response_bytes
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// End the span with its final outcome.
    pub fn finish(&self, outcome: Outcome) {
        let Some(span) = self.0.span.lock().take() else {
            return;
        };
        span.record(
            "fitz.response.bytes",
            self.0.response_bytes.load(Ordering::Relaxed),
        );
        match outcome {
            Outcome::Ok => record_outcome(&span, "ok", None),
            Outcome::Error(code) => record_outcome(&span, "error", Some(code)),
            Outcome::Cancelled => record_outcome(&span, "cancelled", None),
        }
        end_span(&span);
    }
}

/// What a request envelope carries for tracing.
#[derive(Clone, Default)]
pub struct RequestContext {
    /// Absent when no trace exporter is listening.
    pub operation: Option<Operation>,
    /// The caller's validated `trace_context` field value, unaltered. Present
    /// only when the sending session negotiated the capability.
    pub trace_context: Option<Bytes>,
    /// Whether the answer may carry the stored `trace_context` of its messages
    /// or events: the request reads some, and its session negotiated the
    /// capability.
    pub accepts_trace_contexts: bool,
}

impl RequestContext {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.operation.is_none() && self.trace_context.is_none() && !self.accepts_trace_contexts
    }
}
