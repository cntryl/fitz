//! What the broker hands to the OpenTelemetry trace exporter.

use fitz_core::observability::OPERATION_SPAN_TARGET;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry_sdk::trace::{Sampler, SdkTracer};
use std::cell::RefCell;
use std::time::SystemTime;
use tracing::{span, Subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{
    filter::{filter_fn, FilterExt},
    layer::{Context, Filter},
    registry::LookupSpan,
    EnvFilter, Layer,
};

fn is_midge_telemetry(metadata: &tracing::Metadata<'_>) -> bool {
    metadata.target().starts_with("cntryl_midge") && metadata.name().starts_with("midge.")
}

thread_local! {
    /// Request storage commits that have finished on this thread and are
    /// waiting for their operation to leave it.
    static FINISHED_COMMITS: RefCell<Vec<(opentelemetry::Context, SystemTime)>> =
        const { RefCell::new(Vec::new()) };
}

/// Ends the storage commit spans of requests.
///
/// The storage engine keeps a clone of the last `midge.commit` span of each
/// column family until its next flush, and a span is otherwise exported only
/// when its last clone is dropped. The commit is ended when its operation
/// leaves the thread, after the engine has recorded the commit's result, and
/// keeps the time the commit itself returned. Must run before the exporting
/// layer in the same filter, while the commit's context is still current.
struct EndRequestCommits;

impl<S> Layer<S> for EndRequestCommits
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_exit(&self, id: &span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if span.metadata().target() == OPERATION_SPAN_TARGET {
            for (commit, finished_at) in FINISHED_COMMITS.take() {
                commit.span().end_with_timestamp(finished_at);
            }
        } else if span.name() == "midge.commit"
            && span
                .scope()
                .skip(1)
                .any(|parent| parent.metadata().target() == OPERATION_SPAN_TARGET)
        {
            let commit = opentelemetry::Context::current();
            FINISHED_COMMITS.with_borrow_mut(|commits| commits.push((commit, SystemTime::now())));
        }
    }
}

fn end_now(span: &tracing::Span) {
    span.context().span().end();
}

/// Keep the caller's sampling decision; sample new traces at `ratio`.
#[must_use]
pub fn sampler(ratio: f64) -> Sampler {
    Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(ratio)))
}

/// The log formatter's filter: operation spans exist only for traces.
pub(super) fn log_filter<S>(env_filter: EnvFilter) -> impl Filter<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    env_filter.and(filter_fn(|metadata| {
        metadata.target() != OPERATION_SPAN_TARGET
    }))
}

/// Export spans passing `env_filter`, plus Midge's when `include_midge`.
///
/// Log events are not exported with their span, except Midge's own: broker
/// events name routes and other identifiers that spans must not carry. Source
/// location and target attributes are omitted; the thread is kept.
pub fn trace_layer<S>(
    tracer: SdkTracer,
    env_filter: EnvFilter,
    include_midge: bool,
) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fitz_core::observability::operation::set_span_end(end_now);
    let filter = env_filter
        .or(filter_fn(move |metadata| {
            include_midge && is_midge_telemetry(metadata)
        }))
        .and(filter_fn(|metadata| {
            !metadata.is_event() || metadata.target().starts_with("cntryl_midge")
        }));
    let export = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_location(false)
        .with_target(false)
        .with_threads(true);
    EndRequestCommits.and_then(export).with_filter(filter)
}
