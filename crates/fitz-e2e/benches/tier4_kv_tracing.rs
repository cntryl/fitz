//! Cost of operation spans on a KV transaction (BEGIN, PUT, COMMIT) over TCP.
//!
//! Run once per mode, chosen by `FITZ_BENCH_TRACING`: `off` (default, no
//! subscriber), `on` (every trace sampled) or `sampled` (one trace in ten).
//! Spans go through the batch processor to an exporter that discards them.

#[path = "tier4_kv_support.rs"]
mod tier4_kv_support;
use crate::tier4_kv_support::measure_transport;
use crate::tier4_support::{StorageProfile, TransportKind};
use cntryl_stress::{stress, StressContext};
use fitz::observability::trace_layer::{sampler, trace_layer};
use fitz_core::testkit::operations as tier4_support;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
use tracing_subscriber::{layer::SubscriberExt, EnvFilter};

#[derive(Debug)]
struct Discard;

impl SpanExporter for Discard {
    fn export(
        &self,
        _batch: Vec<SpanData>,
    ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        std::future::ready(Ok(()))
    }
}

/// Install the mode's subscriber before the broker starts.
fn install_tracing() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        let ratio = match std::env::var("FITZ_BENCH_TRACING").as_deref() {
            Ok("on") => 1.0,
            Ok("sampled") => 0.1,
            _ => return,
        };
        let provider = SdkTracerProvider::builder()
            .with_sampler(sampler(ratio))
            .with_batch_exporter(Discard)
            .build();
        let subscriber = tracing_subscriber::registry().with(trace_layer(
            provider.tracer("fitz"),
            EnvFilter::new("fitz=info,warn"),
            true,
        ));
        tracing::subscriber::set_global_default(subscriber).expect("bench subscriber");
    });
}

#[stress(tier = 4)]
fn should_measure_memory_tcp_kv_transaction_tracing_overhead(ctx: &mut StressContext) {
    install_tracing();
    measure_transport(
        ctx,
        StorageProfile::Memory,
        TransportKind::Tcp,
        "memory_tcp_kv_transaction_tracing",
    );
}

cntryl_stress::stress_main!();
