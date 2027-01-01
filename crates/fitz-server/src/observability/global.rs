/// Boot-time observability initialization
///
/// Handles:
/// - Tracing subscriber setup (text or JSON)
/// - OpenTelemetry OTLP exporter initialization
/// - Metrics collector creation and global setup
/// - Sampling rate configuration
use crate::observability::broker_metrics::export_broker_metrics;
use crate::observability::metrics::MetricsCollector;
use crate::observability::trace_layer::{log_filter, sampler, trace_layer};
use fitz_core::observability::operation::set_record_routes;
use once_cell::sync::OnceCell;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{global, KeyValue};
use opentelemetry_otlp::{MetricExporter, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    metrics::SdkMeterProvider, propagation::TraceContextPropagator, trace::SdkTracerProvider,
    Resource,
};
use std::sync::{Arc, Mutex};
use tracing_subscriber::{fmt, prelude::*, util::SubscriberInitExt, EnvFilter};
use uuid::Uuid;

pub use fitz_core::observability::global::*;

struct OtelProviders {
    tracer: SdkTracerProvider,
    meter: Option<SdkMeterProvider>,
}

static OTEL_PROVIDERS: OnceCell<Mutex<Vec<OtelProviders>>> = OnceCell::new();

/// Try to initialize observability, returning existing collector if already initialized.
///
/// This is safe to call multiple times (useful for tests).
/// Returns the existing collector if already initialized, or creates a new one.
///
/// # Errors
///
/// Returns an error if full observability initialization fails.
pub fn try_init_observability() -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    try_init_observability_with_defaults(None, None)
}

pub(crate) fn try_init_observability_with_defaults(
    default_log_level: Option<&str>,
    default_otel_enabled: Option<bool>,
) -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    // Check if already initialized
    if let Some(existing) = initialized_metrics() {
        return Ok(existing);
    }

    // Not initialized yet, call full init
    init_observability_with_defaults(default_log_level, default_otel_enabled)
}

/// Like [`try_init_observability`], but quiets known-noisy dependency logs
/// that are routine on every ephemeral test engine (see
/// [`TEST_QUIET_DEPENDENCY_DIRECTIVES`]). Used by the test harness only --
/// the production boot path keeps seeing every dependency `WARN`.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn try_init_test_observability(
) -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    if let Some(existing) = initialized_metrics() {
        return Ok(existing);
    }

    init_observability_with_options(None, None, false, true)
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn try_init_bench_observability(
) -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    // Benchmarks should emit only stress output unless explicitly opted into logs.
    if let Some(existing) = initialized_metrics() {
        return Ok(existing);
    }

    init_observability_with_options(Some("off"), Some(false), true, false)
}

/// Dependency directives layered on top of the default `warn` catch-all when
/// `quiet_test_dependencies` is set. `cntryl_midge` logs its routine
/// "primary lease acquired" storage-engine startup at `WARN`, which is
/// expected on every single ephemeral test engine and floods test/CI output
/// with nothing actionable -- quiet it to `error` for tests only. This never
/// applies to the production boot path (`init_observability`), so an actual
/// production storage warning still surfaces.
const TEST_QUIET_DEPENDENCY_DIRECTIVES: &str = "cntryl_midge=error";

fn default_env_filter(log_level: &str, quiet_test_dependencies: bool) -> EnvFilter {
    if log_level == "off" {
        EnvFilter::new("off")
    } else if quiet_test_dependencies {
        EnvFilter::new(format!(
            "fitz={log_level},{TEST_QUIET_DEPENDENCY_DIRECTIVES},warn"
        ))
    } else {
        EnvFilter::new(format!("fitz={log_level},warn"))
    }
}

fn meter_provider(endpoint: &str, resource: &Resource) -> Result<Option<SdkMeterProvider>, String> {
    if std::env::var("OTEL_METRICS_EXPORTER").as_deref() != Ok("otlp") {
        return Ok(None);
    }

    let exporter = MetricExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .map_err(|error| format!("Failed to init OTLP metric exporter: {error}"))?;
    Ok(Some(
        SdkMeterProvider::builder()
            .with_resource(resource.clone())
            .with_periodic_exporter(exporter)
            .build(),
    ))
}

fn build_otel_providers(endpoint: &str, resource: Resource) -> Result<OtelProviders, String> {
    let span_exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .map_err(|error| format!("Failed to init OTLP trace exporter: {error}"))?;
    let meter = meter_provider(endpoint, &resource)?;
    let tracer = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_sampler(sampler(
            std::env::var("FITZ_OTEL_SAMPLE_RATIO")
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .unwrap_or(1.0),
        ))
        .with_batch_exporter(span_exporter)
        .build();
    Ok(OtelProviders { tracer, meter })
}

fn resolve_env_filter(
    ignore_env_overrides: bool,
    log_level: &str,
    quiet_test_dependencies: bool,
) -> (EnvFilter, bool) {
    let explicit = if ignore_env_overrides {
        None
    } else {
        EnvFilter::try_from_default_env().ok()
    };
    let include_midge = explicit.is_none() && !quiet_test_dependencies && log_level != "off";
    (
        explicit.unwrap_or_else(|| default_env_filter(log_level, quiet_test_dependencies)),
        include_midge,
    )
}

fn service_identity() -> (String, String) {
    let instance_id =
        std::env::var("FITZ_SERVICE_INSTANCE_ID").unwrap_or_else(|_| Uuid::new_v4().to_string());
    let environment =
        std::env::var("FITZ_DEPLOYMENT_ENVIRONMENT").unwrap_or_else(|_| "unknown".to_string());
    (instance_id, environment)
}

/// Initialize observability (tracing, metrics, OTEL).
///
/// # Environment Variables
///
/// - `FITZ_LOG_FORMAT` (text|json): Logging format. Default: text
/// - `FITZ_LOG_LEVEL` (off|trace|debug|info|warn): Log level. Default: info
/// - `OTEL_ENABLED` (true|false): Enable OTLP export. Default: true
/// - `OTEL_EXPORTER_OTLP_ENDPOINT`: OTLP collector endpoint. Default: <http://localhost:4317>
/// - `OTEL_METRICS_EXPORTER=otlp`: Also export broker and Midge metrics to the OTLP endpoint.
/// - `FITZ_OTEL_RECORD_ROUTES` (true|false): record concrete routes on spans. Default: false
/// - `FITZ_METRICS_BIND_ADDR`: unauthenticated Prometheus bind address. Default: 127.0.0.1
/// - `FITZ_METRICS_PORT`: dedicated Prometheus listener port. Default: 9090
/// - `RUST_LOG`: Legacy env var for log filtering (takes precedence if set)
///
/// # Returns
///
/// `Arc<MetricsCollector>` that can be used throughout the application
///
/// # Errors
///
/// Returns an error if the OpenTelemetry exporter cannot be initialized.
pub fn init_observability() -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    init_observability_with_defaults(None, None)
}

fn init_observability_with_defaults(
    default_log_level: Option<&str>,
    default_otel_enabled: Option<bool>,
) -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    init_observability_with_options(default_log_level, default_otel_enabled, false, false)
}

fn init_observability_with_options(
    default_log_level: Option<&str>,
    default_otel_enabled: Option<bool>,
    ignore_env_overrides: bool,
    quiet_test_dependencies: bool,
) -> Result<Arc<MetricsCollector>, Box<dyn std::error::Error>> {
    set_record_routes(
        !ignore_env_overrides
            && std::env::var("FITZ_OTEL_RECORD_ROUTES").is_ok_and(|value| value == "true"),
    );

    // Detect logging format
    let log_format = std::env::var("FITZ_LOG_FORMAT")
        .unwrap_or_else(|_| "text".to_string())
        .to_lowercase();

    // Detect log level
    let log_level = if ignore_env_overrides {
        default_log_level.unwrap_or("info").to_string()
    } else {
        std::env::var("FITZ_LOG_LEVEL")
            .ok()
            .unwrap_or_else(|| default_log_level.unwrap_or("info").to_string())
    }
    .to_lowercase();

    // Build env filter (RUST_LOG takes precedence)
    let (env_filter, include_midge) =
        resolve_env_filter(ignore_env_overrides, &log_level, quiet_test_dependencies);

    // Derive service identity and environment metadata
    let (service_instance_id, deployment_environment) = service_identity();

    let fmt_layer = if log_format == "json" {
        fmt::layer()
            .json()
            .with_current_span(true)
            .with_target(true)
            .with_level(true)
            .boxed()
    } else {
        fmt::layer()
            .compact()
            .with_timer(fmt::time::SystemTime)
            .with_ansi(true)
            .with_writer(std::io::stderr)
            .with_target(true)
            .with_level(true)
            .with_file(false)
            .with_line_number(false)
            .boxed()
    };

    let otel_endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:4317".to_string());

    // Initialize OpenTelemetry OTLP exporter when enabled.
    let otel_enabled = if ignore_env_overrides {
        default_otel_enabled.unwrap_or(true)
    } else {
        std::env::var("OTEL_ENABLED")
            .ok()
            .and_then(|value| value.parse::<bool>().ok())
            .unwrap_or(default_otel_enabled.unwrap_or(true))
    };

    if otel_enabled {
        let resource = Resource::builder_empty()
            .with_attributes([
                KeyValue::new(
                    "service.name",
                    crate::observability::SERVICE_NAME.to_string(),
                ),
                KeyValue::new(
                    "service.version",
                    crate::observability::SERVICE_VERSION.to_string(),
                ),
                KeyValue::new("service.instance.id", service_instance_id.clone()),
                KeyValue::new(
                    crate::observability::ATTR_DEPLOYMENT_ENVIRONMENT,
                    deployment_environment.clone(),
                ),
            ])
            .build();

        let providers = build_otel_providers(&otel_endpoint, resource)?;
        global::set_text_map_propagator(TraceContextPropagator::new());
        global::set_tracer_provider(providers.tracer.clone());
        if let Some(provider) = &providers.meter {
            global::set_meter_provider(provider.clone());
            export_broker_metrics(
                &metrics(),
                provider.meter(crate::observability::SERVICE_NAME),
            );
        }
        let tracer = providers.tracer.tracer(crate::observability::SERVICE_NAME);
        OTEL_PROVIDERS
            .get_or_init(|| Mutex::new(Vec::new()))
            .lock()
            .expect("OpenTelemetry provider lock poisoned")
            .push(providers);

        tracing_subscriber::registry()
            .with(fmt_layer.with_filter(log_filter(env_filter.clone())))
            .with(trace_layer(tracer, env_filter, include_midge))
            .try_init()
            .ok();

        tracing::info!("OpenTelemetry enabled, exporting to: {}", otel_endpoint);
    } else {
        tracing_subscriber::registry()
            .with(fmt_layer.with_filter(log_filter(env_filter)))
            .try_init()
            .ok();

        tracing::info!("OpenTelemetry disabled");
    }

    let metrics_collector = metrics();

    Ok(metrics_collector)
}

/// Flush and stop OTLP exporters during broker teardown.
///
/// # Errors
///
/// Returns an error when the provider cannot flush or shut down.
pub(crate) fn shutdown_otel() -> Result<(), String> {
    let Some(providers) = OTEL_PROVIDERS.get() else {
        return Ok(());
    };
    let providers = providers
        .lock()
        .map_err(|_| "OpenTelemetry provider lock poisoned".to_string())
        .map(|mut providers| std::mem::take(&mut *providers))?;
    shutdown_otel_providers(providers)
}

fn shutdown_otel_providers(providers: Vec<OtelProviders>) -> Result<(), String> {
    let mut errors = Vec::new();
    for OtelProviders { tracer, meter } in providers {
        if let Err(error) = tracer.shutdown() {
            errors.push(format!("traces: {error}"));
        }
        if let Some(meter) = meter {
            if let Err(error) = meter.shutdown() {
                errors.push(format!("metrics: {error}"));
            }
        }
    }
    if !errors.is_empty() {
        return Err(format!(
            "OpenTelemetry provider shutdown failed: {}",
            errors.join("; ")
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{shutdown_otel_providers, OtelProviders};
    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry::trace::{Span, Tracer, TracerProvider as _};
    use opentelemetry_sdk::{
        error::OTelSdkResult,
        metrics::{
            data::ResourceMetrics, exporter::PushMetricExporter, PeriodicReader, SdkMeterProvider,
            Temporality,
        },
        trace::{SdkTracerProvider, SpanExporter},
    };
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };

    #[derive(Debug)]
    struct CountingExporter(Arc<AtomicUsize>);

    impl SpanExporter for CountingExporter {
        fn export(
            &self,
            batch: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
            self.0.fetch_add(batch.len(), Ordering::SeqCst);
            std::future::ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn should_export_buffered_spans_when_tracer_providers_shutdown() {
        // Arrange
        let exported_spans = Arc::new(AtomicUsize::new(0));
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_batch_exporter(CountingExporter(Arc::clone(&exported_spans)))
            .build();
        let tracer = provider.tracer("shutdown-test");
        tracer.start("buffered span").end();

        // Act
        tokio::task::spawn_blocking(move || {
            shutdown_otel_providers(vec![OtelProviders {
                tracer: provider,
                meter: None,
            }])
        })
        .await
        .expect("shutdown worker")
        .expect("provider shutdown");

        // Assert
        assert_eq!(exported_spans.load(Ordering::SeqCst), 1);
    }

    #[derive(Debug)]
    struct CommitMetricExporter(Arc<AtomicUsize>);

    impl PushMetricExporter for CommitMetricExporter {
        fn export(
            &self,
            metrics: &ResourceMetrics,
        ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
            let commit_metrics = metrics
                .scope_metrics()
                .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
                .filter(|metric| metric.name() == "midge.commit.duration")
                .count();
            self.0.fetch_add(commit_metrics, Ordering::SeqCst);
            std::future::ready(Ok(()))
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    #[test]
    fn should_export_midge_commit_metrics_when_otel_shuts_down() {
        // Arrange
        let exported = Arc::new(AtomicUsize::new(0));
        let reader = PeriodicReader::builder(CommitMetricExporter(Arc::clone(&exported)))
            .with_interval(Duration::from_secs(3600))
            .build();
        let meter = SdkMeterProvider::builder().with_reader(reader).build();
        let options = OpenOptions::in_memory()
            .otel_meter(meter.meter("cntryl-midge"))
            .build()
            .unwrap();
        let mut store = Engine::open(options).unwrap();
        let family = store.create_column_family("test").unwrap();
        let mut txn = store
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .unwrap();
        txn.put(b"key".to_vec(), b"value".to_vec(), None).unwrap();
        txn.commit(WriteOptions::strict()).unwrap();
        store.shutdown(Duration::from_secs(5)).unwrap();

        // Act
        shutdown_otel_providers(vec![OtelProviders {
            tracer: SdkTracerProvider::builder().build(),
            meter: Some(meter),
        }])
        .unwrap();

        // Assert
        assert_eq!(exported.load(Ordering::SeqCst), 1);
    }
}
