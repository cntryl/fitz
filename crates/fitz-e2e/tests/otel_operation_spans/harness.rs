use super::super::fixtures::transport::{
    build_connect_frame_with_jwt_and_capabilities, TestClient, TestServer,
};
use fitz::observability::trace_layer::{sampler, trace_layer};
use fitz::protocol::wire3::extensions::{encode_payload, ExtensionDirection, ExtensionField};
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tracing_subscriber::{layer::SubscriberExt, EnvFilter};

/// The broker's default log filter.
const DEFAULT_FILTER: &str = "fitz=info,warn";
pub const TRACE_CONTEXT: u32 = 5;

fn exporter() -> &'static InMemorySpanExporter {
    static EXPORTER: OnceLock<InMemorySpanExporter> = OnceLock::new();
    EXPORTER.get_or_init(|| {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_sampler(sampler(1.0))
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(trace_layer(
            provider.tracer("fitz"),
            EnvFilter::new(DEFAULT_FILTER),
            true,
        ));
        tracing::subscriber::set_global_default(subscriber).expect("install test subscriber");
        exporter
    })
}

/// Install the exporter before the broker starts, and forget earlier spans.
pub fn capture() {
    exporter().reset();
}

pub async fn server() -> TestServer {
    capture();
    TestServer::start().await.expect("start broker")
}

pub fn finished() -> Vec<SpanData> {
    exporter().get_finished_spans().expect("finished spans")
}

/// Spans end when the broker lets go of them, shortly after the reply.
pub async fn wait_for(description: &str, found: impl Fn(&[SpanData]) -> bool) -> Vec<SpanData> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let spans = finished();
        if found(&spans) {
            return spans;
        }
        assert!(
            Instant::now() < deadline,
            "no {description} in {:?}",
            spans.iter().map(|span| &span.name).collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

pub fn named<'a>(spans: &'a [SpanData], name: &str) -> Vec<&'a SpanData> {
    spans.iter().filter(|span| span.name == name).collect()
}

pub async fn one(name: &str) -> SpanData {
    let spans = wait_for(name, |spans| !named(spans, name).is_empty()).await;
    let matching = named(&spans, name);
    assert_eq!(matching.len(), 1, "one {name} span");
    matching[0].clone()
}

pub fn children<'a>(spans: &'a [SpanData], parent: &SpanData, name: &str) -> Vec<&'a SpanData> {
    named(spans, name)
        .into_iter()
        .filter(|span| span.parent_span_id == parent.span_context.span_id())
        .collect()
}

pub async fn connect(server: &TestServer, capabilities: &[u32]) -> TestClient {
    let mut client = TestClient::new(server.tcp_addr).await.expect("connect");
    client
        .send_frame(&build_connect_frame_with_jwt_and_capabilities(
            "",
            capabilities,
        ))
        .await
        .expect("send CONNECT");
    client
}

/// Send a request and return the response payload.
pub async fn call(client: &mut TestClient, frame: &[u8]) -> Vec<u8> {
    let response = client.request(frame, 5_000).await.expect("response");
    let (_, payload) = decode_message(&response, u32::MAX).expect("response frame");
    payload.to_vec()
}

/// The wire value `[string traceparent][string tracestate]`.
pub fn trace_value(traceparent: &str, tracestate: &str) -> Vec<u8> {
    let mut value = fitz::protocol::payload_codec::PayloadEncoder::new();
    value.put_string(traceparent);
    value.put_string(tracestate);
    value.finish()
}

/// Re-encode `frame` with a `trace_context` field.
pub fn with_trace(frame: &[u8], value: &[u8]) -> Vec<u8> {
    let (header, core) = decode_message(frame, u32::MAX).expect("request frame");
    let field = ExtensionField {
        field_id: if header.message_type == 200 { 2 } else { 1 },
        value,
    };
    let payload = encode_payload(
        core,
        header.message_type,
        ExtensionDirection::ClientToBroker,
        &[field],
    )
    .expect("trace field");
    encode_message(
        header.message_type,
        HeaderFlags::extensions_present(),
        header.correlation,
        &payload.value,
    )
}
