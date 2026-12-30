//! Compare the original READ path and registered filters over TCP.
use bytes::Bytes;
use fitz::domains::stream::{StreamFilterClause, StreamFilterSet};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire3::extensions::{
    encode_capability_ids, encode_payload, ExtensionDirection, ExtensionField,
    CAPABILITY_IDS_FIELD_ID, CONNECT_MESSAGE_TYPE,
};
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use fitz_e2e::testkit::transport::{connect_body, TestClient, TestServer};
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

const PROCESSORS: usize = 857;
const EXCLUSIONS: usize = 1_670;
const SAMPLES: usize = PROCESSORS * 12;
const ROUTE: &str = "stream://filter-bench/events/orders";
const SELECTOR: &str = "stream://*/events/*";

fn frame(id: u16, mut payload: PayloadEncoder) -> Bytes {
    encode_message(
        id,
        HeaderFlags::none(),
        NonZeroU64::new(1),
        &payload.finish(),
    )
    .into()
}

async fn request(client: &mut TestClient, request: Bytes) -> Bytes {
    let response = client.request_bytes(request, 5_000).await.unwrap();
    let (_, payload) = decode_message(&response, u32::MAX).unwrap();
    assert_eq!(payload.first(), Some(&0), "{payload:?}");
    response
}

async fn connect(server: &TestServer, use_filters: bool) -> TestClient {
    let mut client = server.connect().await.unwrap();
    let ids: &[u32] = if use_filters { &[7] } else { &[] };
    let capabilities = encode_capability_ids(ids).unwrap();
    let body = connect_body("", "stream-filter-bench");
    let payload = encode_payload(
        &body,
        CONNECT_MESSAGE_TYPE,
        ExtensionDirection::ClientToBroker,
        &[ExtensionField {
            field_id: CAPABILITY_IDS_FIELD_ID,
            value: &capabilities,
        }],
    )
    .unwrap();
    let message = encode_message(
        CONNECT_MESSAGE_TYPE,
        HeaderFlags::extensions_present(),
        None,
        payload.value.as_ref(),
    );
    client.send_frame(&message).await.unwrap();
    client
}

async fn seed(client: &mut TestClient) {
    let mut begin = PayloadEncoder::new();
    begin.put_string(ROUTE);
    begin.put_u8(0);
    let response = request(client, frame(600, begin)).await;
    let (_, payload) = decode_message(&response, u32::MAX).unwrap();
    let session_id = u64::from_be_bytes(payload[1..9].try_into().unwrap());
    for offset in 0..96 {
        let mut append = PayloadEncoder::new();
        append.put_u64(session_id);
        append.put_u64(offset);
        append.put_bytes(&[0x5A; 256]);
        append.put_u8(0);
        append.put_optional_string(Some("event.v2"));
        request(client, frame(601, append)).await;
    }
    let mut commit = PayloadEncoder::new();
    commit.put_u64(session_id);
    commit.put_u8(1);
    request(client, frame(602, commit)).await;
}

fn read(filter_field: &[u8], verb: u16) -> Bytes {
    let mut payload = PayloadEncoder::new();
    payload.put_string(SELECTOR);
    payload.put_u64(0);
    payload.put_u64(48);
    payload.put_optional_u64(None);
    payload.put_raw(filter_field);
    frame(verb, payload)
}

fn inline(encoding: &[u8]) -> Bytes {
    let mut field = PayloadEncoder::new();
    field.put_u8(1);
    field.put_bytes(encoding);
    read(&field.finish(), 604)
}

fn exclusion_filter(processor: usize) -> Vec<u8> {
    StreamFilterSet {
        clauses: (0..EXCLUSIONS)
            .map(|version| {
                StreamFilterClause::NotEquals(format!(
                "bench.events.processor.{processor:04}.projection{version:04}.excluded-version.v1"
            ))
            })
            .collect(),
    }
    .encode()
}

async fn install(client: &mut TestClient, encoding: &[u8]) -> ([u8; 16], usize) {
    let mut registration = PayloadEncoder::new();
    registration.put_bytes(encoding);
    let registration = frame(611, registration);
    let wire_bytes = registration.len() + 4;
    let response = request(client, registration).await;
    let (_, payload) = decode_message(&response, u32::MAX).unwrap();
    (payload[6..].try_into().unwrap(), wire_bytes)
}

fn report(label: &str, samples: &mut [Duration], elapsed: Duration) {
    samples.sort_unstable();
    let p50 = samples[samples.len() / 2].as_micros();
    let p99 = samples[(samples.len() * 99).div_ceil(100) - 1].as_micros();
    let operations = f64::from(u32::try_from(samples.len()).unwrap());
    println!(
        "{label}: {:.0} ops/s, p50={p50}µs, p99={p99}µs",
        operations / elapsed.as_secs_f64()
    );
}

async fn measure(client: &mut TestClient, reads: &[Bytes], label: &str) {
    for message in reads.iter().take(128) {
        request(client, message.clone()).await;
    }
    let mut samples = Vec::with_capacity(SAMPLES);
    let started = Instant::now();
    for message in reads.iter().cycle().take(SAMPLES) {
        let sample = Instant::now();
        request(client, message.clone()).await;
        samples.push(sample.elapsed());
    }
    report(label, &mut samples, started.elapsed());
}

async fn run() {
    let use_filters = !std::env::args().any(|arg| arg == "--legacy");
    let server = TestServer::start().await.unwrap();
    let mut client = connect(&server, use_filters).await;
    seed(&mut client).await;
    let plain = [read(&[0], 604)];
    let small = [inline(
        &StreamFilterSet {
            clauses: vec![StreamFilterClause::NotEquals("event.v1".into())],
        }
        .encode(),
    )];
    if use_filters {
        let mut cold = Vec::with_capacity(PROCESSORS);
        let mut inline_reads = Vec::with_capacity(PROCESSORS);
        let mut referenced = Vec::with_capacity(PROCESSORS);
        let mut register_bytes = 0;
        for processor in 0..PROCESSORS {
            let encoding = exclusion_filter(processor);
            let start = Instant::now();
            let (handle, wire_bytes) = install(&mut client, &encoding).await;
            cold.push(start.elapsed());
            register_bytes += wire_bytes;
            inline_reads.push(inline(&encoding));
            referenced.push(read(&handle, 613));
        }
        let metrics = fitz_core::observability::global::metrics();
        let charged = metrics.gauge_get("fitz_stream_read_filter_charged_bytes");
        assert_eq!(
            metrics.gauge_get("fitz_stream_read_filters"),
            u64::try_from(PROCESSORS).unwrap()
        );
        println!("charged_filter_bytes={charged}");
        let elapsed = cold.iter().sum();
        report("cold register", &mut cold, elapsed);
        let inline_bytes = inline_reads[0].len() + 4;
        let referenced_bytes = referenced[0].len() + 4;
        assert!(referenced
            .iter()
            .all(|request| request.len() + 4 == referenced_bytes));
        println!("processors={PROCESSORS} exclusions={EXCLUSIONS} inline_bytes={inline_bytes} referenced_bytes={referenced_bytes} registration_total_bytes={register_bytes}");
        measure(&mut client, &inline_reads, "inline large").await;
        measure(&mut client, &referenced, "referenced warm").await;
    }
    for _ in 0..3 {
        measure(&mut client, &plain, "legacy unfiltered").await;
        measure(&mut client, &small, "legacy small filter").await;
    }
    client.close().await.unwrap();
    server.shutdown().await.unwrap();
}

fn main() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(run());
}
