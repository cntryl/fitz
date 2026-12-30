//! Eight closed-loop writers plus three independent probes, at constant aggregate concurrency.
//! Run with `cargo bench -p fitz-e2e --features benchkit --bench tier4_connection_multiplexing`.
#[allow(clippy::wildcard_imports)] // Shared transport fixtures normally compile under cfg(test).
#[path = "../tests/fixtures/mod.rs"]
mod fixtures;
use fitz::domains::stream::{StreamFilterClause, StreamFilterSet};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire3::{
    header::{decode_message, encode_message, HeaderFlags},
    STREAM_READ_FILTER_CAPABILITY_ID,
};
use fitz::testkit::CommitProbe;
use fixtures::transport::{
    build_kv_begin, build_kv_get, build_stream_append, build_stream_begin, build_stream_read,
    parse_kv_tx_id, parse_stream_session_id, StreamConnector, TcpStreamConnector, TestServer,
    WsStreamConnector,
};
use futures_util::future::join_all;
use parking_lot::Mutex;
use serde_json::json;
use std::{
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};

const WRITERS: usize = 8;
const EXACT: &str = "stream://mux/events/seed";
const PERIOD: Duration = Duration::from_secs(2);

fn frame(kind: u16, body: &[u8]) -> Vec<u8> {
    encode_message(kind, HeaderFlags::none(), NonZeroU64::new(1), body)
}

async fn probes<C: StreamConnector>(client: &mut C) -> [Vec<u8>; 3] {
    let kv = client
        .request(&build_kv_begin("kv://mux/events/seed", 1), 5000)
        .await
        .unwrap();
    let tx = parse_kv_tx_id(decode_message(&kv, u32::MAX).unwrap().1).unwrap();
    let mut register = PayloadEncoder::new();
    register.put_bytes(
        &StreamFilterSet {
            clauses: vec![StreamFilterClause::NotEquals("skip".into())],
        }
        .encode(),
    );
    let response = client
        .request(&frame(611, &register.finish()), 5000)
        .await
        .unwrap();
    let (_, body) = decode_message(&response, u32::MAX).unwrap();
    assert_eq!(body.len(), 22, "registration {body:?}");
    let mut read = PayloadEncoder::new();
    read.put_string("stream://mux/events/*");
    read.put_u64(0);
    read.put_u64(4);
    read.put_optional_u64(None);
    read.put_raw(&body[6..]);
    read.put_optional_u64(None);
    read.put_optional_u64(None);
    [
        build_stream_read(EXACT, 0),
        frame(613, &read.finish()),
        build_kv_get(tx, "kv://mux/events/seed", b"key"),
    ]
}

#[derive(Default)]
struct Stats {
    saves: Vec<u128>,
    probes: [Vec<u128>; 3],
    peak: usize,
}

async fn issue(client: &mut impl StreamConnector, id: usize, mut frame: Vec<u8>) {
    frame[3..11].copy_from_slice(&(id as u64 + 1).to_be_bytes());
    client.send_frame(&frame).await.unwrap();
}

async fn drive<C: StreamConnector>(
    mut client: C,
    first: usize,
    count: usize,
    reads: &[Vec<u8>; 3],
    start: Instant,
) -> Stats {
    let mut stats = Stats::default();
    let mut started = [None; WRITERS + 3];
    let mut offset = [0; WRITERS];
    let mut sessions = [0; WRITERS];
    for (id, time) in started.iter_mut().enumerate().skip(first).take(count) {
        *time = Some(Instant::now());
        issue(
            &mut client,
            id,
            build_stream_begin(&format!("stream://mux/events/r{id}")),
        )
        .await;
    }
    loop {
        let pending = started.iter().flatten().count();
        if pending == 0 {
            break;
        }
        stats.peak = stats.peak.max(pending);
        let response = client.recv_frame(10000).await.expect("request timeout");
        let (header, body) = decode_message(&response, u32::MAX).unwrap();
        assert_eq!(
            body.first(),
            Some(&0),
            "unexpected error or BUSY {header:?} {body:?}"
        );
        let id = usize::try_from(header.correlation.unwrap().get() - 1).unwrap();
        if id >= WRITERS {
            stats.probes[id - WRITERS].push(started[id].take().unwrap().elapsed().as_micros());
            continue;
        }
        match header.message_type {
            600 => {
                sessions[id] = parse_stream_session_id(body).unwrap();
                issue(
                    &mut client,
                    id,
                    build_stream_append(sessions[id], offset[id], b"item"),
                )
                .await;
            }
            601 => {
                issue(
                    &mut client,
                    id,
                    fitz::benchkit::build_stream_commit(sessions[id], 1),
                )
                .await;
                if id == 0 {
                    for (n, read) in reads.iter().enumerate() {
                        if started[WRITERS + n].is_none() {
                            started[WRITERS + n] = Some(Instant::now());
                            issue(&mut client, WRITERS + n, read.clone()).await;
                        }
                    }
                }
            }
            602 => {
                stats
                    .saves
                    .push(started[id].take().unwrap().elapsed().as_micros());
                offset[id] += 1;
                if start.elapsed() < PERIOD {
                    started[id] = Some(Instant::now());
                    issue(
                        &mut client,
                        id,
                        build_stream_begin(&format!("stream://mux/events/r{id}")),
                    )
                    .await;
                }
            }
            _ => panic!("unexpected reply {header:?}"),
        }
    }
    stats
}

fn percentiles(mut data: Vec<u128>) -> [u128; 3] {
    data.sort_unstable();
    [50, 95, 99].map(|p| data[(data.len() * p).div_ceil(100) - 1])
}

fn process_sample() -> (Option<u64>, Option<usize>) {
    let pid = std::process::id().to_string();
    let ps = |args: &[&str]| {
        std::process::Command::new("ps")
            .args(args)
            .arg(&pid)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
    };
    let rss = ps(&["-o", "rss=", "-p"]).and_then(|s| s.trim().parse().ok());
    let threads = ps(&[
        if cfg!(target_os = "macos") {
            "-M"
        } else {
            "-L"
        },
        "-p",
    ])
    .map(|s| s.lines().count().saturating_sub(1));
    (rss, threads)
}

async fn sample<C: StreamConnector>(
    transport: &str,
    connections: usize,
    delay_ms: u64,
    sample: u32,
) {
    let server = TestServer::start_with_write_heavy_memory().await.unwrap();
    let mut clients = Vec::new();
    for _ in 0..connections {
        clients.push(
            C::connect_with_capabilities(&server, &[STREAM_READ_FILTER_CAPABILITY_ID])
                .await
                .unwrap(),
        );
    }
    let reads = probes(&mut clients[0]).await;
    let seed = clients[0]
        .request(&build_stream_begin(EXACT), 5000)
        .await
        .unwrap();
    let session = parse_stream_session_id(decode_message(&seed, u32::MAX).unwrap().1).unwrap();
    for frame in [
        build_stream_append(session, 0, b"seed"),
        fitz::benchkit::build_stream_commit(session, 1),
    ] {
        let response = clients[0].request(&frame, 5000).await.unwrap();
        assert_eq!(decode_message(&response, u32::MAX).unwrap().1[0], 0);
    }
    let storage = Arc::new(Mutex::new(Vec::new()));
    let timings = storage.clone();
    let probe = CommitProbe::install(move |elapsed| {
        let start = Instant::now();
        if delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
        timings.lock().push((elapsed + start.elapsed()).as_micros());
    });
    let count = WRITERS / connections;
    let start = Instant::now();
    let runs = join_all(
        clients
            .into_iter()
            .enumerate()
            .map(|(index, c)| drive(c, index * count, count, &reads, start)),
    )
    .await;
    let seconds = start.elapsed().as_secs_f64();
    let admission = probe.admission_waits();
    drop(probe);
    let (rss, threads) = process_sample();
    let mut total = Stats::default();
    for run in runs {
        total.peak += run.peak;
        total.saves.extend(run.saves);
        for (dest, source) in total.probes.iter_mut().zip(run.probes) {
            dest.extend(source);
        }
    }
    let saves = u32::try_from(total.saves.len()).unwrap();
    let transactions = u32::try_from(storage.lock().len()).unwrap();
    let [exact, broad, get] = total.probes.map(percentiles);
    println!(
        "{}",
        json!({"transport":transport,"connections":connections,"delay_ms":delay_ms,"sample":sample,
        "saves_per_s":f64::from(saves)/seconds,"saves":saves,"transactions":transactions,"mean_group":f64::from(saves)/f64::from(transactions),
        "save_us":percentiles(total.saves),"exact_us":exact,"registered_us":broad,"get_us":get,"storage_us":percentiles(storage.lock().clone()),
        "admission_us":percentiles(admission),"peak_pending":total.peak,"rss_kib":rss,"threads":threads,"errors":0})
    );
    server.shutdown().await.unwrap();
}

fn main() {
    fitz::benchkit::shared_bench_runtime().block_on(async {
        for delay in [0, 200] {
            for count in [1, 8] {
                for n in 1..=3 {
                    sample::<TcpStreamConnector>("tcp", count, delay, n).await;
                    sample::<WsStreamConnector>("ws", count, delay, n).await;
                }
            }
        }
    });
}
