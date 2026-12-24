//! A projector replays a source stream while many operational workloads write,
//! all in one route family (#599).
//!
//! Run it with another storage memory budget, in MiB or `default`:
//! `FITZ_REPLAY_MEMORY_BUDGET_MIB=64 cargo test -p fitz-e2e --test stream_e2e replay_workload`

use super::common::*;
use fitz::protocol::error_codes::decode_error_body;
use fitz_e2e::testkit::TestClient;
use std::collections::HashMap;

const BUDGET_ENV: &str = "FITZ_REPLAY_MEMORY_BUDGET_MIB";
/// The budget this workload runs within. The issue asks for a documented one;
/// 256 MiB is what the tuning guide recommends for cloud storage.
const PROMISED_BUDGET_MIB: usize = 256;

const SOURCE: &str = "stream://replay/source/events";
const PROJECTION: &str = "kv://replay/projection/permissions";
const SOURCE_EVENTS: u64 = 824;
/// Source events per projector batch, and per commit that seeds the source.
const BATCH: u64 = 16;
const PROJECTION_ROWS: u64 = 4;

const CONNECTIONS: usize = 8;
/// Workloads per connection, 256 in all. A connection may have 64 requests
/// waiting for an answer.
const WORKLOADS_PER_CONNECTION: usize = 32;
const ROUNDS: u64 = 4;
const EVENTS_PER_COMMIT: u64 = 2;

const SYNC: u8 = 1;
const BUFFERED: u8 = 0;
const READ_WRITE: u8 = 1;
/// A hang guard only. It is above the 30 seconds a commit may wait for storage.
const REQUEST_TIMEOUT_MS: u64 = 90_000;

/// The issue gives no payload sizes: 1 KiB for most events, 16 KiB for each
/// eighth one. The content names the stream and the offset.
fn event_body(stream: u64, offset: u64) -> Vec<u8> {
    let size = if (stream + offset).is_multiple_of(8) {
        16 * 1024
    } else {
        1024
    };
    let mut body = [stream.to_be_bytes(), offset.to_be_bytes()].concat();
    body.resize(size, 0x5a);
    body
}

fn workload_stream(workload: usize) -> String {
    format!("stream://replay/workloads/w{workload}")
}

fn workload_table(workload: usize) -> String {
    format!("kv://replay/workloads/w{workload}")
}

fn commit_frame(session: u64) -> Vec<u8> {
    let mut payload = session.to_be_bytes().to_vec();
    payload.push(SYNC);
    let mut builder = FrameBuilder::new();
    builder.encode_field(602, &payload);
    builder.build()
}

fn correlation(frame: &[u8]) -> u64 {
    FrameParser::new(frame)
        .header()
        .and_then(|header| header.correlation)
        .expect("a correlated message")
        .get()
}

/// Send all frames, then collect their answers in request order. Every request
/// must succeed.
async fn all_succeed(client: &mut TestClient, frames: &[Vec<u8>], what: &str) -> Vec<Vec<u8>> {
    let mut waiting = HashMap::new();
    for (index, frame) in frames.iter().enumerate() {
        waiting.insert(correlation(frame), index);
        client.send_frame(frame).await.expect("send request");
    }
    let mut answers = vec![Vec::new(); frames.len()];
    while !waiting.is_empty() {
        let response = client
            .recv_frame(REQUEST_TIMEOUT_MS)
            .await
            .unwrap_or_else(|error| panic!("{what} got no answer: {error}"));
        let index = waiting
            .remove(&correlation(&response))
            .expect("an answer to a waiting request");
        let (_, value) = FrameParser::new(&response)
            .next_field()
            .expect("a response message");
        assert!(
            value.first() == Some(&0),
            "{what} was refused: {:?}",
            decode_error_body(&value)
        );
        answers[index] = value;
    }
    answers
}

async fn begin_sessions(client: &mut TestClient, routes: &[String]) -> Vec<u64> {
    let frames: Vec<_> = routes
        .iter()
        .map(|route| build_stream_begin(route))
        .collect();
    all_succeed(client, &frames, "BEGIN")
        .await
        .iter()
        .map(|answer| parse_stream_session_id(answer).expect("session id"))
        .collect()
}

/// One KV transaction per table, writing `rows`.
async fn write_rows(client: &mut TestClient, tables: &[String], rows: &[(String, Vec<u8>)]) {
    let frames: Vec<_> = tables
        .iter()
        .map(|table| build_kv_begin(table, READ_WRITE))
        .collect();
    let transactions: Vec<u64> = all_succeed(client, &frames, "KV BEGIN")
        .await
        .iter()
        .map(|answer| parse_kv_tx_id(answer).expect("transaction id"))
        .collect();
    for (key, value) in rows {
        let frames: Vec<_> = transactions
            .iter()
            .zip(tables)
            .map(|(tx, table)| build_kv_put(*tx, table, key.as_bytes(), value))
            .collect();
        all_succeed(client, &frames, "KV PUT").await;
    }
    let frames: Vec<_> = transactions
        .iter()
        .zip(tables)
        .map(|(tx, table)| build_kv_commit(*tx, table, BUFFERED))
        .collect();
    all_succeed(client, &frames, "KV COMMIT").await;
}

/// Append and commit `count` events of one stream from `offset` on.
async fn commit_events(client: &mut TestClient, route: &str, stream: u64, offset: u64, count: u64) {
    let session = begin_sessions(client, &[route.to_owned()]).await[0];
    let frames: Vec<_> = (offset..offset + count)
        .map(|offset| build_stream_append(session, offset, &event_body(stream, offset)))
        .collect();
    all_succeed(client, &frames, "APPEND").await;
    all_succeed(client, &[commit_frame(session)], "COMMIT").await;
}

async fn seed_source(client: &mut TestClient) {
    let mut offset = 0;
    while offset < SOURCE_EVENTS {
        let count = BATCH.min(SOURCE_EVENTS - offset);
        commit_events(client, SOURCE, 0, offset, count).await;
        offset += count;
    }
}

/// Replay the source in batches, writing a few rows and a checkpoint for each.
async fn project(client: &mut TestClient) -> u64 {
    let mut offset = 0;
    loop {
        let read = build_stream_read_with_options(SOURCE, offset, BATCH, None);
        let response = client
            .request(&read, REQUEST_TIMEOUT_MS)
            .await
            .expect("READ the source");
        let records = parse_stream_read_response(&response).records;
        if records.is_empty() {
            return offset;
        }
        offset += u64::try_from(records.len()).expect("a batch");
        let mut rows: Vec<_> = (0..PROJECTION_ROWS)
            .map(|row| (format!("permission/{offset}/{row}"), vec![0x6b; 1024]))
            .collect();
        rows.push(("checkpoint".to_owned(), offset.to_be_bytes().to_vec()));
        write_rows(client, &[PROJECTION.to_owned()], &rows).await;
    }
}

/// Small aggregate commits and KV writes for the workloads of one connection,
/// all of them with a request waiting at the same time.
async fn operate(client: &mut TestClient, first: usize) {
    let workloads = first..first + WORKLOADS_PER_CONNECTION;
    let streams: Vec<_> = workloads.clone().map(workload_stream).collect();
    let tables: Vec<_> = workloads.clone().map(workload_table).collect();
    for round in 0..ROUNDS {
        let sessions = begin_sessions(client, &streams).await;
        let start = round * EVENTS_PER_COMMIT;
        for offset in start..start + EVENTS_PER_COMMIT {
            let frames: Vec<_> = sessions
                .iter()
                .zip(workloads.clone())
                .map(|(session, workload)| {
                    let stream = u64::try_from(workload).expect("workload") + 1;
                    build_stream_append(*session, offset, &event_body(stream, offset))
                })
                .collect();
            all_succeed(client, &frames, "APPEND").await;
        }
        let frames: Vec<_> = sessions
            .iter()
            .map(|session| commit_frame(*session))
            .collect();
        all_succeed(client, &frames, "COMMIT").await;
        write_rows(
            client,
            &tables,
            &[(format!("state/{round}"), vec![0x73; 1024])],
        )
        .await;
    }
}

async fn read_bodies(client: &mut TestClient, route: &str) -> Vec<Vec<u8>> {
    let mut bodies = Vec::new();
    let mut offset = 0;
    loop {
        let read = build_stream_read_with_options(route, offset, BATCH, None);
        let response = client
            .request(&read, REQUEST_TIMEOUT_MS)
            .await
            .expect("READ a stream");
        let page = parse_stream_read_response(&response);
        let has_more = page.cursor.has_more;
        for record in page.records {
            offset = record.resource_offset + 1;
            bodies.push(record.body);
        }
        if !has_more {
            return bodies;
        }
    }
}

/// Whether the stream holds exactly its `count` confirmed events.
async fn holds(client: &mut TestClient, route: &str, stream: u64, count: u64) -> bool {
    let expected: Vec<_> = (0..count)
        .map(|offset| event_body(stream, offset))
        .collect();
    read_bodies(client, route).await == expected
}

/// Run the replay beside the workloads with a storage memory budget, `None` for
/// the broker's default. Panics at the first refused request. Returns the
/// streams that do not hold exactly their confirmed events.
async fn replay_beside_workloads(memory_budget_mib: Option<usize>) -> Vec<String> {
    let directory = TempDir::new().expect("tempdir");
    let server = TestServer::start_with_local_storage_and_memory_budget(
        directory.path().to_string_lossy().into_owned(),
        memory_budget_mib.map(|mib| mib * 1024 * 1024),
    )
    .await
    .expect("start broker");
    let mut projector = server.connect().await.expect("connect projector");
    seed_source(&mut projector).await;
    let mut clients = Vec::new();
    for _ in 0..CONNECTIONS {
        clients.push(server.connect().await.expect("connect workloads"));
    }

    let operations = futures_util::future::join_all(
        clients
            .iter_mut()
            .enumerate()
            .map(|(index, client)| operate(client, index * WORKLOADS_PER_CONNECTION)),
    );
    let (projected, _) = tokio::join!(project(&mut projector), operations);
    assert_eq!(
        projected, SOURCE_EVENTS,
        "the projector replays every event"
    );

    let mut differing = Vec::new();
    if !holds(&mut projector, SOURCE, 0, SOURCE_EVENTS).await {
        differing.push(SOURCE.to_owned());
    }
    for workload in 0..CONNECTIONS * WORKLOADS_PER_CONNECTION {
        let route = workload_stream(workload);
        let stream = u64::try_from(workload).expect("workload") + 1;
        if !holds(&mut projector, &route, stream, ROUNDS * EVENTS_PER_COMMIT).await {
            differing.push(route);
        }
    }
    server.shutdown().await.expect("shutdown broker");
    differing
}

/// The promised budget, unless the environment asks for another one.
fn memory_budget_mib() -> Option<usize> {
    match std::env::var(BUDGET_ENV) {
        Err(_) => Some(PROMISED_BUDGET_MIB),
        Ok(value) if value == "default" => None,
        Ok(value) => Some(value.parse().expect("a budget in MiB or `default`")),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_store_every_confirmed_event_of_a_replay_beside_256_workloads() {
    // Arrange
    let budget = memory_budget_mib();

    // Act
    let differing = replay_beside_workloads(budget).await;

    // Assert
    assert_eq!(differing, Vec::<String>::new(), "budget {budget:?} MiB");
}
