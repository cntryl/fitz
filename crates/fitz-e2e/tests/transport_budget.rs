//! Busy sessions that hold all the transport bytes they can get, and the others
//! next to them, over real sessions with small limits.
//!
//! Requests wait behind a domain that takes none, or messages behind clients
//! that never read, until the busy side holds what the whole broker could hold
//! when all sessions had one limit.

mod fixtures;

use fitz::observability::metrics;
use fitz::protocol::error_codes::{decode_error_body, notice, protocol};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire2::header::{decode_message, encode_message, HeaderFlags};
use fitz_e2e::testkit::transport::generate_test_jwt;
use fitz_e2e::testkit::{scaled_test_timeout, TestServer};
use fixtures::transport::{
    build_connect_frame_with_jwt_and_capabilities, build_kv_begin, build_kv_commit,
    build_kv_get_batch, build_kv_put, build_lease_query, build_notice_publish,
    build_notice_subscribe, build_queue_enqueue, parse_kv_get_batch_response, parse_kv_response,
    parse_kv_tx_id, parse_notice_delivery, FrameReceivingConnector, NoticeConnector,
    TcpNoticeConnector as Tcp, TestConnectorClient, WsNoticeConnector as WebSocket,
};
use std::num::NonZeroU64;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const KIB: usize = 1024;
/// What one direction of a session may hold.
const SESSION_BYTES: usize = 128 * KIB;
/// What all sessions could hold together when they had one limit.
const SHARED_BYTES: usize = 1024 * KIB;
const TIMEOUT_MS: u64 = 20_000;
/// How long a test waits for the broker to get into a state. Queue answers a
/// request that waited for 60 seconds, so no test may stall it nearly that long.
const PATIENCE: Duration = Duration::from_secs(30);
const BUSY: &str = "busy";
const QUIET: &str = "quiet";

async fn start(session_bytes: usize) -> TestServer {
    let realms = [(BUSY, 1), (QUIET, 2)];
    TestServer::start_with_transport_limits(&realms, session_bytes, SHARED_BYTES)
        .await
        .expect("server")
}

/// CONNECT of a client that may send KV `GET_BATCH`.
fn connect_frame(realm: &str) -> Vec<u8> {
    build_connect_frame_with_jwt_and_capabilities(&generate_test_jwt(realm), &[3])
}

async fn connect<C: NoticeConnector>(server: &TestServer, realm: &str) -> C {
    let mut client = C::connect(server).await.expect("connect");
    let connect = connect_frame(realm);
    client.send_frame(&connect).await.expect("send CONNECT");
    query_lease(&mut client, realm).await;
    client
}

/// The code of the answer, or 0 for success.
fn code_of(answer: &[u8]) -> u16 {
    let (_, body) = decode_message(answer, u32::MAX).expect("message");
    if body[0] == 0 {
        0
    } else {
        decode_error_body(body).expect("error").0
    }
}

fn type_of(frame: &[u8]) -> u16 {
    decode_message(frame, u32::MAX)
        .expect("message")
        .0
        .message_type
}

/// A small request, which the broker must answer on the same connection.
async fn query_lease(client: &mut impl NoticeConnector, realm: &str) {
    let request = build_lease_query(&format!("lease://{realm}/area/free"));
    let answer = client.request(&request, TIMEOUT_MS).await;
    let answer = answer.expect("the session is still connected");
    assert_eq!((type_of(&answer), code_of(&answer)), (403, 0));
}

/// A frame of exactly `bytes`, so that busy sessions leave nothing free.
fn sized(bytes: usize, build: impl Fn(&[u8]) -> Vec<u8>) -> Vec<u8> {
    let payload = vec![7; bytes - build(&[]).len()];
    build(&payload)
}

fn enqueue(bytes: usize) -> Vec<u8> {
    sized(bytes, |payload| {
        build_queue_enqueue(&format!("queue://{BUSY}/area/jobs"), payload)
    })
}

fn publish(bytes: usize) -> Vec<u8> {
    sized(bytes, |payload| {
        build_notice_publish(&format!("notice://{BUSY}/news"), "", payload)
    })
}

fn acknowledged_publish(realm: &str, number: u64, payload: &[u8]) -> Vec<u8> {
    let mut body = PayloadEncoder::new();
    body.put_string(&format!("notice://{realm}/news"));
    body.put_bytes(payload);
    let correlation = NonZeroU64::new(number + 1);
    encode_message(
        500,
        HeaderFlags::ack_requested(),
        correlation,
        &body.finish(),
    )
}

/// The length and the byte of a payload that repeats one byte, instead of
/// kilobytes in the message of a failed test.
fn summary(payload: &[u8]) -> (usize, Option<u8>) {
    let first = payload.first().copied();
    let repeats = payload.iter().all(|byte| Some(*byte) == first);
    (payload.len(), first.filter(|_| repeats))
}

async fn subscribe<C: NoticeConnector>(server: &TestServer, realm: &str) -> C {
    let mut client: C = connect(server, realm).await;
    let request = build_notice_subscribe(&format!("notice://{realm}/news"));
    let answer = client.request(&request, TIMEOUT_MS).await.expect("answer");
    assert_eq!(code_of(&answer), 0);
    client
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_until_busy(server: &TestServer) {
    wait_until("the busy sessions fill the buffers", || {
        server.transport_bytes_held() >= SHARED_BYTES
    })
    .await;
}

/// What clients get that did nothing wrong while others hold all they can.
async fn assert_others_are_served(server: &TestServer, quiet: &mut Tcp, neighbour: &mut Tcp) {
    for _ in 0..10 {
        for (client, realm) in [(&mut *quiet, QUIET), (&mut *neighbour, BUSY)] {
            query_lease(client, realm).await;
            connect::<Tcp>(server, realm).await;
        }
    }
    let large = |realm| acknowledged_publish(realm, 0, &vec![7; 32 * KIB]);
    let quiet = quiet.request(&large(QUIET), TIMEOUT_MS).await;
    assert_eq!(code_of(&quiet.expect("the session is still connected")), 0);
    // Its family can be full, but then it is told so.
    let neighbour = neighbour.request(&large(BUSY), TIMEOUT_MS).await;
    let code = code_of(&neighbour.expect("the session is still connected"));
    assert!([0, protocol::ERR_BUSY].contains(&code), "{code}");
}

/// Reads until the answers to the requests that waited for the stalled domain.
async fn assert_answered(client: &mut Tcp, expected: usize) {
    let mut answers = 0;
    while answers < expected {
        let frame = client.recv_frame(TIMEOUT_MS).await;
        let frame = frame.expect("a busy session keeps its connection too");
        let code = code_of(&frame);
        match type_of(&frame) {
            200 => {
                assert!([0, protocol::ERR_BUSY].contains(&code), "{code}");
                answers += 1;
            }
            500 => assert_eq!(code, notice::ERR_BUSY),
            other => panic!("unexpected message {other}"),
        }
    }
}

#[tokio::test]
async fn should_serve_everybody_else_while_requests_pile_up_behind_a_stalled_family() {
    // Arrange
    const REQUESTS: usize = 7;
    let server = start(SESSION_BYTES).await;
    let mut quiet = connect(&server, QUIET).await;
    let mut neighbour = connect(&server, BUSY).await;
    let stalled = server.stall_domain("queue").expect("queue");
    let mut busy: Vec<Tcp> = Vec::new();
    for _ in 0..12 {
        busy.push(connect(&server, BUSY).await);
    }

    // Act
    for client in &mut busy {
        for _ in 0..REQUESTS {
            client.send_frame(&enqueue(16 * KIB)).await.expect("send");
        }
    }
    wait_until_busy(&server).await;

    // Assert
    assert_others_are_served(&server, &mut quiet, &mut neighbour).await;
    drop(stalled);
    for client in &mut busy {
        assert_answered(client, REQUESTS).await;
    }
    wait_until("nothing is held", || server.transport_bytes_held() == 0).await;
}

/// Ten clients publish more than the broker takes, without reading or waiting.
async fn publish_without_pause(session_bytes: usize) {
    let server = start(session_bytes).await;
    let mut quiet = connect(&server, QUIET).await;
    let mut neighbour = connect(&server, BUSY).await;
    let stalled = server.stall_domain("queue").expect("queue");
    let mut publishers: Vec<Tcp> = Vec::new();
    for _ in 0..10 {
        publishers.push(connect(&server, BUSY).await);
    }
    for client in &mut publishers {
        // The publishes wait behind this request, as they do behind a slow one.
        client.send_frame(&enqueue(16 * KIB)).await.expect("send");
        for _ in 0..session_bytes / KIB {
            client.send_frame(&publish(KIB)).await.expect("send");
        }
    }
    wait_until_busy(&server).await;

    assert_others_are_served(&server, &mut quiet, &mut neighbour).await;
    drop(stalled);
    for publisher in &mut publishers {
        assert_answered(publisher, 1).await;
        query_after_publishes(publisher).await;
    }
}

/// The publisher itself also keeps its connection, and is served again as soon as
/// its publishes have left the buffers. Until then it can be told BUSY.
async fn query_after_publishes(publisher: &mut impl NoticeConnector) {
    let request = build_lease_query(&format!("lease://{BUSY}/area/free"));
    publisher.send_frame(&request).await.expect("send");
    loop {
        let frame = publisher.recv_frame(TIMEOUT_MS).await;
        let frame = frame.expect("a publisher keeps its connection");
        match (type_of(&frame), code_of(&frame)) {
            (403, 0) => break,
            (403, protocol::ERR_BUSY) => publisher.send_frame(&request).await.expect("send"),
            (500, notice::ERR_BUSY) => {}
            other => panic!("unexpected answer {other:?}"),
        }
    }
}

#[tokio::test]
async fn should_serve_everybody_else_while_ten_clients_publish_without_pause() {
    // Arrange, Act, Assert
    publish_without_pause(SESSION_BYTES).await;
}

/// With a message limit of 16 MiB, two sessions could fill the 64 MiB.
#[tokio::test]
async fn should_serve_everybody_else_when_few_publishers_may_hold_large_messages() {
    // Arrange, Act, Assert
    publish_without_pause(SHARED_BYTES / 2).await;
}

/// The subscribers of one family never read. The other family loses nothing.
async fn deliver_beside_unread_notices<C: NoticeConnector>() {
    // Arrange
    let server = start(SESSION_BYTES).await;
    let mut unread: Vec<C> = Vec::new();
    for _ in 0..12 {
        unread.push(subscribe(&server, BUSY).await);
    }
    let mut readers: Vec<C> = Vec::new();
    for _ in 0..2 {
        readers.push(subscribe(&server, QUIET).await);
    }
    let mut busy: C = connect(&server, BUSY).await;
    let mut quiet: C = connect(&server, QUIET).await;
    let notice = publish(32 * KIB);
    let deadline = Instant::now() + scaled_test_timeout(PATIENCE);
    // The frames of a delivery do not fill the buffers to the last byte.
    while server.transport_bytes_held() < SHARED_BYTES - 32 * KIB {
        assert!(
            Instant::now() < deadline,
            "the unread notices fill the buffers"
        );
        busy.send_frame(&notice).await.expect("publish");
        query_after_publishes(&mut busy).await;
    }
    let bodies: Vec<_> = (0..6).map(|number| vec![number; 20 * KIB]).collect();

    // Act
    for (number, body) in (0..).zip(&bodies) {
        let request = acknowledged_publish(QUIET, number, body);
        quiet.send_frame(&request).await.expect("publish");
    }
    let mut codes = Vec::new();
    for _ in &bodies {
        codes.push(code_of(
            &quiet.recv_frame(TIMEOUT_MS).await.expect("answer"),
        ));
    }
    let mut received = Vec::new();
    for reader in &mut readers {
        for _ in &bodies {
            let frame = reader.recv_frame(TIMEOUT_MS).await.expect("delivery");
            received.push(summary(
                &parse_notice_delivery(&frame).expect("delivery").body,
            ));
        }
    }

    // Assert
    assert_eq!(codes, vec![0; bodies.len()]);
    let sent: Vec<_> = bodies.iter().map(|body| summary(body)).collect();
    assert_eq!(received, sent.repeat(readers.len()));
    query_lease(&mut busy, BUSY).await;
    drop(unread);
    wait_until("nothing is held", || server.transport_bytes_held() == 0).await;
}

#[tokio::test]
async fn should_deliver_a_quiet_family_while_tcp_subscribers_of_another_do_not_read() {
    // Arrange, Act, Assert
    deliver_beside_unread_notices::<Tcp>().await;
}

#[tokio::test]
async fn should_deliver_a_quiet_family_while_websocket_subscribers_of_another_do_not_read() {
    // Arrange, Act, Assert
    deliver_beside_unread_notices::<WebSocket>().await;
}

const VALUE_BYTES: usize = 48 * KIB;

async fn store_value(server: &TestServer, realm: &str) {
    let route = format!("kv://{realm}/area/values");
    let mut writer: Tcp = connect(server, realm).await;
    let begin = build_kv_begin(&route, 1);
    let opened = writer.request(&begin, TIMEOUT_MS).await.expect("BEGIN");
    let tx = parse_kv_tx_id(&parse_kv_response(&opened).2).expect("transaction");
    let value = vec![7; VALUE_BYTES];
    for request in [
        build_kv_put(tx, &route, b"key", &value),
        build_kv_commit(tx, &route, 0),
    ] {
        let answer = writer.request(&request, TIMEOUT_MS).await.expect("answer");
        assert_eq!(code_of(&answer), 0);
    }
}

fn read_value(realm: &str) -> Vec<u8> {
    build_kv_get_batch(&[(&format!("kv://{realm}/area/values"), b"key")])
}

/// Only one test of this process uses KV.
fn kv_requests() -> u64 {
    metrics().counter_get("fitz_kv_requests_total")
}

/// Requests values, a few at a time, until their replies no longer fit into the
/// socket and stay in the broker.
async fn stop_reading(server: &TestServer, client: &mut Tcp, request: &[u8]) {
    let full = server.transport_bytes_held() + 32 * KIB;
    while server.transport_bytes_held() < full {
        while server.transport_bytes_held() < full {
            let answered = kv_requests() + 2;
            for _ in 0..2 {
                client.send_frame(request).await.expect("send");
            }
            wait_until("KV answers", || kv_requests() >= answered).await;
        }
        // A reply also counts while it is on its way to a socket with room.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// KV answers out of its mailbox, so the broker accepts many requests before the
/// first reply shows that the client does not read. Those replies are required:
/// refusing one costs a session its connection, but not one of a family that holds
/// little.
#[tokio::test]
async fn should_serve_another_family_while_clients_read_none_of_their_kv_replies() {
    // Arrange: a family may hold 2 MiB, or 3 MiB with replies, and the broker 4 MiB.
    const CLIENTS: usize = 8;
    const REQUESTS: usize = 16;
    let server = start(SHARED_BYTES).await;
    let mut quiet: Tcp = connect(&server, QUIET).await;
    store_value(&server, QUIET).await;
    store_value(&server, BUSY).await;
    let mut frozen: Vec<Tcp> = Vec::new();
    for _ in 0..CLIENTS {
        let mut client = connect(&server, BUSY).await;
        stop_reading(&server, &mut client, &read_value(BUSY)).await;
        frozen.push(client);
    }
    let mailbox = server.hold_domain_requests("kv").expect("kv");
    for client in &mut frozen {
        for _ in 0..REQUESTS {
            client.send_frame(&read_value(BUSY)).await.expect("send");
        }
    }
    wait_until("the broker accepts all requests", || {
        mailbox.waiting() == CLIENTS * REQUESTS
    })
    .await;

    // Act
    drop(mailbox);
    wait_until("the unread replies fill the buffers", || {
        server.transport_bytes_held() >= 2 * 1024 * KIB
    })
    .await;

    // Assert
    for _ in 0..10 {
        let held = server.transport_bytes_held();
        assert!(held < 3 * 1024 * KIB + 2 * VALUE_BYTES, "{held}");
        let value = quiet.request(&read_value(QUIET), TIMEOUT_MS).await;
        let value = value.expect("the session is still connected");
        let values = parse_kv_get_batch_response(&value);
        let values: Vec<_> = values.iter().flatten().map(|v| summary(v)).collect();
        assert_eq!(values, [(VALUE_BYTES, Some(7))]);
        let large = acknowledged_publish(QUIET, 0, &vec![7; 32 * KIB]);
        let answer = quiet.request(&large, TIMEOUT_MS).await;
        assert_eq!(code_of(&answer.expect("the session is still connected")), 0);
        connect::<Tcp>(&server, QUIET).await;
    }
}

/// A frame with its length, as TCP carries it.
fn framed(frame: &[u8]) -> Vec<u8> {
    let length = u32::try_from(frame.len()).expect("length");
    [&length.to_be_bytes(), frame].concat()
}

/// Each client leaves requests that wait, one that runs, and half a frame.
#[tokio::test]
async fn should_free_the_room_of_clients_that_disconnect_in_the_middle_of_a_frame() {
    // Arrange
    let server = start(SESSION_BYTES).await;
    let stalled = server.stall_domain("queue").expect("queue");
    let mut clients = Vec::new();
    for _ in 0..12 {
        let mut stream = TcpStream::connect(server.tcp_addr).await.expect("connect");
        let connect = framed(&connect_frame(BUSY));
        stream.write_all(&connect).await.expect("send");
        let hello = stream.read_u32().await.expect("length of HELLO");
        let mut hello = vec![0; usize::try_from(hello).expect("length")];
        stream.read_exact(&mut hello).await.expect("HELLO");
        let request = framed(&enqueue(16 * KIB));
        let requests = request.repeat(16);
        let cut = requests.len() - request.len() / 2;
        stream.write_all(&requests[..cut]).await.expect("send");
        clients.push(stream);
    }
    wait_until_busy(&server).await;

    // Act
    drop(clients);
    drop(stalled);

    // Assert
    wait_until("nothing is held", || server.transport_bytes_held() == 0).await;
    connect::<Tcp>(&server, BUSY).await;
}
