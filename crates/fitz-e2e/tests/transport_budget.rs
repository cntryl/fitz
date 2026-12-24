//! Busy sessions that hold all the transport bytes they can get, and the others
//! next to them, over real TCP sessions with small limits.
//!
//! No test waits for a fixed time. Requests wait behind a domain that takes
//! none, or messages behind subscribers that never read, until the busy side
//! holds what the whole broker could hold when all sessions had one limit.

mod fixtures;

use fitz::protocol::error_codes::{decode_error_body, notice, protocol};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire2::header::{decode_message, encode_message, HeaderFlags};
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fitz_e2e::testkit::{TestClient, TestServer};
use fixtures::transport::{
    build_lease_query, build_notice_publish, build_notice_subscribe, build_queue_enqueue,
    parse_notice_delivery,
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
const BUSY: &str = "busy";
const QUIET: &str = "quiet";

async fn start(session_bytes: usize) -> TestServer {
    let realms = [(BUSY, 1), (QUIET, 2)];
    TestServer::start_with_transport_limits(&realms, session_bytes, SHARED_BYTES)
        .await
        .expect("server")
}

fn connect_frame(realm: &str) -> Vec<u8> {
    build_connect_frame("", &generate_test_jwt(realm))
}

async fn connect(server: &TestServer, realm: &str) -> TestClient {
    let mut client = TestClient::new(server.tcp_addr).await.expect("connect");
    client
        .send_frame(&connect_frame(realm))
        .await
        .expect("send CONNECT");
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
async fn query_lease(client: &mut TestClient, realm: &str) {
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

async fn subscribe(server: &TestServer, realm: &str) -> TestClient {
    let mut client = connect(server, realm).await;
    let request = build_notice_subscribe(&format!("notice://{realm}/news"));
    let answer = client.request(&request, TIMEOUT_MS).await.expect("answer");
    assert_eq!(code_of(&answer), 0);
    client
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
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
async fn assert_others_are_served(
    server: &TestServer,
    quiet: &mut TestClient,
    neighbour: &mut TestClient,
) {
    for _ in 0..10 {
        for (client, realm) in [(&mut *quiet, QUIET), (&mut *neighbour, BUSY)] {
            query_lease(client, realm).await;
            connect(server, realm).await;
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

/// Reads until the answer to the request that waited for the stalled domain.
async fn assert_answered(client: &mut TestClient, expected: usize) {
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
    let mut busy = Vec::new();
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
    let mut publishers = Vec::new();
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
/// its publishes have left the buffers.
async fn query_after_publishes(publisher: &mut TestClient) {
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

#[tokio::test]
async fn should_deliver_a_quiet_family_while_subscribers_of_another_do_not_read() {
    // Arrange
    let server = start(SESSION_BYTES).await;
    let mut unread = Vec::new();
    for _ in 0..12 {
        unread.push(subscribe(&server, BUSY).await);
    }
    let mut readers = Vec::new();
    for _ in 0..2 {
        readers.push(subscribe(&server, QUIET).await);
    }
    let mut busy = connect(&server, BUSY).await;
    let mut quiet = connect(&server, QUIET).await;
    let notice = publish(16 * KIB);
    let deadline = Instant::now() + Duration::from_secs(60);
    // The frames of a delivery do not fill the buffers to the last byte.
    while server.transport_bytes_held() < SHARED_BYTES - 32 * KIB {
        assert!(
            Instant::now() < deadline,
            "the unread notices fill the buffers"
        );
        busy.send_frame(&notice).await.expect("publish");
        query_lease(&mut busy, BUSY).await;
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
            received.push(
                parse_notice_delivery(&frame)
                    .expect("delivery")
                    .body
                    .to_vec(),
            );
        }
    }

    // Assert
    assert_eq!(codes, vec![0; bodies.len()]);
    assert_eq!(received, [bodies.clone(), bodies].concat());
    query_lease(&mut busy, BUSY).await;
    drop(unread);
    wait_until("nothing is held", || server.transport_bytes_held() == 0).await;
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
        stream
            .write_all(&framed(&connect_frame(BUSY)))
            .await
            .expect("send");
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
    connect(&server, BUSY).await;
}
