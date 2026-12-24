//! What happens to publishes that nobody hears about. The counters belong to the
//! whole process, so no other test may publish in this one.

mod fixtures;

use fitz::observability::{metrics, METRIC_TRANSPORT_DROPPED_MESSAGES};
use fitz::protocol::error_codes::{decode_error_body, notice, protocol};
use fitz::protocol::wire2::header::decode_message;
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fitz_e2e::testkit::{TestClient, TestServer, TestWebSocketClient};
use fixtures::transport::{build_lease_query, build_notice_publish, build_queue_enqueue};
use serial_test::serial;
use std::time::{Duration, Instant};

const KIB: usize = 1024;
const REALM: &str = "acme";
/// Four times what the session may hold.
const PUBLISHES: u64 = 512;
const TIMEOUT_MS: u64 = 20_000;

enum Client {
    Tcp(TestClient),
    WebSocket(Box<TestWebSocketClient>),
}

impl Client {
    async fn send(&mut self, frame: &[u8]) {
        match self {
            Self::Tcp(client) => client.send_frame(frame).await,
            Self::WebSocket(client) => client.send_frame(frame).await,
        }
        .expect("send");
    }

    /// The type and the code of the next message, 0 for success.
    async fn receive(&mut self) -> (u16, u16) {
        let frame = match self {
            Self::Tcp(client) => client.recv_frame(TIMEOUT_MS).await,
            Self::WebSocket(client) => client.recv_frame(TIMEOUT_MS).await,
        }
        .expect("the publisher keeps its connection");
        let (header, body) = decode_message(&frame, u32::MAX).expect("message");
        let code = match body[0] {
            0 => 0,
            _ => decode_error_body(body).expect("error").0,
        };
        (header.message_type, code)
    }
}

fn enqueue(bytes: usize) -> Vec<u8> {
    build_queue_enqueue("queue://acme/area/jobs", &vec![7; bytes])
}

fn reached_notice() -> u64 {
    metrics().counter_get("fitz_notice_requests_total")
}

fn dropped() -> u64 {
    metrics().counter_get(METRIC_TRANSPORT_DROPPED_MESSAGES)
}

/// Sends a burst that the session cannot hold. Every publish of it must reach
/// Notice, count as dropped, or be answered as BUSY.
async fn assert_every_publish_is_accounted_for(server: &TestServer, mut client: Client) {
    // Arrange
    let (reached_before, dropped_before) = (reached_notice(), dropped());
    let publish = build_notice_publish("notice://acme/news", "", &[7; KIB]);
    let query = build_lease_query("lease://acme/area/free");
    let connect = build_connect_frame("", &generate_test_jwt(REALM));
    client.send(&connect).await;
    client.send(&query).await;
    assert_eq!(client.receive().await, (403, 0));
    let stalled = server.stall_domain("queue").expect("queue");
    // The publishes wait behind this request.
    client.send(&enqueue(1)).await;

    // Act
    for _ in 0..PUBLISHES {
        client.send(&publish).await;
    }
    // No publish found room anymore, so this larger request does not either. Its
    // refusal tells that the broker has read all of them.
    client.send(&enqueue(2 * KIB)).await;
    assert_eq!(client.receive().await, (200, protocol::ERR_BUSY));
    drop(stalled);
    client.send(&query).await;
    let mut refused = 0;
    loop {
        match client.receive().await {
            (403, 0) => break,
            // The burst still fills the session.
            (403, protocol::ERR_BUSY) => client.send(&query).await,
            (500, notice::ERR_BUSY) => refused += 1,
            (200, 0) => {}
            other => panic!("unexpected answer {other:?}"),
        }
    }

    // Assert
    let dropped = dropped() - dropped_before;
    assert!(dropped > 0 && dropped < PUBLISHES, "{dropped}");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let reached = reached_notice() - reached_before;
        if reached + dropped + refused == PUBLISHES {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{PUBLISHES} sent, {reached} reached Notice, {dropped} dropped, {refused} refused"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn start() -> TestServer {
    TestServer::start_with_transport_limits(&[(REALM, 1)], 128 * KIB, 1024 * KIB)
        .await
        .expect("server")
}

#[tokio::test]
#[serial]
async fn should_count_every_publish_that_a_tcp_session_drops() {
    let server = start().await;
    let client = TestClient::new(server.tcp_addr).await.expect("connect");
    assert_every_publish_is_accounted_for(&server, Client::Tcp(client)).await;
}

#[tokio::test]
#[serial]
async fn should_count_every_publish_that_a_websocket_session_drops() {
    let server = start().await;
    let client = server.connect_ws().await.expect("connect");
    assert_every_publish_is_accounted_for(&server, Client::WebSocket(Box::new(client))).await;
}
