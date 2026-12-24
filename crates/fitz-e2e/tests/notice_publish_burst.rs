//! A client that publishes faster than its notices are delivered, over real TCP
//! sessions.

mod fixtures;

use fitz::protocol::error_codes::{decode_error_body, notice};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire2::header::{decode_message, HeaderFlags};
use fitz_e2e::testkit::transport::FrameBuilder;
use fitz_e2e::testkit::{TestClient, TestServer};
use fixtures::transport::{
    build_lease_acquire_immediate, build_lease_query, build_lease_renew, build_notice_publish,
    build_notice_subscribe, parse_lease_response, parse_lease_token_response,
    parse_notice_delivery, parse_notice_response,
};
use std::time::{Duration, Instant};

/// With the default message limit, a session may have 8 MiB in transport.
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
/// A quarter of the room for waiting publishes is 16 MiB. That is twice as much
/// as the session may have in transport, and a few batches fill it.
const FAMILIES: [u32; 4] = [1, 2, 3, 4];
const BUSY_ROUTE: &str = "notice://test/a/b/c/d/e";
const LAST_ROUTE: &str = "notice://test/last";
const LEASE: &str = "lease://test/area/held";
const OWNER: &str = "publisher";
/// Unacknowledged publishes between two requests of the publisher. Together they
/// are smaller than the transport budget of a session, so what is refused
/// depends on the backlog and not on how fast the broker reads.
const BATCH: usize = 150;
const LARGEST_PAYLOAD: usize = 64 * 1024;
const TIMEOUT_MS: u64 = 20_000;

async fn connect(server: &TestServer) -> TestClient {
    TestClient::new(server.tcp_addr).await.expect("connect")
}

/// Sends a request that must be answered on the same connection.
async fn ask(client: &mut TestClient, request: &[u8]) -> Vec<u8> {
    let answer = client.request(request, TIMEOUT_MS).await;
    answer.expect("the session is still connected")
}

async fn subscribe(client: &mut TestClient, pattern: &str) {
    let answer = ask(client, &build_notice_subscribe(pattern)).await;
    assert_eq!(parse_notice_response(&answer).1, 0);
}

/// Every pattern that matches the busy route with a literal or a `*` in each
/// place, so that one publish has many deliveries.
fn busy_patterns() -> Vec<String> {
    let segments = ["a", "b", "c", "d", "e"];
    let patterns = (0..1_u32 << segments.len()).map(|wildcards| {
        let segments = segments.iter().enumerate().map(|(place, literal)| {
            if wildcards >> place & 1 == 1 {
                "*"
            } else {
                literal
            }
        });
        format!("notice://test/{}", segments.collect::<Vec<_>>().join("/"))
    });
    patterns.collect()
}

/// Publishes with payloads of any size up to the largest. Refusals depend on the
/// size of a request, so a fixed one could hide them.
fn batch() -> Vec<Vec<u8>> {
    let mut seed = 12_345_u64;
    let frames = (0..BATCH).map(|_| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let size = usize::try_from(seed >> 33).expect("size") % (LARGEST_PAYLOAD + 1);
        build_notice_publish(BUSY_ROUTE, "", &vec![7; size])
    });
    frames.collect()
}

/// Publishes with an acknowledgement and returns the error code of the answer.
async fn publish_acknowledged(client: &mut TestClient, route: &str) -> Option<u16> {
    let mut payload = PayloadEncoder::new();
    payload.put_string(route);
    payload.put_bytes(b"event");
    let mut frame = FrameBuilder::new()
        .with_correlation(77)
        .with_flags(HeaderFlags::ack_requested());
    frame.encode_field(500, &payload.finish());
    let answer = ask(client, &frame.build()).await;
    let (header, body) = decode_message(&answer, u32::MAX).expect("answer");
    assert_eq!(header.message_type, 500);
    (body[0] != 0).then(|| decode_error_body(&body).expect("error").0)
}

fn dropped() -> u64 {
    fitz::boot::observability::metrics().counter_get("fitz_notice_delivery_drops_total")
}

/// Everything that is published is delivered or counted as a drop, and nobody
/// loses a connection. The one subscriber does not read during the burst.
#[tokio::test(flavor = "multi_thread")]
async fn should_lose_only_counted_notices_when_a_client_publishes_too_fast() {
    // Arrange
    let server =
        TestServer::start_with_families_and_max_message_bytes(FAMILIES.to_vec(), MAX_MESSAGE_BYTES);
    let server = server.await.expect("server");
    let mut subscriber = connect(&server).await;
    let patterns = busy_patterns();
    for pattern in &patterns {
        subscribe(&mut subscriber, pattern).await;
    }
    let mut quiet = connect(&server).await;
    subscribe(&mut quiet, LAST_ROUTE).await;
    let mut publisher = connect(&server).await;
    let acquire = build_lease_acquire_immediate(LEASE, OWNER, 300);
    let held = parse_lease_response(&ask(&mut publisher, &acquire).await).2;
    let token = parse_lease_token_response(&held).expect("lease");
    let batch = batch();

    // Act
    let deadline = Instant::now() + Duration::from_mins(2);
    let (mut published, mut is_refused) = (0, false);
    let mut small_requests = Vec::new();
    while !is_refused {
        assert!(Instant::now() < deadline, "no publish was refused");
        for frame in &batch {
            let sent = publisher.send_frame(frame).await;
            sent.expect("the publisher is still connected");
        }
        let answer = publish_acknowledged(&mut publisher, BUSY_ROUTE).await;
        is_refused = answer == Some(notice::ERR_BUSY);
        published += BATCH + 1;
        let renew = build_lease_renew(LEASE, OWNER, token, 300);
        small_requests.push(parse_lease_response(&ask(&mut publisher, &renew).await).1);
        let query = build_lease_query(LEASE);
        small_requests.push(parse_lease_response(&ask(&mut quiet, &query).await).1);
    }
    let mut expected = published * patterns.len();
    while let Some(code) = publish_acknowledged(&mut publisher, LAST_ROUTE).await {
        assert_eq!(code, notice::ERR_BUSY);
        expected += 1;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // One thread delivers in publish order, so everything else has been offered
    // when this arrives.
    let last = quiet.recv_frame(TIMEOUT_MS).await.expect("last notice");
    let dropped = usize::try_from(dropped()).expect("drops");
    let mut received = 0;
    while received + dropped < expected && subscriber.recv_frame(TIMEOUT_MS).await.is_ok() {
        received += 1;
    }

    // Assert
    assert!(small_requests.iter().all(|status| *status == 0));
    assert_eq!(
        parse_notice_delivery(&last).expect("notice").route,
        LAST_ROUTE
    );
    assert_eq!(received + dropped, expected);
}
