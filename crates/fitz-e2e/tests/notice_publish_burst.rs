//! Clients that publish faster than their notices are delivered, over real TCP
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
use futures_util::future::join_all;
use serial_test::serial;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// With the default message limit, a session may have 8 MiB in transport.
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const BUSY_ROUTE: &str = "notice://test/a/b/c/d";
const LAST_ROUTE: &str = "notice://test/last";
const OWNER: &str = "publisher";
/// Together they fill the room for waiting publishes faster than one could.
const PUBLISHERS: usize = 4;
/// Unacknowledged publishes between two requests of a publisher. Together they
/// are smaller than the transport budget of a session. A publisher sends the next
/// ones when Notice has taken these, so what is refused depends on the backlog and
/// not on how fast the broker reads.
const BATCH: usize = 150;
const LARGEST_PAYLOAD: usize = 64 * 1024;
const TIMEOUT_MS: u64 = 20_000;
/// For filling the whole backlog, and for its delivery, on a busy machine.
const BACKLOG_TIMEOUT_MS: u64 = 120_000;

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
    let segments = ["a", "b", "c", "d"];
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
    (body[0] != 0).then(|| decode_error_body(body).expect("error").0)
}

/// A publisher that stopped.
struct Stopped {
    client: TestClient,
    notices: usize,
    /// The answers to its small requests for another domain.
    renewals: Vec<u8>,
}

/// Publishes batches until an acknowledged publish of any publisher is refused,
/// and renews a lease after each of them. All of them stop together, because one
/// alone can be slower than the delivery and would then never be refused.
async fn publish_until_refused(
    mut client: TestClient,
    lease: String,
    batch: Arc<Vec<Vec<u8>>>,
    is_refused: Arc<AtomicBool>,
) -> Stopped {
    let acquire = build_lease_acquire_immediate(&lease, OWNER, 300);
    let held = parse_lease_response(&ask(&mut client, &acquire).await).2;
    let token = parse_lease_token_response(&held).expect("lease");
    let renew = build_lease_renew(&lease, OWNER, token, 300);
    let deadline = Instant::now() + Duration::from_millis(BACKLOG_TIMEOUT_MS);
    let (mut notices, mut renewals) = (0, Vec::new());
    while !is_refused.load(Relaxed) {
        assert!(Instant::now() < deadline, "no publish was refused");
        for frame in batch.iter() {
            let sent = client.send_frame(frame).await;
            sent.expect("the publisher is still connected");
        }
        notices += batch.len() + 1;
        // A late answer means that Notice still has to take the batch. It handles
        // the publish that was answered late as well.
        while let Some(code) = publish_acknowledged(&mut client, BUSY_ROUTE).await {
            if code == notice::ERR_BUSY {
                is_refused.store(true, Relaxed);
                break;
            }
            assert_eq!(code, notice::ERR_TIMEOUT);
            assert!(Instant::now() < deadline, "Notice did not catch up");
            notices += 1;
        }
        renewals.push(parse_lease_response(&ask(&mut client, &renew).await).1);
    }
    Stopped {
        client,
        notices,
        renewals,
    }
}

/// Counted for the whole process, so the tests run one after the other.
fn dropped() -> u64 {
    fitz::boot::observability::metrics().counter_get("fitz_notice_delivery_drops_total")
}

/// Everything that is published is delivered or counted as a drop, and nobody
/// loses a connection. The one subscriber does not read during the burst.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn should_lose_only_counted_notices_when_clients_publish_too_fast() {
    // Arrange
    let dropped_before = dropped();
    let server = TestServer::start_with_max_message_bytes(MAX_MESSAGE_BYTES);
    let server = server.await.expect("server");
    let mut subscriber = connect(&server).await;
    let patterns = busy_patterns();
    for pattern in &patterns {
        subscribe(&mut subscriber, pattern).await;
    }
    let mut quiet = connect(&server).await;
    subscribe(&mut quiet, LAST_ROUTE).await;
    let batch = Arc::new(batch());

    // Act
    let mut publishers = Vec::new();
    let is_refused = Arc::new(AtomicBool::new(false));
    for number in 0..PUBLISHERS {
        let (client, lease) = (
            connect(&server).await,
            format!("lease://test/area/{number}"),
        );
        let publisher = publish_until_refused(client, lease, batch.clone(), is_refused.clone());
        publishers.push(tokio::spawn(publisher));
    }
    let query = build_lease_query("lease://test/area/0");
    let mut queries = Vec::new();
    while !publishers.iter().all(tokio::task::JoinHandle::is_finished) {
        queries.push(parse_lease_response(&ask(&mut quiet, &query).await).1);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut stopped = Vec::new();
    for publisher in publishers {
        stopped.push(publisher.await.expect("publisher"));
    }
    let notices = stopped.iter().map(|publisher| publisher.notices);
    let mut expected = notices.sum::<usize>() * patterns.len();
    while let Some(code) = publish_acknowledged(&mut stopped[0].client, LAST_ROUTE).await {
        assert_eq!(code, notice::ERR_BUSY);
        expected += 1;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // One thread delivers in publish order, so everything else has been offered
    // when this arrives.
    let last = quiet.recv_frame(BACKLOG_TIMEOUT_MS).await;
    let last = last.expect("last notice");
    let dropped = usize::try_from(dropped() - dropped_before).expect("drops");
    let mut received = 0;
    while received + dropped < expected && subscriber.recv_frame(TIMEOUT_MS).await.is_ok() {
        received += 1;
    }

    // Assert
    let renewals = stopped.iter().flat_map(|publisher| &publisher.renewals);
    assert!(renewals.chain(&queries).all(|status| *status == 0));
    assert_eq!(
        parse_notice_delivery(&last).expect("notice").route,
        LAST_ROUTE
    );
    assert_eq!(received + dropped, expected);
}

/// The other families need no room, so one of them may use more than an equal
/// part of it. The deliveries fit into the transport budgets, so it does not
/// matter how fast the subscribers read.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn should_deliver_whole_bursts_when_the_broker_has_many_families() {
    const FAMILIES: u32 = 64;
    const SUBSCRIBERS: usize = 16;
    const PUBLISHES: usize = 24;
    const PAYLOAD: usize = 32 * 1024;

    // Arrange
    let server = TestServer::start_with_families_and_max_message_bytes(
        (1..=FAMILIES).collect(),
        MAX_MESSAGE_BYTES,
    );
    let server = server.await.expect("server");
    let mut subscribers = Vec::new();
    for _ in 0..SUBSCRIBERS {
        let mut subscriber = connect(&server).await;
        subscribe(&mut subscriber, BUSY_ROUTE).await;
        subscribers.push(subscriber);
    }
    let mut publishers = Vec::new();
    for _ in 0..PUBLISHERS {
        publishers.push(connect(&server).await);
    }
    let frame = build_notice_publish(BUSY_ROUTE, "", &vec![7; PAYLOAD]);

    // Act
    let bursts = publishers.iter_mut().map(|publisher| async {
        for _ in 0..PUBLISHES {
            let sent = publisher.send_frame(&frame).await;
            sent.expect("the publisher is still connected");
        }
    });
    join_all(bursts).await;
    let deliveries = subscribers.iter_mut().map(|subscriber| async {
        let mut received = 0;
        while received < PUBLISHERS * PUBLISHES && subscriber.recv_frame(5_000).await.is_ok() {
            received += 1;
        }
        received
    });
    let received = join_all(deliveries).await;

    // Assert
    assert_eq!(received, [PUBLISHERS * PUBLISHES; SUBSCRIBERS]);
}
