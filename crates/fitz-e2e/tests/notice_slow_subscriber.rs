//! One Notice subscriber that stops reading, over real TCP sessions.

mod fixtures;

use fitz_e2e::testkit::{TestClient, TestServer};
use fixtures::transport::{
    build_notice_publish, build_notice_subscribe, parse_notice_delivery, parse_notice_response,
};
use std::time::Duration;

const STALLED: &str = "notice://test/stalled";
const HEALTHY: &str = "notice://test/healthy";
const PUBLISHES: u32 = 1_000;
/// Enough 64 KiB messages to fill the socket buffers and the outbound byte
/// budget of a session that does not read.
const FILLERS: usize = 2_000;
/// Not one of the numbered publishes.
const MARKER: u32 = u32::MAX;

async fn subscribe(server: &TestServer, route: &str) -> TestClient {
    let mut client = TestClient::new(server.tcp_addr).await.expect("connect");
    client
        .send_frame(&build_notice_subscribe(route))
        .await
        .expect("subscribe");
    let response = client.recv_frame(20_000).await.expect("subscribed");
    assert_eq!(parse_notice_response(&response).1, 0);
    client
}

async fn publish(publisher: &mut TestClient, route: &str, payload: &[u8]) {
    publisher
        .send_frame(&build_notice_publish(route, "", payload))
        .await
        .expect("publish");
}

fn number(frame: &[u8]) -> u32 {
    let payload = parse_notice_delivery(frame).expect("delivery").body;
    u32::from_be_bytes(payload[..].try_into().expect("number"))
}

/// Wait until the family has handled the fillers. It delivers in publish order,
/// and it may refuse any publish while they fill its backlog.
async fn wait_for_backlog(publisher: &mut TestClient, healthy: &mut TestClient) {
    for _ in 0..200 {
        publish(publisher, HEALTHY, &MARKER.to_be_bytes()).await;
        if let Ok(frame) = healthy.recv_frame(100).await {
            assert_eq!(number(&frame), MARKER);
            return;
        }
    }
    panic!("the family did not catch up");
}

#[tokio::test]
async fn should_deliver_to_a_reading_subscriber_while_another_session_stops_reading() {
    // Arrange
    let server = TestServer::start().await.expect("server");
    let stalled = subscribe(&server, STALLED).await;
    let mut healthy = subscribe(&server, HEALTHY).await;
    let mut publisher = TestClient::new(server.tcp_addr).await.expect("connect");
    let large = vec![0_u8; 64 * 1024];
    for _ in 0..FILLERS {
        publish(&mut publisher, STALLED, &large).await;
    }
    wait_for_backlog(&mut publisher, &mut healthy).await;
    let last = PUBLISHES - 1;
    let reader = tokio::spawn(async move {
        let mut received = Vec::new();
        while received.last() != Some(&last) {
            let Ok(frame) = healthy.recv_frame(20_000).await else {
                break;
            };
            // Markers sent while the backlog was full can arrive late.
            let number = number(&frame);
            if number != MARKER {
                received.push(number);
            }
        }
        received
    });

    // Act
    for number in 0..PUBLISHES {
        publish(&mut publisher, STALLED, b"event").await;
        publish(&mut publisher, HEALTHY, &number.to_be_bytes()).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let received = reader.await.expect("reader");
    drop(stalled);

    // Assert
    assert_eq!(received, (0..PUBLISHES).collect::<Vec<_>>());
}
