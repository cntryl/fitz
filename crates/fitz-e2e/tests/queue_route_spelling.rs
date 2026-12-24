//! A waiting RESERVE is woken however worker and producer spell the queue.

mod fixtures;

use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;

const CANONICAL: &str = "queue://acme/jobs/emails";
const NO_SCHEME: &str = "acme/jobs/emails";
const EXTRA_SLASH: &str = "queue:///acme/jobs/emails";

const WAIT_SECONDS: u64 = 10;

fn frame(message: u16, route: &str, rest: &[u8]) -> Vec<u8> {
    let mut body = u32::try_from(route.len())
        .expect("route length")
        .to_be_bytes()
        .to_vec();
    body.extend_from_slice(route.as_bytes());
    body.extend_from_slice(rest);
    let mut builder = FrameBuilder::new();
    builder.encode_field(message, &body);
    builder.build()
}

/// What a worker that waits on `worker_route` gets after an ENQUEUE.
async fn delivered(worker_route: &str, producer_route: &str) -> Vec<Vec<u8>> {
    let server = TestServer::start().await.expect("start");
    let mut worker = TcpQueueConnector::connect(&server).await.expect("worker");
    let mut producer = TcpQueueConnector::connect(&server).await.expect("producer");
    let mut reserve = 30_u64.to_be_bytes().to_vec();
    reserve.extend_from_slice(&[0, 1]);
    reserve.extend_from_slice(&WAIT_SECONDS.to_be_bytes());
    let request = frame(202, worker_route, &reserve);
    let waiting = tokio::spawn(async move { worker.send_and_receive(&request, 30_000).await });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let reply = producer
        .send_and_receive(&frame(200, producer_route, &[0, 0, 0, 1, b'x', 0]), 10_000)
        .await
        .expect("enqueue reply");
    assert_eq!(parse_queue_response(&reply).1, 0, "enqueue accepted");
    let reply = waiting.await.expect("worker").expect("reserve reply");
    extract_queue_messages(&parse_queue_response(&reply).2).expect("messages")
}

#[tokio::test(flavor = "multi_thread")]
async fn should_wake_a_waiting_reserve_for_an_enqueue_without_the_scheme() {
    // Arrange
    let expected = vec![b"x".to_vec()];

    // Act
    let messages = delivered(CANONICAL, NO_SCHEME).await;

    // Assert
    assert_eq!(messages, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn should_wake_a_waiting_reserve_for_an_enqueue_with_an_extra_slash() {
    // Arrange
    let expected = vec![b"x".to_vec()];

    // Act
    let messages = delivered(CANONICAL, EXTRA_SLASH).await;

    // Assert
    assert_eq!(messages, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn should_wake_a_reserve_that_waits_without_the_scheme() {
    // Arrange
    let expected = vec![b"x".to_vec()];

    // Act
    let messages = delivered(NO_SCHEME, CANONICAL).await;

    // Assert
    assert_eq!(messages, expected);
}
