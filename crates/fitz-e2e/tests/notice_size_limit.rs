//! A PUBLISH the broker accepts must fit the NOTIFY it becomes.

mod fixtures;

use fitz::protocol::error_codes::{decode_error_body, notice};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire2::header::{decode_message, HeaderFlags, HEADER_LEN};
use fixtures::transport::*;
use std::num::NonZeroU64;

const LIMIT: usize = 524_288;
const SUBSCRIPTION_ID_BYTES: usize = 8;
const ROUTE: &str = "notice://test/events";

/// A PUBLISH whose complete message is `message_bytes` long.
fn publish(message_bytes: usize, correlation: u64, flags: HeaderFlags) -> Vec<u8> {
    let body = vec![7_u8; message_bytes - HEADER_LEN - 4 - ROUTE.len() - 4];
    let mut payload = PayloadEncoder::new();
    payload.put_string(ROUTE);
    payload.put_bytes(&body);
    let mut frame = FrameBuilder::new()
        .with_correlation(correlation)
        .with_flags(flags);
    frame.encode_field(500, &payload.finish());
    let frame = frame.build();
    assert_eq!(frame.len(), message_bytes);
    frame
}

/// The error code a PUBLISH answer reports, or `None` for success.
fn answer_code(answer: &[u8], correlation: u64) -> Option<u16> {
    let (header, body) = decode_message(answer, u32::MAX).expect("answer frame");
    assert_eq!(header.message_type, 500);
    assert_eq!(header.correlation, NonZeroU64::new(correlation));
    (body[0] != 0).then(|| decode_error_body(&body).expect("error envelope").0)
}

#[tokio::test]
async fn should_accept_only_a_publish_that_fits_its_delivery() {
    // Arrange
    let server = TestServer::start_with_max_message_bytes(LIMIT)
        .await
        .expect("server");
    let mut subscriber = TestClient::new(server.tcp_addr).await.expect("connect");
    let subscribed = subscriber
        .request(&build_notice_subscribe(ROUTE), 2_000)
        .await
        .expect("subscribed");
    assert_eq!(parse_notice_response(&subscribed).1, 0);
    let mut publisher = TestClient::new(server.tcp_addr).await.expect("connect");
    let largest = LIMIT - SUBSCRIPTION_ID_BYTES;
    let acknowledged = HeaderFlags::ack_requested();

    // Act
    let mut codes = Vec::new();
    for (correlation, size) in [(1, largest + 1), (2, LIMIT), (3, largest)] {
        let answer = publisher
            .request(&publish(size, correlation, acknowledged), 2_000)
            .await
            .expect("publish answer");
        codes.push(answer_code(&answer, correlation));
    }
    let delivery = subscriber.recv_frame(2_000).await.expect("delivery");

    // Assert
    let too_large = Some(notice::ERR_BAD_REQUEST);
    assert_eq!(codes, [too_large, too_large, None]);
    assert_eq!(delivery.len(), LIMIT, "the largest publish is delivered");
}

#[tokio::test]
async fn should_reject_an_unacknowledged_publish_that_does_not_fit_its_delivery() {
    // Arrange
    let server = TestServer::start_with_max_message_bytes(LIMIT)
        .await
        .expect("server");
    let mut publisher = TestClient::new(server.tcp_addr).await.expect("connect");

    // Act
    let answer = publisher
        .request(&publish(LIMIT, 0, HeaderFlags::none()), 2_000)
        .await
        .expect("rejection");

    // Assert
    assert_eq!(answer_code(&answer, 0), Some(notice::ERR_BAD_REQUEST));
}
