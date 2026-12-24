//! What LIST accepts and returns at its limits.

mod fixtures;

use fitz::protocol::error_codes;
use fitz::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};
use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;

const CRON: &str = "0 0 * * *";

fn list_frame(cursor: Option<&str>, limit: Option<u64>) -> Vec<u8> {
    let mut encoder = PayloadEncoder::new();
    encoder.put_optional_string(cursor);
    encoder.put_optional_u64(limit);
    let mut builder = FrameBuilder::new();
    builder.encode_field(702, &encoder.finish());
    builder.build()
}

async fn create(client: &mut TcpScheduleConnector, route: &str, payload: &[u8]) -> u8 {
    let reply = client
        .send_and_receive(&build_schedule_create(route, CRON, payload), 2_000)
        .await
        .expect("create");
    parse_schedule_response(&reply).1
}

/// Follow LIST to its end, and return the routes with the number of pages.
async fn list_all(client: &mut TcpScheduleConnector) -> (Vec<String>, usize) {
    let mut listed = Vec::new();
    let mut cursor: Option<String> = None;
    for page in 1.. {
        let reply = client
            .send_and_receive(&list_frame(cursor.as_deref(), None), 2_000)
            .await
            .expect("list");
        let (_, status, body) = parse_schedule_response(&reply);
        assert_eq!(status, 0, "{:?}", error_codes::decode_wire_error(&body));
        let mut decoder = PayloadDecoder::new(&body);
        decoder.get_u8().expect("status");
        decoder.get_u8().expect("version");
        let has_more = decoder.get_u8().expect("has_more") == 1;
        cursor = decoder.get_optional_string().expect("continuation");
        while decoder.get_u8().expect("marker") == 1 {
            listed.push(decoder.get_string().expect("route"));
            decoder.get_string().expect("cron");
            decoder.get_u8().expect("mode");
            decoder.get_bytes().expect("payload");
        }
        if !has_more {
            return (listed, page);
        }
    }
    unreachable!("pages are unbounded")
}

#[tokio::test(flavor = "multi_thread")]
async fn should_list_every_accepted_schedule_given_the_largest_definition_create_accepts() {
    // Arrange: no payload can take more than a whole frame.
    let server = TestServer::start().await.expect("start");
    let mut client = TcpScheduleConnector::connect(&server)
        .await
        .expect("connect");
    let big = "schedule://test/jobs/a-big/run";
    let small = "schedule://test/jobs/b-small/run";
    assert_eq!(create(&mut client, small, b"s").await, 0);
    let mut payload = vec![b'p'; 65_535 - big.len() - CRON.len()];
    while create(&mut client, big, &payload).await != 0 {
        payload.pop().expect("a small payload is accepted");
    }

    // Act
    let (listed, pages) = list_all(&mut client).await;

    // Assert
    assert_eq!(listed, [big, small]);
    assert_eq!(pages, 2, "the large definition fills a page");
    assert!(payload.len() > 65_000, "{} byte payload", payload.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_bad_request_given_list_limit_above_one_thousand() {
    // Arrange
    let server = TestServer::start().await.expect("start");
    let mut client = TcpScheduleConnector::connect(&server)
        .await
        .expect("connect");

    // Act
    let reply = client
        .send_and_receive(&list_frame(None, Some(1_001)), 2_000)
        .await
        .expect("list");

    // Assert
    let (_, status, body) = parse_schedule_response(&reply);
    let error = error_codes::decode_wire_error(&body).expect("error");
    assert_eq!(status, 1);
    assert_eq!(error.code, error_codes::schedule::ERR_BAD_REQUEST);
}
