//! Stream records as operators see them through the admin API.

mod fixtures;

use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;

const RECORDS: &str = "/api/v1/1/stream/realms/test/areas/orders/resources/42/records";

async fn get(server: &TestServer, path: &str) -> serde_json::Value {
    let body = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
        .get(format!("http://{}{path}", server.ws_addr))
        .send()
        .await
        .expect("admin request")
        .text()
        .await
        .expect("admin body");
    serde_json::from_str(&body).expect("admin JSON")
}

fn append_with_discriminator(session: u64, offset: u64, discriminator: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&session.to_be_bytes());
    body.extend_from_slice(&offset.to_be_bytes());
    body.extend_from_slice(&[0, 0, 0, 1, b'x']);
    body.push(0);
    body.push(1);
    let length = u32::try_from(discriminator.len()).expect("discriminator length");
    body.extend_from_slice(&length.to_be_bytes());
    body.extend_from_slice(discriminator.as_bytes());
    let mut builder = FrameBuilder::new();
    builder.encode_field(601, &body);
    builder.build()
}

async fn expect_success(client: &mut TcpStreamConnector, frame: &[u8]) -> Vec<u8> {
    let reply = client.send_and_receive(frame, 2_000).await.expect("answer");
    let (_, status, data) = parse_stream_response(&reply);
    assert_eq!(status, 0);
    data
}

/// Commit one event per discriminator to `route`.
async fn commit_events(server: &TestServer, route: &str, discriminators: &[&str]) {
    let mut client = TcpStreamConnector::connect(server).await.expect("connect");
    let begin = expect_success(&mut client, &build_stream_begin(route)).await;
    let session = parse_stream_session_id(&begin).expect("session");
    for (offset, discriminator) in (0..).zip(discriminators) {
        let append = append_with_discriminator(session, offset, discriminator);
        expect_success(&mut client, &append).await;
    }
    expect_success(&mut client, &build_stream_commit(session)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn should_reach_a_matching_record_by_following_empty_pages() {
    // Arrange
    std::env::set_var("FITZ_ADMIN_AUTH_MODE", "open");
    let server = TestServer::start().await.expect("start");
    let mut discriminators = ["viewed"; 20];
    discriminators[19] = "paid";
    commit_events(&server, "stream://test/orders/42", &discriminators).await;
    let first = format!("{RECORDS}?discriminator=paid&limit=10");

    // Act
    let empty = get(&server, &first).await;
    let next = empty["next_cursor"].as_str().expect("where to continue");
    let page = get(&server, &format!("{first}&from_offset={next}")).await;

    // Assert
    assert_eq!(empty["records"], serde_json::json!([]));
    assert_eq!(page["records"][0]["resource_offset"], 19);
    assert_eq!(page["next_cursor"], serde_json::Value::Null);
}
