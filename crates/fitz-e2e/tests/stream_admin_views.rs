//! Stream totals and records as operators see them through the admin API.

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

/// Totals from the broker stats, the family stats and the metrics endpoint.
async fn event_totals(server: &TestServer) -> [f64; 3] {
    let metrics = get(server, "/api/v1/all/metrics").await;
    let metric = metrics["samples"]
        .as_array()
        .expect("samples")
        .iter()
        .find(|sample| sample["name"] == "fitz_stream_events_total")
        .expect("events metric")["value"]
        .as_f64()
        .expect("events value");
    let total = |stats: serde_json::Value| stats["events_total"].as_f64().expect("events_total");
    [
        total(get(server, "/api/v1/all/stream/stats").await),
        total(get(server, "/api/v1/1/stream/stats").await),
        metric,
    ]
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

async fn drop_events(server: &TestServer, selector: &str) {
    let mut client = TcpStreamConnector::connect(server).await.expect("connect");
    let frame = fitz::benchkit::build_stream_drop(selector, 1);
    expect_success(&mut client, &frame).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn should_report_stored_events_in_every_stream_total() {
    // Arrange
    std::env::set_var("FITZ_ADMIN_AUTH_MODE", "open");
    let directory = tempfile::TempDir::new().expect("tempdir");
    let path = directory.path().join("db").to_string_lossy().to_string();
    let server = TestServer::start_with_local_storage(path.clone())
        .await
        .expect("start");
    commit_events(&server, "stream://test/events/orders", &["a"; 3]).await;
    commit_events(&server, "stream://test/events/bills", &["a"; 2]).await;

    // Act
    let before = event_totals(&server).await;
    server.shutdown().await.expect("shutdown");
    let server = TestServer::start_with_local_storage(path)
        .await
        .expect("restart");
    let after_restart = event_totals(&server).await;
    drop_events(&server, "stream://test/events/bills").await;
    let after_drop = event_totals(&server).await;

    // Assert
    assert_eq!(
        (before, after_restart, after_drop),
        ([5.0; 3], [5.0; 3], [3.0; 3]),
        "[broker stats, family stats, metric]"
    );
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
