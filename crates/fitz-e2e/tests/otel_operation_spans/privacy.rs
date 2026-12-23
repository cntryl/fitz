use super::super::fixtures::transport::{
    build_notice_publish, build_queue_enqueue, build_rpc_request, build_schedule_create, TestServer,
};
use super::harness::{attribute, call, capture, connect, finished, one, server, wait_for};
use super::spans::{correlated, kv_write, stream_write};
use fitz::observability::operation::set_record_routes;
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use serial_test::serial;

const SECRET: &str = "s3cr3t-9b1f";

fn everything_recorded() -> String {
    format!("{:?}", finished())
}

#[tokio::test]
#[serial]
async fn should_record_no_keys_values_bodies_or_concrete_routes() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[]).await;
    let secret = SECRET.as_bytes();
    let publish = build_notice_publish("notice://acme/app/private", "acme", secret);
    let (_, publish) = decode_message(&publish, u32::MAX).expect("publish frame");
    let requests = [
        correlated(&build_queue_enqueue("queue://acme/app/private", secret), 10),
        encode_message(500, HeaderFlags::none(), None, publish),
        correlated(
            &build_rpc_request("rpc://acme/app/private/get", "get", secret),
            11,
        ),
        correlated(
            &build_schedule_create("schedule://acme/app/private/job", "0 0 * * *", secret),
            12,
        ),
    ];

    // Act
    kv_write(&mut client, "kv://acme/app/private", secret, secret).await;
    stream_write(&mut client, secret).await;
    for request in &requests {
        client.send_frame(request).await.expect("send");
    }

    // Assert
    wait_for("the schedule span", |spans| {
        spans.iter().any(|span| span.name == "fitz.schedule.create")
            && spans.iter().any(|span| span.name == "fitz.rpc.request")
    })
    .await;
    let recorded = everything_recorded();
    for forbidden in [SECRET, "acme", "private", "code.file.path", "\"target\""] {
        assert!(!recorded.contains(forbidden), "{forbidden} was recorded");
    }
    assert!(recorded.contains("thread.id"));
}

#[tokio::test]
#[serial]
async fn should_record_no_credential() {
    // Arrange
    capture();
    let server = TestServer::start_with_auth(true)
        .await
        .expect("start broker");
    let jwt = fitz_e2e::testkit::transport::generate_test_jwt("acme");
    let mut client = fitz_e2e::testkit::TestClient::new(server.tcp_addr)
        .await
        .expect("connect");
    client
        .send_frame(
            &super::super::fixtures::transport::build_connect_frame_with_jwt_and_capabilities(
                &jwt,
                &[],
            ),
        )
        .await
        .expect("CONNECT");

    // Act
    kv_write(&mut client, "kv://acme/app/users", b"key", b"value").await;

    // Assert
    one("fitz.kv.commit").await;
    let recorded = everything_recorded();
    let signature = jwt.rsplit('.').next().expect("JWT signature");
    assert!(!recorded.contains(signature));
    assert!(!recorded.contains("acme"));
}

#[tokio::test]
#[serial]
async fn should_record_the_concrete_route_only_when_opted_in() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[]).await;
    set_record_routes(true);
    let enqueue = correlated(&build_queue_enqueue("queue://acme/app/jobs", b"job"), 1);

    // Act
    call(&mut client, &enqueue).await;
    let span = one("fitz.queue.enqueue").await;
    set_record_routes(false);

    // Assert
    assert_eq!(
        attribute(&span, "fitz.route").as_deref(),
        Some("queue://acme/app/jobs")
    );
}
