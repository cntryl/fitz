//! Requests that arrive together at a full domain are refused together, so they
//! delay what their connection sent after them only once.
mod fixtures;

use fitz::protocol::error_codes::decode_error_body;
use fitz::protocol::wire2::header::decode_message;
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fitz_e2e::testkit::{TestClient, TestServer};
use fixtures::transport::{
    build_lease_acquire_immediate, build_lease_renew, build_stream_read, parse_lease_response,
    parse_lease_token_response,
};

const KIB: usize = 1024;
const LEASE: &str = "lease://acme/area/leader";
const LEASE_SECONDS: i32 = 10;
/// One after another, their waits of a second would outlast the lease.
const READS: u32 = 12;

/// The message type and the error code of the next answer.
async fn receive(client: &mut TestClient) -> (u16, u16) {
    let frame = client.recv_frame(20_000).await.expect("answer");
    let (header, body) = decode_message(&frame, u32::MAX).expect("message");
    let code = match body[0] {
        0 => 0,
        _ => decode_error_body(body).expect("error").0,
    };
    (header.message_type, code)
}

#[tokio::test]
async fn should_renew_a_lease_in_time_after_requests_to_a_full_domain() {
    // Arrange
    let server = TestServer::start_with_transport_limits(&[("acme", 1)], 128 * KIB, 1024 * KIB)
        .await
        .expect("server");
    let mut client = TestClient::new(server.tcp_addr).await.expect("connect");
    let connect = build_connect_frame("", &generate_test_jwt("acme"));
    client.send_frame(&connect).await.expect("send");
    let acquire = build_lease_acquire_immediate(LEASE, "me", LEASE_SECONDS);
    client.send_frame(&acquire).await.expect("send");
    let acquired = client.recv_frame(20_000).await.expect("acquired");
    let (_, status, data) = parse_lease_response(&acquired);
    assert_eq!(status, 0);
    let token = parse_lease_token_response(&data).expect("token");
    let _stalled = server.stall_domain("stream").expect("stream");

    // Act
    for number in 0..READS {
        let read = build_stream_read(&format!("stream://acme/area/s{number}"), 0);
        client.send_frame(&read).await.expect("send");
    }
    let renew = build_lease_renew(LEASE, "me", token, LEASE_SECONDS);
    client.send_frame(&renew).await.expect("send");
    let mut refused = 0;
    let renewed = loop {
        match receive(&mut client).await {
            (401, code) => break code,
            (_, code) => refused += u32::from(code != 0),
        }
    };

    // Assert
    assert_eq!(renewed, 0, "the lease ended before its renewal ran");
    assert_eq!(refused, READS);
}
