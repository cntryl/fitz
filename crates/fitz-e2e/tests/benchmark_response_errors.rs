#[path = "../benches/stress_support/response.rs"]
#[allow(dead_code)]
mod response;
#[path = "../benches/stress_support/rpc_exchange.rs"]
mod rpc_exchange;
#[path = "../benches/stress_support/types.rs"]
#[allow(dead_code)]
mod types;

use bytes::Bytes;
use fitz::domains::rpc::{RpcRequest, RpcResponse};
use fitz::protocol::error_codes::{rpc, wire_error};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::rpc_codec::{
    encode_request_into, encode_request_with_budget_into, encode_response_message_payload,
    encode_worker_request_payload,
};
use fitz::protocol::wire2::envelope::{encode_error, Effect};
use fitz::protocol::wire2::header::{encode_message, HeaderFlags};
use fitz::runtime::routing::{Route, RouteFamily};
use fitz_e2e::testkit::TestClient;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

const ROUTE: &str = "rpc://stress-bench/load/lane-1";
const BODY: &[u8] = b"lane-1\0\xff";

fn request() -> RpcRequest {
    RpcRequest::new(
        RouteFamily::new(1),
        Uuid::from_u128(42),
        Route::new(ROUTE),
        Bytes::from_static(BODY),
    )
}

#[test]
fn should_echo_the_worker_uuid_at_both_rpc_budget_limits() {
    // Arrange
    let request = request();
    for budget in [0, 86_400_000] {
        let payload = encode_worker_request_payload(&request, budget);

        // Act
        let result = rpc_exchange::validate_rpc_worker_request(&payload, ROUTE, BODY);

        // Assert
        assert_eq!(result.unwrap(), request.correlation_id);
    }
}

#[test]
fn should_reject_rpc_worker_budgets_above_the_protocol_limit() {
    // Arrange
    let payload =
        encode_request_with_budget_into(&request(), 86_400_001, &mut PayloadEncoder::new());

    // Act
    let failure = rpc_exchange::validate_rpc_worker_request(&payload, ROUTE, BODY).unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}

#[test]
fn should_reject_an_rpc_worker_delivery_without_a_budget() {
    // Arrange
    let payload = encode_request_into(&request(), &mut PayloadEncoder::new());

    // Act
    let failure = rpc_exchange::validate_rpc_worker_request(&payload, ROUTE, BODY).unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}

#[test]
fn should_reject_extra_bytes_after_the_rpc_worker_budget() {
    // Arrange
    let mut payload = encode_worker_request_payload(&request(), 10).to_vec();
    payload.push(0);

    // Act
    let failure = rpc_exchange::validate_rpc_worker_request(&payload, ROUTE, BODY).unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}

#[test]
fn should_detect_an_rpc_delivery_for_the_wrong_lane() {
    // Arrange
    let payload = encode_worker_request_payload(&request(), 10);

    // Act
    let failure =
        rpc_exchange::validate_rpc_worker_request(&payload, ROUTE, b"lane-2").unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::Verification);
}

async fn socket_pair() -> (TestClient, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TestClient::new(listener.local_addr().unwrap())
        .await
        .unwrap();
    (client, listener.accept().await.unwrap().0)
}

async fn read_frame(socket: &mut TcpStream) -> Vec<u8> {
    let length = socket.read_u32().await.unwrap();
    let mut frame = vec![0; length as usize];
    socket.read_exact(&mut frame).await.unwrap();
    frame
}

async fn write_frame(socket: &mut TcpStream, frame: &[u8]) {
    socket
        .write_u32(u32::try_from(frame.len()).unwrap())
        .await
        .unwrap();
    socket.write_all(frame).await.unwrap();
}

#[tokio::test]
async fn should_retry_the_same_rpc_worker_reply_on_backpressure() {
    // Arrange
    let (mut worker, mut worker_socket) = socket_pair().await;
    let (mut caller, mut caller_socket) = socket_pair().await;
    let busy = encode_error(&wire_error(rpc::ERR_BUSY, "at capacity"));
    let rejection = encode_message(303, HeaderFlags::none(), None, &busy);
    let response = RpcResponse::single(request().correlation_id, Bytes::from_static(BODY));
    let body = encode_response_message_payload(&response);
    let reply = Bytes::from(encode_message(303, HeaderFlags::none(), None, &body));
    let broker = async {
        let _connect = read_frame(&mut worker_socket).await;
        let first = read_frame(&mut worker_socket).await;
        write_frame(&mut worker_socket, &rejection).await;
        let retry = read_frame(&mut worker_socket).await;
        write_frame(&mut caller_socket, &retry).await;
        (first, retry)
    };

    // Act
    let exchange = rpc_exchange::send_reply(&mut worker, &mut caller, reply.clone());
    let ((first, retry), result) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(broker, exchange)
    })
    .await
    .unwrap();

    // Assert
    assert_eq!(first, reply);
    assert_eq!(retry, reply);
    assert_eq!(result.unwrap(), (reply, 1));
}

#[test]
fn should_never_retry_an_rpc_response_with_an_indeterminate_outcome() {
    // Arrange
    let mut error = wire_error(rpc::ERR_BUSY, "unknown outcome");
    error.effect = Effect::Indeterminate;

    // Act
    let result = rpc_exchange::require_rpc_busy(&encode_error(&error), "RPC worker reply");

    // Assert
    assert_eq!(result.unwrap_err().kind, types::FailureKind::DomainError);
}

#[test]
fn should_fail_on_rpc_timeout_instead_of_retrying() {
    // Arrange
    let payload = encode_error(&wire_error(rpc::ERR_TIMEOUT, "deadline expired"));

    // Act
    let result = rpc_exchange::require_rpc_busy(&payload, "RPC worker reply");

    // Assert
    assert_eq!(result.unwrap_err().kind, types::FailureKind::DomainError);
}

#[test]
fn should_classify_a_wire2_stream_error_as_a_domain_failure() {
    // Arrange
    let body = fitz::protocol::error_codes::encode_error_body(2006, "storage unavailable");
    // Act
    let failure = response::require_ok(&body, "Stream COMMIT").unwrap_err();
    // Assert
    assert_eq!(failure.kind, types::FailureKind::DomainError);
    assert_eq!(
        failure.detail,
        "Stream COMMIT failed: code 2006: storage unavailable"
    );
}

#[test]
fn should_preserve_the_numeric_code_of_a_wire2_busy_error() {
    // Arrange
    let body = fitz::protocol::error_codes::encode_error_body(4005, "at capacity");
    // Act
    let code = response::error_code(&body, "Queue RESERVE").unwrap();
    // Assert
    assert_eq!(code, 4005);
}

#[test]
fn should_reject_a_wire1_error_envelope_as_malformed() {
    // Arrange
    let body = [2, 0, 0, 7, 220, 0, 0, 0, 0];
    // Act
    let failure = response::require_ok(&body, "Stream APPEND").unwrap_err();
    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}
