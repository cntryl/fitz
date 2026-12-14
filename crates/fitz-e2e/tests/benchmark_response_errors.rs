#[path = "../benches/stress_support/response.rs"]
#[allow(dead_code)]
mod response;
#[path = "../benches/stress_support/types.rs"]
#[allow(dead_code)]
mod types;

use bytes::Bytes;
use fitz::domains::rpc::RpcRequest;
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::rpc_codec::{
    encode_request_into, encode_request_with_budget_into, encode_worker_request_payload,
};
use fitz::runtime::routing::{Route, RouteFamily};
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
        let result = response::validate_rpc_worker_request(&payload, ROUTE, BODY);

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
    let failure = response::validate_rpc_worker_request(&payload, ROUTE, BODY).unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}

#[test]
fn should_reject_an_rpc_worker_delivery_without_a_budget() {
    // Arrange
    let payload = encode_request_into(&request(), &mut PayloadEncoder::new());

    // Act
    let failure = response::validate_rpc_worker_request(&payload, ROUTE, BODY).unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}

#[test]
fn should_reject_extra_bytes_after_the_rpc_worker_budget() {
    // Arrange
    let mut payload = encode_worker_request_payload(&request(), 10).to_vec();
    payload.push(0);

    // Act
    let failure = response::validate_rpc_worker_request(&payload, ROUTE, BODY).unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::InvalidResponse);
}

#[test]
fn should_detect_an_rpc_delivery_for_the_wrong_lane() {
    // Arrange
    let payload = encode_worker_request_payload(&request(), 10);

    // Act
    let failure = response::validate_rpc_worker_request(&payload, ROUTE, b"lane-2").unwrap_err();

    // Assert
    assert_eq!(failure.kind, types::FailureKind::Verification);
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
