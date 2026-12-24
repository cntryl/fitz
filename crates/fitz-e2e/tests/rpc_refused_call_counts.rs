//! A call that ingress ends counts as a failed call, like one that the RPC
//! domain ends.

mod fixtures;

use fitz::protocol::error_codes::rpc;
use fitz::runtime::{DeliveryError, Envelope, MailboxSink};
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fixtures::transport::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Stands in for an RPC domain that cannot take a call.
struct FailingRpcSink(DeliveryError);

impl MailboxSink for FailingRpcSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        // Teardown waits until session cleanup is accepted.
        if envelope
            .payload::<fitz::runtime::SessionCleanup>()
            .is_some()
        {
            return Ok(());
        }
        Err(self.0.clone())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

/// The counters belong to the process, so one test at a time may use them.
static COUNTERS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The calls counted so far, and how many of them failed.
fn counted() -> (u64, u64) {
    let metrics = fitz::observability::metrics();
    (
        metrics.counter_get("fitz_rpc_requests_total"),
        metrics.counter_get("fitz_rpc_failure_total"),
    )
}

/// The calls counted since `start`, and how many of them failed.
fn counted_since(start: (u64, u64)) -> (u64, u64) {
    let now = counted();
    (now.0 - start.0, now.1 - start.1)
}

async fn send_call(caller: &mut TcpRpcConnector, route: &str) {
    caller
        .send_frame(&build_rpc_request(route, "run", b"body"))
        .await
        .expect("send call");
}

async fn refusal(caller: &mut TcpRpcConnector, route: &str) -> u16 {
    send_call(caller, route).await;
    let answer = caller.recv_frame(5_000).await.expect("refusal");
    let answer = parse_rpc_response_delivery(&answer).expect("terminal response");
    fitz::protocol::rpc_codec::decode_error_body(&answer.body)
        .expect("error answer")
        .0
}

#[tokio::test]
async fn should_count_calls_that_never_reach_the_rpc_domain() {
    // Arrange
    let _counters = COUNTERS.lock().await;
    let server = TestServer::start_with_auth(true)
        .await
        .expect("start server");
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    caller
        .send_frame(&build_connect_frame("acme", &generate_test_jwt("acme")))
        .await
        .expect("authenticate caller");
    server
        .wait_for_authenticated_sessions(1)
        .await
        .expect("authenticated session");
    let replace_domain = |error| {
        server
            .runtime
            .router()
            .register_domain_pattern("rpc", Arc::new(FailingRpcSink(error)));
    };
    let route = "rpc://acme/jobs/reports/run";
    let start = counted();

    // Act
    let denied = refusal(&mut caller, "rpc://other/jobs/reports/run").await;
    let after_denied = counted_since(start);
    let unreadable = refusal(&mut caller, "kv://acme/jobs/reports").await;
    let after_unreadable = counted_since(start);
    replace_domain(DeliveryError::MailboxFull {
        capacity: 1,
        current_len: 1,
    });
    let busy = refusal(&mut caller, route).await;
    let after_busy = counted_since(start);
    replace_domain(DeliveryError::Timeout);
    let late = refusal(&mut caller, route).await;
    let after_late = counted_since(start);
    replace_domain(DeliveryError::ActorStopped);
    let failed = refusal(&mut caller, route).await;
    let after_failed = counted_since(start);

    // Assert
    assert_eq!((denied, after_denied), (rpc::ERR_UNAUTHORIZED, (1, 1)));
    assert_eq!(
        (unreadable, after_unreadable),
        (rpc::ERR_INVALID_ROUTE, (2, 2))
    );
    assert_eq!((busy, after_busy), (rpc::ERR_BUSY, (3, 3)));
    assert_eq!((late, after_late), (rpc::ERR_TIMEOUT, (4, 4)));
    assert_eq!((failed, after_failed), (rpc::ERR_BACKEND_ERROR, (5, 5)));
}

#[tokio::test]
async fn should_count_a_call_that_the_connection_has_no_room_for() {
    // Arrange
    let _counters = COUNTERS.lock().await;
    let server = TestServer::start().await.expect("start server");
    let route = "rpc://acme/jobs/reports/run";
    let mut worker = TcpRpcConnector::connect(&server).await.expect("worker");
    worker
        .request(&build_rpc_subscribe_with_max_concurrent(route, 64), 2_000)
        .await
        .expect("subscribe");
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let start = counted();

    // Act
    for _ in 0..64 {
        send_call(&mut caller, route).await;
    }
    let refused = refusal(&mut caller, route).await;
    // The refusal can overtake the calls that the RPC domain still accepts.
    let deadline = Instant::now() + Duration::from_secs(10);
    while counted_since(start).0 < 65 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Assert
    assert_eq!(refused, fitz::protocol::error_codes::protocol::ERR_BUSY);
    assert_eq!(counted_since(start), (65, 1));
}
