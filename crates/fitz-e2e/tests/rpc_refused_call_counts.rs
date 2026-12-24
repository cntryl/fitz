//! A call that ingress refuses counts as a failed call, like one that the RPC
//! domain refuses.
//!
//! The counters belong to the process, so this file holds a single test.

mod fixtures;

use fitz::protocol::error_codes::rpc;
use fitz::runtime::{DeliveryError, Envelope, MailboxSink};
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fixtures::transport::*;
use std::sync::Arc;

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

/// The calls counted so far, and how many of them failed.
fn counted() -> (u64, u64) {
    let metrics = fitz::observability::metrics();
    (
        metrics.counter_get("fitz_rpc_requests_total"),
        metrics.counter_get("fitz_rpc_failure_total"),
    )
}

async fn refusal(caller: &mut TcpRpcConnector, route: &str) -> u16 {
    caller
        .send_frame(&build_rpc_request(route, "run", b"body"))
        .await
        .expect("send call");
    let answer = caller.recv_frame(5_000).await.expect("refusal");
    let answer = parse_rpc_response_delivery(&answer).expect("terminal response");
    fitz::protocol::rpc_codec::decode_error_body(&answer.body)
        .expect("error answer")
        .0
}

#[tokio::test]
async fn should_count_calls_that_never_reach_the_rpc_domain() {
    // Arrange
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
    let after_denied = counted();
    let unreadable = refusal(&mut caller, "kv://acme/jobs/reports").await;
    let after_unreadable = counted();
    replace_domain(DeliveryError::MailboxFull {
        capacity: 1,
        current_len: 1,
    });
    let busy = refusal(&mut caller, route).await;
    let after_busy = counted();
    // The domain has this call and counts it when it gets there.
    replace_domain(DeliveryError::Timeout);
    let undecided = refusal(&mut caller, route).await;
    let after_undecided = counted();

    // Assert
    assert_eq!(start, (0, 0));
    assert_eq!((denied, after_denied), (rpc::ERR_UNAUTHORIZED, (1, 1)));
    assert_eq!(
        (unreadable, after_unreadable),
        (rpc::ERR_INVALID_ROUTE, (2, 2))
    );
    assert_eq!((busy, after_busy), (rpc::ERR_BUSY, (3, 3)));
    assert_eq!((undecided, after_undecided), (rpc::ERR_TIMEOUT, (3, 3)));
}
