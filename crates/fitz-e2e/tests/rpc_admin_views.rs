//! What the topology says about RPC calls that failed.
//!
//! It reads counters of the process, so this file holds a single test.

mod fixtures;

use fitz::api::http::Body;
use fitz::protocol::error_codes::rpc;
use fitz_e2e::testkit::{body, TestServer};
use fixtures::transport::*;
use serde_json::Value;
use std::time::{Duration, Instant};

const ROUTE: &str = "rpc://acme/jobs/reports/run";

async fn rpc_lane(server: &TestServer) -> Value {
    let request = hyper::http::Request::builder()
        .uri("/api/v1/topology")
        .body(Body::default())
        .expect("request");
    let response = fitz::api::admin::handlers::handle_request(request, server.runtime.clone())
        .await
        .expect("response");
    let bytes = body::to_bytes(response.into_body()).await.expect("body");
    let topology: Value = serde_json::from_slice(&bytes).expect("JSON");
    let lanes = topology["lanes"].as_array().expect("lanes");
    let lane = lanes.iter().find(|lane| lane["id"] == "rpc");
    lane.expect("RPC lane").clone()
}

/// The counters of a lane that say what went wrong lately.
fn recent_causes(lane: &Value) -> Vec<(&str, f64)> {
    let counters = lane["counters"].as_array().expect("counters");
    counters
        .iter()
        .map(|counter| {
            let key = counter["key"].as_str().expect("key");
            (key, counter["value"].as_f64().expect("value"))
        })
        .filter(|(key, _)| key.starts_with("recent_"))
        .collect()
}

async fn send_call(caller: &mut TcpRpcConnector, route: &str) {
    caller
        .send_frame(&build_rpc_request(route, "run", b"body"))
        .await
        .expect("send call");
}

async fn error_code(caller: &mut TcpRpcConnector) -> u16 {
    let answer = caller.recv_frame(5_000).await.expect("answer");
    let answer = parse_rpc_response_delivery(&answer).expect("terminal response");
    fitz::protocol::rpc_codec::decode_error_body(&answer.body)
        .expect("error answer")
        .0
}

#[tokio::test]
async fn should_mark_the_rpc_lane_for_a_lost_worker_rather_than_a_refused_caller() {
    // Arrange
    std::env::set_var("FITZ_ADMIN_AUTH_MODE", "open");
    let server = TestServer::start().await.expect("start server");
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let mut worker = TcpRpcConnector::connect(&server).await.expect("worker");

    // Act
    send_call(&mut caller, "kv://acme/jobs/reports").await;
    let refused = error_code(&mut caller).await;
    let after_refusal = rpc_lane(&server).await;
    worker
        .request(&build_rpc_subscribe(ROUTE), 2_000)
        .await
        .expect("subscribe");
    send_call(&mut caller, ROUTE).await;
    worker.recv_frame(5_000).await.expect("delivery");
    drop(worker);
    let lost = error_code(&mut caller).await;
    let mut after_loss = rpc_lane(&server).await;
    // The answer can arrive just before the broker counts it.
    let deadline = Instant::now() + Duration::from_secs(10);
    while recent_causes(&after_loss).is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
        after_loss = rpc_lane(&server).await;
    }

    // Assert
    assert_eq!(refused, rpc::ERR_INVALID_ROUTE);
    assert_eq!(after_refusal["state"], "flowing");
    assert_eq!(recent_causes(&after_refusal), []);
    assert_eq!(lost, rpc::ERR_WORKER_NOT_FOUND);
    assert_eq!(after_loss["state"], "pressure");
    assert_eq!(
        recent_causes(&after_loss),
        [("recent_lost_worker_calls", 1.0)]
    );
}
