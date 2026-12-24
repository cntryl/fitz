//! Calls the broker cannot hand to a worker cost only themselves.

mod fixtures;

use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;
use std::collections::BTreeMap;

/// Slots of one connection, as HELLO states them.
const MAX_IN_FLIGHT: usize = 64;

/// How a call ended for its caller: `ok`, or the error code.
fn outcome(answer: &[u8]) -> String {
    let body = parse_rpc_response_delivery(answer).expect("response").body;
    fitz::protocol::rpc_codec::decode_error_body(&body)
        .map_or_else(|_| "ok".to_string(), |(code, _)| code.to_string())
}

/// Answers every call it receives.
async fn serve(mut worker: TcpRpcConnector) {
    while let Ok(delivery) = worker.recv_frame(10_000).await {
        let call = parse_rpc_request_delivery(&delivery).expect("call");
        let response = build_rpc_response_delivery(call.correlation_id, 0, true, b"done");
        worker.send_frame(&response).await.expect("send response");
    }
}

async fn subscribe(server: &TestServer, route: &str, max_concurrent: u32) -> TcpRpcConnector {
    let mut worker = TcpRpcConnector::connect(server).await.expect("worker");
    let subscribed = worker
        .request(
            &build_rpc_subscribe_with_max_concurrent(route, max_concurrent),
            2_000,
        )
        .await
        .expect("subscribe");
    assert_eq!(parse_rpc_response(&subscribed).1, 0);
    worker
}

/// Counts how the next `calls` answers end their calls.
async fn answers(caller: &mut TcpRpcConnector, calls: usize) -> Vec<(String, usize)> {
    let mut outcomes = BTreeMap::new();
    for _ in 0..calls {
        let answer = caller.recv_frame(10_000).await.expect("terminal answer");
        *outcomes.entry(outcome(&answer)).or_default() += 1;
    }
    outcomes.into_iter().collect()
}

/// Sends large calls to a worker that does not read until one is refused.
/// Returns how many calls were accepted, and the refusal.
async fn fill_worker_queue(
    server: &TestServer,
    caller: &mut TcpRpcConnector,
    route: &str,
    credit: u32,
) -> (usize, Vec<u8>) {
    let body = vec![7; 1_000_000];
    for accepted in 0..credit as usize {
        caller
            .send_frame(&build_rpc_request(route, "", &body))
            .await
            .expect("send call inside the worker's credit");
        // The broker also bounds what it buffers for the caller. One call at a
        // time keeps that limit out of this test.
        while server.runtime.rpc_requests_pending() == accepted {
            if let Ok(refusal) = caller.recv_frame(20).await {
                return (accepted, refusal);
            }
        }
    }
    panic!("the worker's outbound queue never filled");
}

/// A worker that stops reading long enough for its outbound queue to fill gets
/// the calls that fit, and the next one is refused.
#[tokio::test(flavor = "multi_thread")]
async fn should_refuse_only_the_call_a_full_worker_queue_cannot_take() {
    // Arrange
    const CREDIT: u32 = 60;
    let server = TestServer::start().await.expect("start server");
    let route = "rpc://pressure/service/upload";
    let worker = subscribe(&server, route, CREDIT).await;
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");

    // Act
    let (accepted, refusal) = fill_worker_queue(&server, &mut caller, route, CREDIT).await;
    let worker = tokio::spawn(serve(worker));
    let answered = answers(&mut caller, accepted).await;
    let connected_workers = server.runtime.rpc_list_workers(None).len();
    worker.abort();

    // Assert
    assert_eq!(outcome(&refusal), "6005");
    assert_eq!(answered, [("ok".to_string(), accepted)]);
    assert_eq!(connected_workers, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn should_serve_calls_next_to_a_worker_that_stopped_reading() {
    // Arrange
    const CREDIT: u32 = 60;
    const CALLS: usize = 10;
    let server = TestServer::start().await.expect("start server");
    let route = "rpc://pressure/service/upload";
    let _stuck = subscribe(&server, route, CREDIT).await;
    let mut filler = TcpRpcConnector::connect(&server).await.expect("caller");
    fill_worker_queue(&server, &mut filler, route, CREDIT).await;
    let healthy = tokio::spawn(serve(subscribe(&server, route, CREDIT).await));
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let call = build_rpc_request(route, "", &vec![7; 1_000_000]);

    // Act
    let mut outcomes = Vec::new();
    for _ in 0..CALLS {
        let answer = caller.request(&call, 10_000).await.expect("answer");
        outcomes.push(outcome(&answer));
    }
    healthy.abort();

    // Assert
    assert_eq!(outcomes, vec!["ok"; CALLS]);
}

/// Refuses more calls than the connection has slots, then fills every slot.
async fn outcomes_after_refusals(
    server: &TestServer,
    refused_call: impl Fn(&str) -> Vec<u8>,
) -> [Vec<(String, usize)>; 2] {
    let route = "rpc://slots/service/echo";
    let slots = u32::try_from(MAX_IN_FLIGHT).unwrap();
    let mut worker = subscribe(server, route, slots).await;
    let mut caller = TcpRpcConnector::connect(server).await.expect("caller");
    let mut refusals = BTreeMap::new();
    for _ in 0..=MAX_IN_FLIGHT {
        let refusal = caller.request(&refused_call(route), 10_000).await;
        let refusal = outcome(&refusal.expect("refusal"));
        *refusals.entry(refusal).or_default() += 1;
    }

    // The worker answers only after it holds every call, so all of them are in
    // flight together.
    let answering = tokio::spawn(async move {
        let mut calls = Vec::new();
        for _ in 0..MAX_IN_FLIGHT {
            let delivery = worker.recv_frame(10_000).await.expect("delivery");
            calls.push(parse_rpc_request_delivery(&delivery).expect("call"));
        }
        for call in calls {
            let response = build_rpc_response_delivery(call.correlation_id, 0, true, b"done");
            worker.send_frame(&response).await.expect("send response");
        }
        worker
    });
    for _ in 0..MAX_IN_FLIGHT {
        caller
            .send_frame(&build_rpc_request(route, "", b"x"))
            .await
            .expect("send call");
    }
    let accepted = answers(&mut caller, MAX_IN_FLIGHT).await;
    answering.abort();
    [refusals.into_iter().collect(), accepted]
}

fn refused_then_accepted() -> [Vec<(String, usize)>; 2] {
    [("6008", MAX_IN_FLIGHT + 1), ("ok", MAX_IN_FLIGHT)]
        .map(|(outcome, count)| vec![(outcome.to_string(), count)])
}

#[tokio::test(flavor = "multi_thread")]
async fn should_free_the_connection_slot_of_a_call_that_cannot_be_decoded() {
    // Arrange
    let server = TestServer::start().await.expect("start server");
    let truncated = |route: &str| {
        let call = build_rpc_request(route, "", b"x");
        let (message, body) = FrameParser::new(&call).next_field().expect("field");
        let mut builder = FrameBuilder::new();
        builder.encode_field(message, &body[..body.len() - 1]);
        builder.build()
    };

    // Act
    let outcomes = outcomes_after_refusals(&server, truncated).await;

    // Assert
    assert_eq!(outcomes, refused_then_accepted());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_free_the_connection_slot_of_a_call_too_large_to_deliver() {
    // Arrange
    const MAX_MESSAGE_BYTES: usize = 512 * 1024;
    let server = TestServer::start_with_max_message_bytes(MAX_MESSAGE_BYTES)
        .await
        .expect("start server");
    let at_the_limit = |route: &str| {
        let overhead = build_rpc_request(route, "", b"").len();
        build_rpc_request(route, "", &vec![7; MAX_MESSAGE_BYTES - overhead])
    };

    // Act
    let outcomes = outcomes_after_refusals(&server, at_the_limit).await;

    // Assert
    assert_eq!(outcomes, refused_then_accepted());
}
