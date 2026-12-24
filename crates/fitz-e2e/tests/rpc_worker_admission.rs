//! Calls the broker cannot hand to a worker cost only themselves.

mod fixtures;

use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Slots of one connection, as HELLO states them.
const MAX_IN_FLIGHT: usize = 64;

/// A server with the default message limit, and with it the default limit on what
/// it buffers for one connection.
async fn start_server() -> TestServer {
    TestServer::start_with_max_message_bytes(1024 * 1024)
        .await
        .expect("start server")
}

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

async fn subscribe<C: RpcConnector>(server: &TestServer, route: &str, max_concurrent: u32) -> C {
    let mut worker = C::connect(server).await.expect("worker");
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

/// Sends calls to workers that do not read until one is refused.
/// Returns how many calls were accepted, and the refusal.
async fn send_until_refused(
    server: &TestServer,
    caller: &mut TcpRpcConnector,
    new_call: impl Fn() -> Vec<u8>,
) -> (usize, Vec<u8>) {
    let mut accepted = 0;
    loop {
        caller.send_frame(&new_call()).await.expect("send call");
        // The broker also bounds what it buffers for the caller. One call at a
        // time keeps that limit out of these tests.
        let taken = async {
            while server.runtime.rpc_requests_pending() == accepted {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            refusal = caller.recv_frame(10_000) => return (accepted, refusal.expect("refusal")),
            () = taken => accepted += 1,
        }
    }
}

/// Fills the outbound queue of a route's only worker, which does not read.
async fn fill_worker_queue(
    server: &TestServer,
    caller: &mut TcpRpcConnector,
    route: &str,
) -> (usize, Vec<u8>) {
    let new_call = || build_rpc_request(route, "", &vec![7; 1_000_000]);
    send_until_refused(server, caller, new_call).await
}

/// A worker that stops reading long enough for its outbound queue to fill gets
/// the calls that fit, and the next one is refused.
#[tokio::test(flavor = "multi_thread")]
async fn should_refuse_only_the_call_a_full_worker_queue_cannot_take() {
    // Arrange
    const CREDIT: u32 = 60;
    let server = start_server().await;
    let route = "rpc://pressure/service/upload";
    let worker = subscribe::<TcpRpcConnector>(&server, route, CREDIT).await;
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");

    // Act
    let (accepted, refusal) = fill_worker_queue(&server, &mut caller, route).await;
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
    let server = start_server().await;
    let route = "rpc://pressure/service/upload";
    let _stuck = subscribe::<TcpRpcConnector>(&server, route, CREDIT).await;
    let mut filler = TcpRpcConnector::connect(&server).await.expect("caller");
    fill_worker_queue(&server, &mut filler, route).await;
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

/// Longer than a worker's connection may take no data although some waits.
const LONGER_THAN_THE_STALL_LIMIT: Duration = Duration::from_secs(6);

#[tokio::test(flavor = "multi_thread")]
async fn should_close_workers_that_stopped_reading_after_the_last_call() {
    // Arrange
    const CREDIT: u32 = 60;
    let server = start_server().await;
    let [tcp_route, ws_route] = ["rpc://pressure/tcp/upload", "rpc://pressure/ws/upload"];
    let _tcp = subscribe::<TcpRpcConnector>(&server, tcp_route, CREDIT).await;
    let _ws = subscribe::<WsRpcConnector>(&server, ws_route, CREDIT).await;
    for route in [tcp_route, ws_route] {
        let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
        fill_worker_queue(&server, &mut caller, route).await;
    }

    // Act
    let quiet_since = Instant::now();
    while !server.runtime.rpc_list_workers(None).is_empty() {
        assert!(
            quiet_since.elapsed() < Duration::from_secs(60),
            "still open"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Assert
    assert_eq!(server.runtime.rpc_requests_pending(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn should_keep_a_slow_worker_that_still_reads() {
    // Arrange
    const CREDIT: u32 = 60;
    let server = start_server().await;
    let route = "rpc://pressure/service/upload";
    let mut worker = subscribe::<TcpRpcConnector>(&server, route, CREDIT).await;
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let (accepted, _) = fill_worker_queue(&server, &mut caller, route).await;
    let pause = LONGER_THAN_THE_STALL_LIMIT / u32::try_from(accepted / 2).unwrap();

    // Act
    let mut calls = Vec::new();
    for read in 0..accepted {
        let delivery = worker.recv_frame(10_000).await.expect("delivery");
        calls.push(parse_rpc_request_delivery(&delivery).expect("call"));
        if read < accepted / 2 {
            tokio::time::sleep(pause).await;
        }
    }
    for call in calls {
        let response = build_rpc_response_delivery(call.correlation_id, 0, true, b"done");
        worker.send_frame(&response).await.expect("send response");
    }
    let answered = answers(&mut caller, accepted).await;

    // Assert
    assert_eq!(answered, [("ok".to_string(), accepted)]);
}

/// A connection of `realm`, whose calls stay in the route family of that realm.
async fn connect_to_realm(server: &TestServer, realm: &str) -> TcpRpcConnector {
    let mut client = TcpRpcConnector::connect(server).await.expect("connect");
    let connect = build_connect_frame(realm, &generate_test_jwt(realm));
    client.send_frame(&connect).await.expect("send connect");
    client
}

async fn subscribe_in_realm(server: &TestServer, realm: &str, credit: u32) -> TcpRpcConnector {
    let mut worker = connect_to_realm(server, realm).await;
    let route = format!("rpc://{realm}/service/upload");
    let subscribe = build_rpc_subscribe_with_max_concurrent(&route, credit);
    let subscribed = worker.request(&subscribe, 2_000).await.expect("subscribe");
    assert_eq!(parse_rpc_response(&subscribed).1, 0);
    worker
}

#[tokio::test(flavor = "multi_thread")]
async fn should_serve_a_family_next_to_one_whose_workers_stopped_reading() {
    // Arrange
    const CREDIT: u32 = 60;
    const CALLS: usize = 20;
    let families = [("stuck", 1), ("healthy", 2)];
    let server = TestServer::start_with_auth_route_families(vec![1, 2], families)
        .await
        .expect("start server");
    let call = |realm: &str| {
        let route = format!("rpc://{realm}/service/upload");
        // The calls one connection may have in flight must fill 64 MiB.
        build_rpc_request(&route, "", &vec![7; 2_000_000])
    };
    let mut stuck = Vec::new();
    for _ in 0..4 {
        stuck.push(subscribe_in_realm(&server, "stuck", CREDIT).await);
    }
    let mut filler = connect_to_realm(&server, "stuck").await;
    let (_, refusal) = send_until_refused(&server, &mut filler, || call("stuck")).await;
    let worker = subscribe_in_realm(&server, "healthy", CREDIT).await;
    let serving = tokio::spawn(serve(worker));
    let mut caller = connect_to_realm(&server, "healthy").await;

    // Act
    let mut outcomes = Vec::new();
    for _ in 0..CALLS {
        let answer = caller.request(&call("healthy"), 10_000).await;
        outcomes.push(outcome(&answer.expect("answer")));
    }
    serving.abort();

    // Assert
    // Not 5: the caller's own limit of calls in flight must not end the filling.
    assert!(["6005", "6050"].contains(&outcome(&refusal).as_str()));
    assert_eq!(outcomes, vec!["ok"; CALLS]);
}

/// Refuses more calls than the connection has slots, then fills every slot.
async fn outcomes_after_refusals(
    server: &TestServer,
    refused_call: impl Fn(&str) -> Vec<u8>,
) -> [Vec<(String, usize)>; 2] {
    let route = "rpc://slots/service/echo";
    let slots = u32::try_from(MAX_IN_FLIGHT).unwrap();
    let mut worker = subscribe::<TcpRpcConnector>(server, route, slots).await;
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
    let server = start_server().await;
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
