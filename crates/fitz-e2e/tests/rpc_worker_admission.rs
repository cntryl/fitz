//! Calls and responses that arrive faster than the broker or a worker can take
//! them.

mod fixtures;

use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;
use std::collections::BTreeMap;
use std::time::Duration;

const CALLERS: usize = 300;
const WORKERS: usize = 100;
const CALLS_PER_CALLER: usize = 20;

/// How a call ended for its caller: `ok`, or the error code.
fn outcome(answer: &[u8]) -> String {
    let body = parse_rpc_response_delivery(answer).expect("response").body;
    fitz::protocol::rpc_codec::decode_error_body(&body)
        .map_or_else(|_| "ok".to_string(), |(code, _)| code.to_string())
}

/// Answers every call at once; returns (answered, frames that are not calls).
async fn serve(mut worker: TcpRpcConnector) -> (usize, usize) {
    let (mut answered, mut other_frames) = (0, 0);
    while let Ok(delivery) = worker.recv_frame(6_000).await {
        let Ok(call) = parse_rpc_request_delivery(&delivery) else {
            other_frames += 1;
            continue;
        };
        let response = build_rpc_response_delivery(call.correlation_id, 0, true, b"done");
        worker.send_frame(&response).await.expect("send response");
        answered += 1;
    }
    (answered, other_frames)
}

/// Makes calls one after the other and counts each outcome.
async fn call_repeatedly(
    mut caller: TcpRpcConnector,
    route: &'static str,
) -> BTreeMap<String, usize> {
    let mut outcomes = BTreeMap::new();
    for _ in 0..CALLS_PER_CALLER {
        caller
            .send_frame(&build_rpc_request(route, "", b"x"))
            .await
            .expect("send call");
        let answer = caller.recv_frame(6_000).await.expect("terminal answer");
        *outcomes.entry(outcome(&answer)).or_default() += 1;
    }
    outcomes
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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn should_deliver_every_worker_response_when_many_sessions_are_active() {
    // Arrange
    let server = TestServer::start_with_rpc_timeout(Duration::from_secs(2))
        .await
        .expect("start server");
    let route = "rpc://load/service/echo";
    let mut workers = Vec::new();
    for _ in 0..WORKERS {
        workers.push(tokio::spawn(serve(subscribe(&server, route, 32).await)));
    }

    // Act
    let mut callers = Vec::new();
    for _ in 0..CALLERS {
        let caller = TcpRpcConnector::connect(&server).await.expect("caller");
        callers.push(tokio::spawn(call_repeatedly(caller, route)));
    }
    let mut outcomes = BTreeMap::<String, usize>::new();
    for caller in callers {
        for (outcome, count) in caller.await.expect("caller") {
            *outcomes.entry(outcome).or_default() += count;
        }
    }
    let (mut answered, mut other_frames) = (0, 0);
    for worker in workers {
        let (served, other) = worker.await.expect("worker");
        answered += served;
        other_frames += other;
    }

    // Assert
    assert_eq!(
        outcomes.get("ok"),
        Some(&answered),
        "every answered call must succeed: caller outcomes {outcomes:?}, \
         unreadable frames sent back to workers {other_frames}"
    );
}

/// A worker that stops reading long enough for its outbound queue to fill gets
/// the calls that fit, and the rest are refused.
#[tokio::test(flavor = "multi_thread")]
async fn should_answer_busy_and_keep_the_worker_when_its_outbound_queue_is_full() {
    // Arrange
    const CALLS: u32 = 60;
    let server = TestServer::start().await.expect("start server");
    let route = "rpc://pressure/service/upload";
    let worker = subscribe(&server, route, CALLS).await;
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let body = vec![7; 1_000_000];

    // Act
    for _ in 0..CALLS {
        caller
            .send_frame(&build_rpc_request(route, "", &body))
            .await
            .expect("send call inside the worker's credit");
    }
    let refused = caller.recv_frame(10_000).await.expect("refused call");
    let worker = tokio::spawn(serve(worker));
    let mut outcomes = BTreeMap::from([(outcome(&refused), 1)]);
    for _ in 1..CALLS {
        let answer = caller.recv_frame(10_000).await.expect("terminal answer");
        *outcomes.entry(outcome(&answer)).or_default() += 1;
    }
    let connected_workers = server.runtime.rpc_list_workers(None).len();
    worker.abort();

    // Assert
    assert_eq!(
        outcomes.keys().collect::<Vec<_>>(),
        ["6005", "ok"],
        "{outcomes:?}"
    );
    assert_eq!(connected_workers, 1);
}
