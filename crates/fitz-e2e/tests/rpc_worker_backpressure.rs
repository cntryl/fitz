//! Workers and callers that keep their connections while calls wait for room.

mod fixtures;

use fitz::protocol::error_codes::{protocol, rpc};
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;
use std::time::{Duration, Instant};

const KIB: usize = 1024;
const ROUTE: &str = "rpc://acme/service/upload";
const TIMEOUT_MS: u64 = 60_000;
const DONE: u16 = 0;
/// From the connection, and from the RPC domain.
const BUSY: [u16; 2] = [protocol::ERR_BUSY, rpc::ERR_BUSY];

/// How a call ended for its caller: [`DONE`], or the error code.
fn outcome(answer: &[u8]) -> u16 {
    let body = parse_rpc_response_delivery(answer).expect("response").body;
    fitz::protocol::rpc_codec::decode_error_body(&body).map_or(DONE, |(code, _)| code)
}

async fn connect(server: &TestServer) -> TcpRpcConnector {
    TcpRpcConnector::connect(server).await.expect("connect")
}

async fn authenticate(server: &TestServer) -> TcpRpcConnector {
    let mut client = connect(server).await;
    let connect = build_connect_frame("acme", &generate_test_jwt("acme"));
    client.send_frame(&connect).await.expect("send CONNECT");
    // Wait for the authenticated session before counting load. Pipelining a large
    // call behind CONNECT can exhaust the shared pre-HELLO budget.
    let probe = build_rpc_request("rpc://acme/service/probe", "", b"");
    client
        .request(&probe, TIMEOUT_MS)
        .await
        .expect("authenticated session");
    client
}

async fn subscribe(mut worker: TcpRpcConnector, credit: u32) -> TcpRpcConnector {
    let subscribe = build_rpc_subscribe_with_max_concurrent(ROUTE, credit);
    let subscribed = worker.request(&subscribe, TIMEOUT_MS).await;
    assert_eq!(parse_rpc_response(&subscribed.expect("subscribe")).1, 0);
    worker
}

/// Answers each call with `answer_bytes` before it reads the next one.
async fn serve(mut worker: TcpRpcConnector, answer_bytes: usize) {
    let body = vec![7; answer_bytes];
    while let Ok(call) = worker.recv_frame(TIMEOUT_MS).await {
        let call = parse_rpc_request_delivery(&call).expect("call");
        let answer = build_rpc_response_delivery(call.correlation_id, 0, true, &body);
        if worker.send_frame(&answer).await.is_err() {
            break;
        }
    }
}

/// Sends calls of 1 MB, each when the RPC domain has the one before. The room that
/// the broker has for the caller thus refuses none.
async fn send_large_calls(server: &TestServer, caller: &mut TcpRpcConnector, calls: usize) {
    let call = |_| build_rpc_request(ROUTE, "", &vec![7; 1_000_000]);
    for sent in 0..calls {
        caller.send_frame(&call(sent)).await.expect("send call");
        while server.runtime.rpc_requests_pending() <= sent {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

async fn outcomes(caller: &mut TcpRpcConnector, calls: usize) -> Vec<u16> {
    let mut outcomes = Vec::new();
    for _ in 0..calls {
        let answer = caller.recv_frame(TIMEOUT_MS).await;
        outcomes.push(outcome(&answer.expect("terminal answer")));
    }
    outcomes
}

/// What the admin API exports for `fitz_rpc_worker_queue_full_total`.
async fn exported_full_queues(server: &TestServer) -> f64 {
    let client = reqwest::Client::builder().no_proxy().build();
    let page = format!("http://{}/api/v1/all/metrics", server.ws_addr);
    let answer = client.expect("client").get(page).send().await;
    let body = answer.expect("metrics").text().await.expect("body");
    let metrics: serde_json::Value = serde_json::from_str(&body).expect("JSON");
    let samples = metrics["samples"].as_array().expect("samples");
    samples
        .iter()
        .find(|sample| sample["name"] == "fitz_rpc_worker_queue_full_total")
        .map_or(0.0, |sample| sample["value"].as_f64().expect("value"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_export_how_often_a_worker_had_no_room_for_a_call() {
    // Arrange
    std::env::set_var("FITZ_ADMIN_AUTH_MODE", "open");
    let server = TestServer::start().await.expect("start server");
    let _stuck = subscribe(connect(&server).await, 60).await;
    let mut caller = connect(&server).await;
    let before = exported_full_queues(&server).await;

    // Act
    send_large_calls(&server, &mut caller, 60).await;

    // Assert
    assert!(exported_full_queues(&server).await > before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_finish_every_call_of_a_worker_that_pauses_with_a_full_queue() {
    // Arrange
    const CALLS: usize = 60;
    let server = TestServer::start().await.expect("start server");
    let worker = subscribe(connect(&server).await, 60).await;
    let mut caller = connect(&server).await;
    send_large_calls(&server, &mut caller, CALLS).await;

    // Act
    tokio::time::sleep(Duration::from_secs(6)).await;
    let working = tokio::spawn(serve(worker, 4));
    let outcomes = outcomes(&mut caller, CALLS).await;

    // Assert
    assert_eq!(outcomes, [DONE; CALLS]);
    assert_eq!(server.runtime.rpc_list_workers(None).len(), 1);
    working.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_keep_a_worker_connected_when_a_burst_of_calls_fills_its_queue() {
    // Arrange
    const CALLS: usize = 60;
    let server = TestServer::start().await.expect("start server");
    let worker = subscribe(connect(&server).await, 60).await;
    let mut caller = connect(&server).await;

    // Act
    for _ in 0..CALLS {
        let call = build_rpc_request(ROUTE, "", &vec![7; 1_000_000]);
        caller.send_frame(&call).await.expect("send call");
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let working = tokio::spawn(serve(worker, 4));
    let outcomes = outcomes(&mut caller, CALLS).await;

    // Assert
    // The caller's own room for frames that wait can refuse some of the burst.
    let expected = |outcome: &u16| *outcome == DONE || BUSY.contains(outcome);
    assert!(outcomes.iter().all(expected), "{outcomes:?}");
    assert_eq!(server.runtime.rpc_list_workers(None).len(), 1);
    working.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_serve_calls_next_to_a_worker_that_does_not_read() {
    // Arrange
    const CALLS: usize = 20;
    let server = TestServer::start().await.expect("start server");
    let _stuck = subscribe(connect(&server).await, 60).await;
    let mut filler = connect(&server).await;
    send_large_calls(&server, &mut filler, 60).await;
    let healthy = subscribe(connect(&server).await, 60).await;
    let working = tokio::spawn(serve(healthy, 4));
    let mut caller = connect(&server).await;

    // Act
    let mut outcomes = Vec::new();
    for _ in 0..CALLS {
        let call = build_rpc_request(ROUTE, "", &vec![7; 1_000_000]);
        let answer = caller.request(&call, TIMEOUT_MS).await.expect("answer");
        outcomes.push(outcome(&answer));
    }

    // Assert
    assert_eq!(outcomes, [DONE; CALLS]);
    working.abort();
}

/// Calls and answers of the largest size take more room than the family has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_keep_every_reading_client_when_large_calls_need_more_room_than_there_is() {
    // Arrange
    const LARGEST: usize = 256 * KIB;
    const SESSION_BYTES: usize = 2 * LARGEST;
    const SHARED_BYTES: usize = 4 * LARGEST;
    const CALLERS: usize = 16;
    const WORKERS: usize = 4;
    const CALLS: usize = 20;
    let server =
        TestServer::start_with_transport_limits(&[("acme", 1)], SESSION_BYTES, SHARED_BYTES);
    let server = server.await.expect("start server");
    for _ in 0..WORKERS {
        let worker = subscribe(authenticate(&server).await, 64).await;
        tokio::spawn(serve(worker, LARGEST - KIB));
    }

    let full_queues =
        || fitz::observability::metrics().counter_get("fitz_rpc_worker_queue_full_total");
    let full_queues_before = full_queues();

    let mut clients = Vec::with_capacity(CALLERS);
    for _ in 0..CALLERS {
        clients.push(authenticate(&server).await);
    }
    // Start with genuine pressure even if the workers normally drain each
    // call before the next connection finishes authenticating.
    // A probe response can arrive just before its delivery credit returns.
    let stalled = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(hold) = server.stall_domain("rpc") {
                break hold;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("authentication probes release their RPC credits");

    // Act
    let mut callers = tokio::task::JoinSet::new();
    for mut caller in clients {
        callers.spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut done = 0;
            while done < CALLS && Instant::now() < deadline {
                let call = build_rpc_request(ROUTE, "", &vec![7; LARGEST - KIB]);
                let answer = caller.request(&call, TIMEOUT_MS).await;
                // A terminal success must include the whole forwarded body.
                match answer.map(|answer| {
                    let delivery = parse_rpc_response_delivery(&answer).expect("response");
                    let code = fitz::protocol::rpc_codec::decode_error_body(&delivery.body)
                        .map_or(DONE, |(code, _)| code);
                    if code == DONE {
                        assert_eq!(delivery.body.len(), LARGEST - KIB);
                    }
                    code
                }) {
                    Ok(DONE) => done += 1,
                    Ok(code) if BUSY.contains(&code) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    other => return Err(format!("{other:?} after {done} calls")),
                }
            }
            Ok((caller, done))
        });
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while server.transport_bytes_held() < SHARED_BYTES + SESSION_BYTES {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the initial calls fill the family budget");
    drop(stalled);
    let ended = callers.join_all().await;

    // Assert
    let done: Vec<_> = ended.iter().map(|end| end.as_ref().map(|e| e.1)).collect();
    assert_eq!(done, vec![Ok(CALLS); CALLERS]);
    assert_eq!(server.runtime.session_count(), CALLERS + WORKERS);
    assert!(full_queues() > full_queues_before, "no limit was reached");
}
