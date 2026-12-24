//! A call that ends early costs neither other callers nor its worker's connection.

mod fixtures;

use bytes::BufMut;
use fitz_e2e::testkit::TestServer;
use fixtures::transport::*;
use std::time::Duration;
use uuid::Uuid;

fn frame(message_type: u16, payload: &[u8]) -> Vec<u8> {
    let mut builder = FrameBuilder::new();
    builder.encode_field(message_type, payload);
    builder.build()
}

fn subscribe(route: &str, max_concurrent: u32, supports_cancellation: bool) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.put_u32(u32::try_from(route.len()).unwrap());
    payload.put_slice(route.as_bytes());
    payload.put_u32(max_concurrent);
    payload.put_u8(u8::from(supports_cancellation));
    frame(300, &payload)
}

async fn connect_worker(
    server: &TestServer,
    route: &str,
    max_concurrent: u32,
    supports_cancellation: bool,
) -> TcpRpcConnector {
    let mut worker = TcpRpcConnector::connect(server).await.expect("worker");
    let subscribed = worker
        .request(
            &subscribe(route, max_concurrent, supports_cancellation),
            2_000,
        )
        .await
        .expect("subscribe");
    assert_eq!(parse_rpc_response(&subscribed).1, 0);
    worker
}

/// A request without a time budget.
fn request(id: Uuid, route: &str, body: &[u8]) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.put_slice(id.as_bytes());
    payload.put_u32(u32::try_from(route.len()).unwrap());
    payload.put_slice(route.as_bytes());
    payload.put_u32(u32::try_from(body.len()).unwrap());
    payload.put_slice(body);
    payload.put_u8(0);
    frame(302, &payload)
}

fn cleanup_ack(id: Uuid) -> Vec<u8> {
    let mut payload = vec![3];
    payload.put_slice(id.as_bytes());
    let mut builder = FrameBuilder::new().with_correlation(0);
    builder.encode_field(304, &payload);
    builder.build()
}

fn error_code(answer: &RpcResponseDelivery) -> u16 {
    fitz::protocol::rpc_codec::decode_error_body(&answer.body)
        .expect("error answer")
        .0
}

#[tokio::test]
async fn should_free_worker_slot_at_the_deadline_when_cleanup_was_confirmed_before() {
    // Arrange
    let server = TestServer::start_with_rpc_timeout(Duration::from_secs(1))
        .await
        .expect("start server");
    let route = "rpc://deadline/service/worker/run";
    let mut worker = connect_worker(&server, route, 1, true).await;
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    caller
        .send_frame(&request(Uuid::new_v4(), route, b"stopped by the worker"))
        .await
        .expect("send call");
    let delivery = worker.recv_frame(2_000).await.expect("delivery");
    let invocation = parse_rpc_request_delivery(&delivery)
        .unwrap()
        .correlation_id;

    // Act
    worker
        .send_frame(&cleanup_ack(invocation))
        .await
        .expect("confirm cleanup");
    let answer = caller.recv_frame(3_000).await.expect("timeout answer");
    caller
        .send_frame(&request(Uuid::new_v4(), route, b"next"))
        .await
        .expect("send next call");
    let next = worker.recv_frame(2_000).await.expect("next delivery");

    // Assert
    let answer = parse_rpc_response_delivery(&answer).expect("answer");
    assert_eq!(error_code(&answer), 6007);
    let next = parse_rpc_request_delivery(&next).expect("the next call, not a cancellation");
    assert_eq!(next.body, b"next");
}

/// Streams chunks until told to stop; returns whether a cancellation arrived.
async fn stream_until_cancelled(mut worker: TcpRpcConnector) -> bool {
    let delivery = worker.recv_frame(5_000).await.expect("delivery");
    let id = parse_rpc_request_delivery(&delivery)
        .unwrap()
        .correlation_id;
    for seq in 0..1_000 {
        let chunk = build_rpc_response_delivery(id, seq, false, b"chunk");
        if worker.send_frame(&chunk).await.is_err() {
            return false;
        }
        while let Ok(frame) = worker.recv_frame(2).await {
            let (message_type, payload) = FrameParser::new(&frame).next_field().expect("field");
            if message_type == 305 && payload.first() == Some(&2) {
                return true;
            }
        }
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_cancel_a_streaming_worker_when_its_caller_disconnects() {
    // Arrange
    const STREAMS: usize = 40;
    let server = TestServer::start().await.expect("start server");
    let mut streams = Vec::new();
    for index in 0..STREAMS {
        let route = format!("rpc://streams/service/feed-{index}/run");
        let worker = connect_worker(&server, &route, 1, true).await;
        let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
        caller
            .send_frame(&request(Uuid::new_v4(), &route, b"start"))
            .await
            .expect("send call");
        streams.push((caller, tokio::spawn(stream_until_cancelled(worker))));
    }

    // Act
    let mut cancelled = 0;
    for (mut caller, worker) in streams {
        for _ in 0..5 {
            caller.recv_frame(5_000).await.expect("chunk");
        }
        drop(caller);
        cancelled += usize::from(worker.await.expect("worker"));
    }

    // Assert
    assert_eq!(cancelled, STREAMS);
}

#[tokio::test]
async fn should_fail_only_the_call_that_uses_the_whole_message_limit() {
    // Arrange
    const MAX_MESSAGE_BYTES: usize = 512 * 1024;
    let server = TestServer::start_with_max_message_bytes(MAX_MESSAGE_BYTES)
        .await
        .expect("start server");
    let route = "rpc://limits/service/echo/run";
    let mut worker = connect_worker(&server, route, 4, false).await;
    let mut first_caller = TcpRpcConnector::connect(&server).await.expect("caller");
    first_caller
        .send_frame(&request(Uuid::new_v4(), route, b"in flight"))
        .await
        .expect("send first call");
    let first = worker.recv_frame(2_000).await.expect("first delivery");
    let first_id = parse_rpc_request_delivery(&first).unwrap().correlation_id;
    let mut second_caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let overhead = request(Uuid::nil(), route, b"").len();
    let largest_request = request(
        Uuid::new_v4(),
        route,
        &vec![7; MAX_MESSAGE_BYTES - overhead],
    );
    assert_eq!(largest_request.len(), MAX_MESSAGE_BYTES);

    // Act
    second_caller
        .send_frame(&largest_request)
        .await
        .expect("send request at the limit");
    let refused = second_caller.recv_frame(2_000).await.expect("refusal");
    worker
        .send_frame(&build_rpc_response_delivery(first_id, 0, true, b"done"))
        .await
        .expect("answer first call");
    let answered = first_caller.recv_frame(2_000).await.expect("first answer");

    // Assert
    let refused = parse_rpc_response_delivery(&refused).expect("refusal");
    assert_eq!(error_code(&refused), 6008);
    let answered = parse_rpc_response_delivery(&answered).expect("first answer");
    assert_eq!(answered.body, b"done");
    assert_eq!(server.runtime.rpc_list_workers(None).len(), 1);
}
