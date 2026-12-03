//! Recovery qualification against a separately resource-capped broker.
mod fixtures;
#[path = "constrained_runtime/s3.rs"]
mod s3;

use fixtures::transport::*;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

const KV: &str = "kv://test/resources/state";

fn inspect_container(name: &str) -> serde_json::Value {
    let output = std::process::Command::new("docker")
        .args(["inspect", name])
        .output()
        .expect("inspect capped broker");
    assert!(output.status.success(), "docker inspect failed");
    let containers: Vec<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
    let container = containers.into_iter().next().expect("broker container");
    assert_eq!(container["HostConfig"]["NanoCpus"], 250_000_000);
    assert_eq!(container["HostConfig"]["Memory"], 536_870_912);
    assert_eq!(container["HostConfig"]["MemorySwap"], 536_870_912);
    assert_eq!(container["State"]["Running"], true);
    assert_eq!(container["State"]["OOMKilled"], false);
    assert_eq!(container["RestartCount"], 0);
    container
}

async fn monitor_health(endpoint: String, finished: Arc<AtomicBool>) -> (u64, u64) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let mut samples = 0;
    let mut maximum_millis = 0;
    while !finished.load(Ordering::Acquire) {
        let started = std::time::Instant::now();
        let health = client
            .get(format!("{endpoint}/healthz"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap();
        assert_eq!(
            health["status"], "ready",
            "broker must remain ready under load"
        );
        samples += 1;
        maximum_millis = maximum_millis.max(u64::try_from(started.elapsed().as_millis()).unwrap());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    (samples, maximum_millis)
}

async fn connect(address: SocketAddr) -> TestClient {
    TestClient::new(address)
        .await
        .expect("external broker connection")
}

fn field(response: &[u8]) -> (u16, Vec<u8>) {
    let mut parser = FrameParser::new(response);
    let result = parser.next_field().expect("response field");
    assert!(parser.next_field().is_none(), "one response field");
    result
}

async fn request(client: &mut TestClient, frame: &[u8], expected: u16) -> Vec<u8> {
    client.send_frame(frame).await.unwrap();
    let (kind, payload) = field(&client.recv_frame(60_000).await.unwrap());
    assert_eq!(kind, expected, "response type");
    assert_eq!(
        payload.first(),
        Some(&0),
        "operation {expected} failed: {payload:?}"
    );
    payload
}

async fn smoke(address: SocketAddr, suffix: &str) {
    let mut client = connect(address).await;
    let mut receiver = connect(address).await;
    let body = suffix.as_bytes();

    let route = format!("notice://test/resources/{suffix}");
    request(&mut receiver, &build_notice_subscribe(&route), 501).await;
    client
        .send_frame(&build_notice_publish(&route, "test", body))
        .await
        .unwrap();
    let delivery = parse_notice_delivery(&receiver.recv_frame(30_000).await.unwrap()).unwrap();
    assert_eq!(delivery.body, body);

    let route = format!("rpc://test/resources/{suffix}");
    request(&mut receiver, &build_rpc_subscribe(&route), 300).await;
    client
        .send_frame(&build_rpc_request(&route, "", body))
        .await
        .unwrap();
    let delivery = parse_rpc_request_delivery(&receiver.recv_frame(30_000).await.unwrap()).unwrap();
    assert_eq!(delivery.body, body);
    receiver
        .send_frame(&build_rpc_response_delivery(
            delivery.correlation_id,
            0,
            true,
            body,
        ))
        .await
        .unwrap();
    let reply = parse_rpc_response_delivery(&client.recv_frame(30_000).await.unwrap()).unwrap();
    assert_eq!(reply.body, body);
    assert!(reply.stream_end);

    let route = format!("lease://test/resources/{suffix}");
    let acquired = request(
        &mut client,
        &build_lease_acquire_immediate(&route, "driver", 30),
        400,
    )
    .await;
    let token = parse_lease_token_response(&acquired).unwrap();
    request(
        &mut client,
        &build_lease_release(&route, "driver", token),
        402,
    )
    .await;

    let route = format!("schedule://test/resources/{suffix}/run");
    request(
        &mut client,
        &build_schedule_create(&route, "0 0 1 1 *", body),
        700,
    )
    .await;
    request(&mut client, &build_schedule_cancel(&route), 701).await;

    let route = format!("stream://test/resources/{suffix}");
    let started = request(&mut client, &build_stream_begin(&route), 600).await;
    let id = parse_stream_session_id(&started).unwrap();
    request(&mut client, &build_stream_append(id, 0, body), 601).await;
    request(&mut client, &build_stream_commit(id), 602).await;
    let readback = request(&mut client, &build_stream_read(&route, 0), 604).await;
    assert!(readback.windows(body.len()).any(|bytes| bytes == body));

    let started = request(&mut client, &build_kv_begin(KV, 1), 100).await;
    let id = parse_kv_tx_id(&started).unwrap();
    request(&mut client, &build_kv_put(id, KV, body, body), 104).await;
    request(&mut client, &build_kv_commit(id, KV, 1), 101).await;
    let started = request(&mut client, &build_kv_begin(KV, 0), 100).await;
    let id = parse_kv_tx_id(&started).unwrap();
    let readback = request(&mut client, &build_kv_get(id, KV, body), 103).await;
    assert_eq!(extract_kv_value(&readback).unwrap(), body);
    request(&mut client, &build_kv_rollback(id, KV), 102).await;

    let route = format!("queue://test/resources/{suffix}");
    request(&mut client, &build_queue_enqueue(&route, body), 200).await;
    let reserved = request(&mut client, &build_queue_dequeue(&route), 202).await;
    assert_eq!(
        extract_queue_messages(&reserved).unwrap(),
        vec![body.to_vec()]
    );
    ack(&mut client, &route, &reserved).await;
}

async fn ack(client: &mut TestClient, route: &str, reserved: &[u8]) {
    let count = u32::from_be_bytes(reserved[1..5].try_into().unwrap());
    assert_eq!(count, 1);
    let mut payload = Vec::new();
    payload.extend_from_slice(&u32::try_from(route.len()).unwrap().to_be_bytes());
    payload.extend_from_slice(route.as_bytes());
    payload.extend_from_slice(&reserved[5..21]); // message ID and reservation token
    let mut builder = FrameBuilder::new();
    builder.encode_field(204, &payload);
    request(client, &builder.build(), 204).await;
}
