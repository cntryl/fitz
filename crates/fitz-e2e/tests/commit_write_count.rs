//! The COMMIT write count covers requests refused before or inside the domain.

mod fixtures;

use fitz::protocol::error_codes::{decode_wire_error, kv, protocol, stream};
use fitz::protocol::payload_codec::PayloadDecoder;
use fitz::protocol::wire2::envelope::{Effect, ErrorClass};
use fitz::protocol::wire3::extensions::{
    encode_payload, ExtensionDirection, ExtensionField, COMMIT_WRITE_COUNT_FIELD_ID,
};
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use fitz::protocol::wire3::{COMMIT_WRITE_COUNT_CAPABILITY_ID, KV_GET_BATCH_CAPABILITY_ID};
use fixtures::transport::*;

const KV: &str = "kv://test/app/users";
const STREAM: &str = "stream://test/app/orders";
const TIMEOUT_MS: u64 = 5_000;

fn with_write_count(frame: &[u8], count: u64) -> Vec<u8> {
    let (header, core) = decode_message(frame, u32::MAX).unwrap();
    let payload = encode_payload(
        core,
        header.message_type,
        ExtensionDirection::ClientToBroker,
        &[ExtensionField {
            field_id: COMMIT_WRITE_COUNT_FIELD_ID,
            value: &count.to_be_bytes(),
        }],
    )
    .unwrap();
    encode_message(
        header.message_type,
        HeaderFlags::extensions_present(),
        header.correlation,
        &payload.value,
    )
}

async fn request(client: &mut impl TestConnectorClient, frame: &[u8]) -> Vec<u8> {
    let answer = client.request(frame, TIMEOUT_MS).await.unwrap();
    let (header, body) = decode_message(&answer, u32::MAX).unwrap();
    assert_eq!(
        header.correlation,
        decode_message(frame, u32::MAX).unwrap().0.correlation
    );
    body.to_vec()
}

async fn success(client: &mut impl TestConnectorClient, frame: &[u8]) -> Vec<u8> {
    let body = request(client, frame).await;
    assert_eq!(body.first(), Some(&0), "unexpected reply {body:?}");
    body
}

fn assert_mismatch(body: &[u8], code: u16) {
    let error = decode_wire_error(body).unwrap();
    assert_eq!(error.code, code);
    assert_eq!(error.class, ErrorClass::Domain);
    assert_eq!(error.effect, Effect::NotApplied);
}

#[tokio::test]
async fn should_refuse_a_kv_commit_after_transport_busy_skips_a_put() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpConnector::connect_with_capabilities(
        &server,
        &[KV_GET_BATCH_CAPABILITY_ID, COMMIT_WRITE_COUNT_CAPABILITY_ID],
    )
    .await
    .unwrap();
    let tx = parse_kv_tx_id(&success(&mut client, &build_kv_begin(KV, 1)).await).unwrap();

    // Hold all 64 request slots advertised in HELLO without blocking ingress.
    let backlog = server.hold_domain_requests("kv").unwrap();
    for _ in 0..64 {
        client
            .send_frame(&build_kv_get(tx, KV, b"key"))
            .await
            .unwrap();
    }
    let refused = request(&mut client, &build_kv_put(tx, KV, b"first", b"1")).await;
    assert_eq!(
        decode_wire_error(&refused).unwrap().code,
        protocol::ERR_BUSY
    );
    assert_eq!(backlog.waiting(), 64);
    drop(backlog);
    for _ in 0..64 {
        client.recv_frame(TIMEOUT_MS).await.unwrap();
    }

    // Act
    client
        .send_frame(&build_kv_put(tx, KV, b"second", b"2"))
        .await
        .unwrap();
    client
        .send_frame(&with_write_count(&build_kv_commit(tx, KV, 1), 2))
        .await
        .unwrap();
    let put = client.recv_frame(TIMEOUT_MS).await.unwrap();
    let commit = client.recv_frame(TIMEOUT_MS).await.unwrap();

    // Assert
    assert_eq!(parse_kv_response(&put).1, 0);
    assert_mismatch(&parse_kv_response(&commit).2, kv::ERR_WRITE_COUNT_MISMATCH);
    success(&mut client, &build_kv_rollback(tx, KV)).await;
    let read = client
        .request(
            &build_kv_get_batch(&[(KV, b"first"), (KV, b"second")]),
            TIMEOUT_MS,
        )
        .await
        .unwrap();
    assert_eq!(parse_kv_get_batch_response(&read), [None, None]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_count_successful_kv_writes_to_the_same_key_once_per_request() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client =
        WsConnector::connect_with_capabilities(&server, &[COMMIT_WRITE_COUNT_CAPABILITY_ID])
            .await
            .unwrap();
    let tx = parse_kv_tx_id(&success(&mut client, &build_kv_begin(KV, 1)).await).unwrap();
    success(&mut client, &build_kv_put(tx, KV, b"key", b"first")).await;
    let insert = build_kv_put(tx, KV, b"key", b"duplicate");
    let (header, core) = decode_message(&insert, u32::MAX).unwrap();
    let duplicate = encode_message(105, HeaderFlags::none(), header.correlation, core);
    let error = request(&mut client, &duplicate).await;
    assert_eq!(decode_wire_error(&error).unwrap().code, kv::ERR_KEY_EXISTS);
    success(&mut client, &build_kv_put(tx, KV, b"key", b"second")).await;
    success(&mut client, &build_kv_get(tx, KV, b"key")).await;

    // Act
    let commit = |count| with_write_count(&build_kv_commit(tx, KV, 0), count);
    let too_few = request(&mut client, &commit(1)).await;
    let too_many = request(&mut client, &commit(3)).await;
    let exact = request(&mut client, &commit(2)).await;

    // Assert
    assert_mismatch(&too_few, kv::ERR_WRITE_COUNT_MISMATCH);
    assert_mismatch(&too_many, kv::ERR_WRITE_COUNT_MISMATCH);
    assert_eq!(exact, [0]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_accept_a_zero_write_count_for_a_read_only_transaction() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client =
        TcpConnector::connect_with_capabilities(&server, &[COMMIT_WRITE_COUNT_CAPABILITY_ID])
            .await
            .unwrap();
    let tx = parse_kv_tx_id(&success(&mut client, &build_kv_begin(KV, 0)).await).unwrap();

    // Act
    let answer = request(
        &mut client,
        &with_write_count(&build_kv_commit(tx, KV, 0), 0),
    )
    .await;

    // Assert
    assert_eq!(answer, [0]);
    server.shutdown().await.unwrap();
}

async fn stream_record_count(client: &mut impl TestConnectorClient) -> u32 {
    let read = success(client, &build_stream_read(STREAM, 0)).await;
    let mut response = PayloadDecoder::new(&read);
    assert_eq!(response.get_u8().unwrap(), 0);
    assert_eq!(response.get_optional_u64().unwrap(), None);
    let data = response.get_bytes().unwrap();
    PayloadDecoder::new(&data).get_u32().unwrap()
}

#[tokio::test]
async fn should_leave_stream_history_empty_after_a_refused_final_append() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client =
        TcpStreamConnector::connect_with_capabilities(&server, &[COMMIT_WRITE_COUNT_CAPABILITY_ID])
            .await
            .unwrap();
    let session =
        parse_stream_session_id(&success(&mut client, &build_stream_begin(STREAM)).await).unwrap();
    success(&mut client, &build_stream_append(session, 0, b"first")).await;
    let refused = request(
        &mut client,
        &build_stream_append(session, 2, b"wrong offset"),
    )
    .await;
    assert_eq!(
        decode_wire_error(&refused).unwrap().code,
        stream::ERR_CONCURRENCY_CONFLICT
    );

    // Act
    let commit = || with_write_count(&build_stream_commit(session), 2);
    let answer = request(&mut client, &commit()).await;

    // Assert
    assert_mismatch(&answer, stream::ERR_WRITE_COUNT_MISMATCH);
    assert_eq!(stream_record_count(&mut client).await, 0);
    success(&mut client, &build_stream_append(session, 1, b"second")).await;
    success(&mut client, &commit()).await;
    assert_eq!(stream_record_count(&mut client).await, 2);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_a_write_count_without_negotiating_capability_six() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpConnector::connect(&server).await.unwrap();
    let tx = parse_kv_tx_id(&success(&mut client, &build_kv_begin(KV, 1)).await).unwrap();
    let commit = build_kv_commit(tx, KV, 0);

    // Act
    let answer = request(&mut client, &with_write_count(&commit, 0)).await;

    // Assert
    assert_eq!(
        decode_wire_error(&answer).unwrap().code,
        protocol::ERR_UNSUPPORTED
    );
    success(&mut client, &build_kv_commit(tx, KV, 0)).await;
    server.shutdown().await.unwrap();
}

async fn refused_writes<C: StreamConnector>(server: &TestServer) {
    let mut client = C::connect_with_capabilities(server, &[COMMIT_WRITE_COUNT_CAPABILITY_ID])
        .await
        .unwrap();
    let tx = parse_kv_tx_id(&success(&mut client, &build_kv_begin(KV, 1)).await).unwrap();
    let session =
        parse_stream_session_id(&success(&mut client, &build_stream_begin(STREAM)).await).unwrap();
    let held = "stream://test/app/held";
    let pending =
        parse_stream_session_id(&success(&mut client, &build_stream_begin(held)).await).unwrap();
    success(&mut client, &build_stream_append(pending, 0, b"held")).await;
    let mut gate = server.block_next_stream_commit().unwrap();
    client
        .send_frame(&build_stream_commit(pending))
        .await
        .unwrap();
    gate.wait_until_blocked(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    for _ in 1..64 {
        client
            .send_frame(&build_stream_read(held, 0))
            .await
            .unwrap();
    }
    for frame in [
        build_stream_append(session, 0, b"missing"),
        build_kv_put(tx, KV, b"k", b"missing"),
    ] {
        let busy = request(&mut client, &frame).await;
        assert_eq!(decode_wire_error(&busy).unwrap().code, protocol::ERR_BUSY);
    }
    gate.release();
    for _ in 0..64 {
        let response = client.recv_frame(TIMEOUT_MS).await.unwrap();
        assert_eq!(decode_message(&response, u32::MAX).unwrap().1[0], 0);
    }
    for (commit, code) in [
        (
            build_stream_commit(session),
            stream::ERR_WRITE_COUNT_MISMATCH,
        ),
        (build_kv_commit(tx, KV, 1), kv::ERR_WRITE_COUNT_MISMATCH),
    ] {
        let body = request(&mut client, &with_write_count(&commit, 1)).await;
        assert_mismatch(&body, code);
    }
    assert_eq!(stream_record_count(&mut client).await, 0);
}

#[tokio::test]
async fn should_reject_counted_commits_after_tcp_window_refusals() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    refused_writes::<TcpStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_counted_commits_after_websocket_window_refusals() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    refused_writes::<WsStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}
