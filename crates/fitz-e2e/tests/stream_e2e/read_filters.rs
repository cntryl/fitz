use super::common::*;
use fitz::domains::stream::{StreamFilterClause, StreamFilterSet};
use fitz::protocol::error_codes::{decode_wire_error, stream};
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use fitz::protocol::wire3::STREAM_READ_FILTER_CAPABILITY_ID;
use std::num::NonZeroU64;

const ROUTE: &str = "stream://test/events/filter";
const GLOBAL: &str = "stream://*/events/*";

fn frame(id: u16, payload: &[u8]) -> Vec<u8> {
    encode_message(id, HeaderFlags::none(), NonZeroU64::new(7), payload)
}

fn register_frame(filter: &StreamFilterSet) -> Vec<u8> {
    let mut payload = PayloadEncoder::new();
    payload.put_bytes(&filter.encode());
    frame(611, &payload.finish())
}

fn filter() -> StreamFilterSet {
    StreamFilterSet {
        clauses: vec![StreamFilterClause::NotEquals("known-v1".into())],
    }
}

async fn request(client: &mut impl StreamConnector, request: &[u8]) -> Vec<u8> {
    let response = client.send_and_receive(request, 5_000).await.unwrap();
    let (header, body) = decode_message(&response, u32::MAX).unwrap();
    let (sent, _) = decode_message(request, u32::MAX).unwrap();
    assert_eq!(header.message_type, sent.message_type);
    assert_eq!(header.correlation, sent.correlation);
    body.to_vec()
}

async fn register(client: &mut impl StreamConnector, filter: &StreamFilterSet) -> [u8; 16] {
    decode_stream_read_data(&request(client, &register_frame(filter)).await)
        .try_into()
        .unwrap()
}

fn read(
    route: &str,
    from: u64,
    limit: u64,
    filter: &StreamFilterSet,
    handle: Option<&[u8; 16]>,
    cursor: (Option<u64>, Option<u64>),
) -> Vec<u8> {
    let mut payload = PayloadEncoder::new();
    payload.put_string(route);
    payload.put_u64(from);
    payload.put_u64(limit);
    payload.put_optional_u64(Some(512));
    if let Some(handle) = handle {
        payload.put_raw(handle);
    } else {
        payload.put_u8(1);
        payload.put_bytes(&filter.encode());
    }
    payload.put_optional_u64(cursor.0);
    payload.put_optional_u64(cursor.1);
    frame(if handle.is_some() { 613 } else { 604 }, &payload.finish())
}

async fn append(
    client: &mut impl StreamConnector,
    session: u64,
    offset: u64,
    body: &[u8],
    discriminator: Option<&str>,
) {
    let mut payload = PayloadEncoder::new();
    payload.put_u64(session);
    payload.put_u64(offset);
    payload.put_bytes(body);
    payload.put_u8(0);
    payload.put_optional_string(discriminator);
    assert_eq!(
        request(client, &frame(601, &payload.finish()))
            .await
            .first(),
        Some(&0)
    );
}

async fn parity<C: StreamConnector>(server: &TestServer) {
    let mut client = C::connect_with_capabilities(server, &[STREAM_READ_FILTER_CAPABILITY_ID])
        .await
        .unwrap();
    let session = begin_stream_session(&mut client, ROUTE).await;
    append(&mut client, session, 0, b"included-untagged", None).await;
    append(&mut client, session, 1, b"excluded-known", Some("known-v1")).await;
    append(
        &mut client,
        session,
        2,
        b"included-unknown",
        Some("known-v2"),
    )
    .await;
    commit_stream_session(&mut client, session).await;
    let filter = filter();
    let handle = register(&mut client, &filter).await;

    for selector in [
        ROUTE,
        "stream://test/events/*",
        "stream://test/*/filter",
        "stream://test/*/*",
        "stream://test/**",
        "stream://*/events/filter",
        GLOBAL,
        "stream://*/*/filter",
        "stream://*/*/*",
        "stream://**",
    ] {
        let inline = request(
            &mut client,
            &read(selector, 0, 10, &filter, None, (None, None)),
        )
        .await;
        let referenced = request(
            &mut client,
            &read(selector, 0, 10, &filter, Some(&handle), (None, None)),
        )
        .await;
        assert_eq!(referenced, inline);
        let page = decode_stream_read_data(&referenced);
        assert!(page
            .windows(b"included-untagged".len())
            .any(|bytes| bytes == b"included-untagged"));
        assert!(page
            .windows(b"included-unknown".len())
            .any(|bytes| bytes == b"included-unknown"));
        assert!(!page
            .windows(b"excluded-known".len())
            .any(|bytes| bytes == b"excluded-known"));
    }
}

#[tokio::test]
async fn should_preserve_filtered_page_bytes_over_tcp() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    parity::<TcpStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_preserve_filtered_page_bytes_over_websocket() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    parity::<WsStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_a_foreign_reference_on_another_connection() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut owner = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let mut other = WsStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let filter = filter();
    let handle = register(&mut owner, &filter).await;
    let own_handle = register(&mut other, &filter).await;

    // Act
    let reply = request(
        &mut other,
        &read(ROUTE, 0, 10, &filter, Some(&handle), (None, None)),
    )
    .await;

    // Assert
    assert_ne!(own_handle, handle);
    assert_eq!(
        decode_wire_error(&reply).unwrap().code,
        stream::ERR_FILTER_REFERENCE_INVALID
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_invalidate_a_reference_after_repeated_release() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let filter = filter();
    let handle = register(&mut client, &filter).await;
    let release = frame(612, &handle);
    request(&mut client, &release).await;

    // Act
    let second_release = request(&mut client, &release).await;
    let reply = request(
        &mut client,
        &read(ROUTE, 0, 10, &filter, Some(&handle), (None, None)),
    )
    .await;

    // Assert
    assert_eq!(decode_stream_read_data(&second_release).as_slice(), b"");
    assert_eq!(
        decode_wire_error(&reply).unwrap().code,
        stream::ERR_FILTER_REFERENCE_INVALID
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_refuse_filter_registration_without_negotiation() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = WsStreamConnector::connect_with_capabilities(&server, &[])
        .await
        .unwrap();

    // Act
    let reply = request(&mut client, &register_frame(&filter())).await;

    // Assert
    let error = decode_wire_error(&reply).unwrap();
    assert_eq!(
        error.class,
        fitz::protocol::wire2::envelope::ErrorClass::Unsupported
    );
    server.shutdown().await.unwrap();
}

#[test]
fn should_encode_a_constant_size_read_for_large_exclusion_sets() {
    // Arrange
    let short = filter();
    let long = StreamFilterSet {
        clauses: (0..1670)
            .map(|n| StreamFilterClause::NotEquals(format!("event-{n}")))
            .collect(),
    };
    let handle = [1; 16];

    // Act
    let short_read = read(ROUTE, 0, 10, &short, Some(&handle), (None, None));
    let long_read = read(ROUTE, 0, 10, &long, Some(&handle), (None, None));

    // Assert
    assert_eq!(short_read, long_read);
    assert!(long_read.len() < read(ROUTE, 0, 10, &long, None, (None, None)).len());
}

async fn capture_global_cursor(
    client: &mut impl StreamConnector,
    filter: &StreamFilterSet,
) -> (Option<u64>, Option<u64>) {
    let reply = request(client, &read(GLOBAL, 0, 0, filter, None, (None, None))).await;
    let page = decode_stream_read_data(&reply);
    let mut wire = fitz::protocol::payload_codec::PayloadDecoder::new(&page);
    assert_eq!(wire.get_u32().unwrap(), 0);
    wire.get_u64().unwrap();
    for _ in 0..3 {
        wire.get_optional_u64().unwrap();
    }
    assert_eq!(wire.get_u8().unwrap(), 1);
    let fingerprint = wire.get_optional_u64().unwrap();
    let watermark = wire.get_optional_u64().unwrap();
    assert!(fingerprint.is_some() && watermark.is_some() && wire.is_complete());
    (fingerprint, watermark)
}

#[tokio::test]
async fn should_continue_an_inline_snapshot_with_a_registered_filter() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let filter = filter();
    let session = begin_stream_session(&mut client, ROUTE).await;
    append(&mut client, session, 0, b"before-capture", None).await;
    commit_stream_session(&mut client, session).await;
    let cursor = capture_global_cursor(&mut client, &filter).await;
    let session = begin_stream_session(&mut client, ROUTE).await;
    append(&mut client, session, 1, b"after-capture", None).await;
    commit_stream_session(&mut client, session).await;
    let handle = register(&mut client, &filter).await;

    // Act
    let reply = request(
        &mut client,
        &read(GLOBAL, 0, 10, &filter, Some(&handle), cursor),
    )
    .await;

    // Assert
    let page = decode_stream_read_data(&reply);
    assert_eq!(&page[..4], &1_u32.to_be_bytes());
    assert!(page.windows(14).any(|bytes| bytes == b"before-capture"));
    assert!(!page.windows(13).any(|bytes| bytes == b"after-capture"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_bind_global_continuations_to_the_effective_filter() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let session = begin_stream_session(&mut client, ROUTE).await;
    append(&mut client, session, 0, b"event", None).await;
    commit_stream_session(&mut client, session).await;
    let cursor = capture_global_cursor(&mut client, &filter()).await;
    let different = StreamFilterSet {
        clauses: vec![StreamFilterClause::NotEquals("known-v2".into())],
    };
    let handle = register(&mut client, &different).await;

    // Act
    let reply = request(
        &mut client,
        &read(GLOBAL, 0, 10, &different, Some(&handle), cursor),
    )
    .await;

    // Assert
    let error = decode_wire_error(&reply).unwrap();
    assert_eq!(
        error.class,
        fitz::protocol::wire2::envelope::ErrorClass::BadRequest
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_old_references_after_reconnect_before_reading_a_page() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut original = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let filter = filter();
    let retired = register(&mut original, &filter).await;
    drop(original);
    let mut client = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let fresh = register(&mut client, &filter).await;

    // Act
    let reply = request(
        &mut client,
        &read(GLOBAL, 0, 10, &filter, Some(&retired), (Some(1), Some(1))),
    )
    .await;

    // Assert
    assert_ne!(fresh, retired);
    assert_eq!(
        decode_wire_error(&reply).unwrap().code,
        stream::ERR_FILTER_REFERENCE_INVALID
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_return_the_registration_limit_for_an_oversized_filter() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    register(&mut client, &filter()).await;
    let filter = StreamFilterSet {
        clauses: vec![StreamFilterClause::NotEquals("x".repeat(256 * 1024))],
    };

    // Act
    let reply = request(&mut client, &register_frame(&filter)).await;

    // Assert
    assert_eq!(
        decode_wire_error(&reply).unwrap().code,
        stream::ERR_FILTER_REGISTRATION_LIMIT
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_preserve_a_page_stopped_by_the_byte_limit() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpStreamConnector::connect_with_capabilities(&server, &[7])
        .await
        .unwrap();
    let session = begin_stream_session(&mut client, ROUTE).await;
    append(&mut client, session, 0, &[b'a'; 320], None).await;
    append(&mut client, session, 1, &[b'b'; 320], None).await;
    commit_stream_session(&mut client, session).await;
    let filter = filter();
    let handle = register(&mut client, &filter).await;

    // Act
    let inline = request(
        &mut client,
        &read(ROUTE, 0, 10, &filter, None, (None, None)),
    )
    .await;
    let referenced = request(
        &mut client,
        &read(ROUTE, 0, 10, &filter, Some(&handle), (None, None)),
    )
    .await;

    // Assert
    assert_eq!(referenced, inline);
    let page = decode_stream_read_data(&referenced);
    assert_eq!(&page[..4], &1_u32.to_be_bytes());
    assert_eq!(page.last(), Some(&1));
    server.shutdown().await.unwrap();
}

mod multiplexing;
