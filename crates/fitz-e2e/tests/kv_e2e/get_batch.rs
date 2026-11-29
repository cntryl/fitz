use super::scenarios::expect_kv_begin_ok;
use crate::fixtures::transport::*;

async fn store_value<C: KvConnector>(client: &mut C, route: &str, key: &[u8], value: &[u8]) {
    let begin = client
        .request(&build_kv_begin(route, 1), 2_000)
        .await
        .expect("BEGIN response");
    let tx_id = expect_kv_begin_ok(&begin, "GET_BATCH setup");
    let put = client
        .request(&build_kv_put(tx_id, route, key, value), 2_000)
        .await
        .expect("PUT response");
    assert_eq!(parse_kv_response(&put).1, 0);
    let commit = client
        .request(&build_kv_commit(tx_id, route, 0), 2_000)
        .await
        .expect("COMMIT response");
    assert_eq!(parse_kv_response(&commit).1, 0);
}

async fn should_return_values_in_request_order<C: KvConnector>(server: &TestServer) {
    // Arrange
    let mut client = C::connect_with_capabilities(server, &[3])
        .await
        .expect("connect with GET_BATCH capability");
    let first = "kv://test/app/first";
    let second = "kv://test/app/second";
    store_value(&mut client, first, b"key", b"first-value").await;
    store_value(&mut client, second, b"key", b"second-value").await;

    // Act
    let response = client
        .request(
            &build_kv_get_batch(&[
                (second, b"key"),
                (first, b"missing"),
                (first, b"key"),
                (second, b"key"),
            ]),
            2_000,
        )
        .await
        .expect("GET_BATCH response");

    // Assert
    assert_eq!(
        parse_kv_get_batch_response(&response),
        vec![
            Some(b"second-value".to_vec()),
            None,
            Some(b"first-value".to_vec()),
            Some(b"second-value".to_vec()),
        ]
    );
}

async fn should_reject_get_batch_without_capability<C: KvConnector>(server: &TestServer) {
    // Arrange
    let mut client = C::connect(server)
        .await
        .expect("connect without capabilities");

    // Act
    let response = client
        .request(
            &build_kv_get_batch(&[("kv://test/app/users", b"key")]),
            2_000,
        )
        .await
        .expect("unsupported response");

    // Assert
    let (_message_type, status, payload) = parse_kv_response(&response);
    assert_eq!(status, 1);
    let (code, _) = fitz::protocol::error_codes::decode_error_body(&payload)
        .expect("KV unsupported error envelope");
    assert_eq!(code, fitz::protocol::error_codes::protocol::ERR_UNSUPPORTED);
}

async fn should_reject_invalid_batch_routes_and_counts<C: KvConnector>(server: &TestServer) {
    // Arrange
    let mut client = C::connect_with_capabilities(server, &[3])
        .await
        .expect("connect with GET_BATCH capability");

    // Act
    let invalid_requests = [
        build_kv_get_batch(&[]),
        build_kv_get_batch(&[("kv://test/app/*", b"key")]),
        build_kv_get_batch(&[("kv://test//users", b"key")]),
        build_kv_get_batch(&vec![("kv://test/app/users", b"key".as_slice()); 1_025]),
    ];
    let mut codes = Vec::new();
    for request in invalid_requests {
        let response = client
            .request(&request, 2_000)
            .await
            .expect("invalid GET_BATCH response");
        let (_message_type, status, payload) = parse_kv_response(&response);
        assert_eq!(status, 1);
        let (code, _) = fitz::protocol::error_codes::decode_error_body(&payload)
            .expect("GET_BATCH bad-request error envelope");
        codes.push(code);
    }

    // Assert
    assert_eq!(
        codes,
        vec![fitz::protocol::error_codes::kv::ERR_BAD_REQUEST; 4]
    );
}

async fn should_fail_whole_batch_when_one_route_lacks_permission<C: KvConnector>(
    server: &TestServer,
) {
    // Arrange
    let jwt = fitz_e2e::testkit::transport::generate_test_jwt("test-realm");
    let mut client = C::connect_with_jwt_and_capabilities(server, &jwt, &[3])
        .await
        .expect("connect with scoped permission");
    server
        .wait_for_authenticated_sessions(1)
        .await
        .expect("authenticated session");

    // Act
    let response = client
        .request(
            &build_kv_get_batch(&[
                ("kv://test-realm/app/allowed", b"key"),
                ("kv://acme/app/denied", b"key"),
            ]),
            2_000,
        )
        .await
        .expect("unauthorized response");

    // Assert
    let (_message_type, status, payload) = parse_kv_response(&response);
    assert_eq!(status, 1);
    let (code, _) = fitz::protocol::error_codes::decode_error_body(&payload)
        .expect("KV authorization error envelope");
    assert_eq!(code, fitz::protocol::error_codes::kv::ERR_UNAUTHORIZED);
}

async fn should_read_while_a_resource_has_an_open_write_transaction<C: KvConnector>(
    server: &TestServer,
) {
    // Arrange
    let route = "kv://test/app/locked";
    let mut writer = C::connect(server).await.expect("connect writer");
    let begin = writer
        .request(&build_kv_begin(route, 1), 2_000)
        .await
        .expect("BEGIN write transaction");
    let tx_id = expect_kv_begin_ok(&begin, "open write transaction");
    let mut reader = C::connect_with_capabilities(server, &[3])
        .await
        .expect("connect GET_BATCH reader");

    // Act
    let response = reader
        .request(&build_kv_get_batch(&[(route, b"key")]), 1_000)
        .await
        .expect("GET_BATCH must not wait on the writer lock");
    let rollback = writer
        .request(&build_kv_rollback(tx_id, route), 2_000)
        .await
        .expect("ROLLBACK response");

    // Assert
    assert_eq!(parse_kv_get_batch_response(&response), vec![None]);
    assert_eq!(parse_kv_response(&rollback).1, 0);
}

#[tokio::test]
async fn should_return_values_in_request_order_over_tcp() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_return_values_in_request_order::<TcpConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_return_values_in_request_order_over_websocket() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_return_values_in_request_order::<WsConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_get_batch_without_capability_over_tcp() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_reject_get_batch_without_capability::<TcpConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_get_batch_without_capability_over_websocket() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_reject_get_batch_without_capability::<WsConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_invalid_batch_routes_and_counts_over_tcp() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_reject_invalid_batch_routes_and_counts::<TcpConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_reject_invalid_batch_routes_and_counts_over_websocket() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_reject_invalid_batch_routes_and_counts::<WsConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_fail_whole_batch_when_one_route_lacks_permission_over_tcp() {
    // Arrange
    let server = TestServer::start_with_auth(true)
        .await
        .expect("start authenticated test server");

    // Act
    should_fail_whole_batch_when_one_route_lacks_permission::<TcpConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_fail_whole_batch_when_one_route_lacks_permission_over_websocket() {
    // Arrange
    let server = TestServer::start_with_auth(true)
        .await
        .expect("start authenticated test server");

    // Act
    should_fail_whole_batch_when_one_route_lacks_permission::<WsConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_read_while_a_resource_has_an_open_write_transaction_over_tcp() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_read_while_a_resource_has_an_open_write_transaction::<TcpConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_read_while_a_resource_has_an_open_write_transaction_over_websocket() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    should_read_while_a_resource_has_an_open_write_transaction::<WsConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_return_a_bounded_prefix_when_values_exceed_the_response_budget() {
    // Arrange
    let server = TestServer::start_with_max_message_bytes(524_288)
        .await
        .expect("start bounded test server");
    let mut client = TcpConnector::connect_with_capabilities(&server, &[3])
        .await
        .expect("connect with GET_BATCH capability");
    let first = "kv://test/app/first";
    let second = "kv://test/app/second";
    store_value(&mut client, first, b"key", &vec![b'a'; 300_000]).await;
    store_value(&mut client, second, b"key", &vec![b'b'; 300_000]).await;

    // Act
    let response = client
        .request(
            &build_kv_get_batch(&[(first, b"key"), (second, b"key")]),
            2_000,
        )
        .await
        .expect("GET_BATCH bounded response");

    // Assert
    let values = parse_kv_get_batch_response(&response);
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].as_ref().map(Vec::len), Some(300_000));
    server.shutdown().await.unwrap();
}
