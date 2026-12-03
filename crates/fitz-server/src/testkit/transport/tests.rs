use super::*;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct AcceptCleanup;

impl crate::runtime::MailboxSink for AcceptCleanup {
    fn deliver(&self, _: crate::runtime::Envelope) -> Result<(), crate::runtime::DeliveryError> {
        Ok(())
    }

    fn deliver_high_priority(
        &self,
        envelope: crate::runtime::Envelope,
    ) -> Result<(), crate::runtime::DeliveryError> {
        self.deliver(envelope)
    }
}

async fn websocket_upgrade_status_for_addr(
    addr: SocketAddr,
) -> Result<u16, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let request = format!(
        "GET / HTTP/1.1\r\n\
             Host: {addr}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             \r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    let mut response = [0_u8; 1024];
    let bytes_read = stream.read(&mut response).await?;
    let status_line = std::str::from_utf8(&response[..bytes_read])?
        .lines()
        .next()
        .ok_or_else(|| std::io::Error::other("missing HTTP status line"))?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| std::io::Error::other("missing HTTP status code"))?
        .parse::<u16>()?;
    Ok(status)
}

#[test]
fn should_encode_a_wire3_message_frame() {
    // Arrange
    let mut builder = FrameBuilder::new().with_correlation(7);
    builder.encode_field(100, b"test_value");

    // Act
    let frame = builder.build();

    // Assert
    let (header, value) =
        crate::protocol::wire3::header::decode_message(&frame, u32::MAX).expect("one message");
    assert_eq!(header.message_type, 100);
    assert_eq!(header.correlation, std::num::NonZeroU64::new(7));
    assert_eq!(value, b"test_value");
}

#[test]
fn should_parse_the_single_message_in_a_frame() {
    // Arrange
    let mut builder = FrameBuilder::new();
    builder.encode_field(200, b"another_value");
    let frame = builder.build();

    // Act
    let mut parser = FrameParser::new(&frame);
    let fields = parser.parse_all();

    // Assert
    assert_eq!(fields, vec![(200, b"another_value".to_vec())]);
}

#[test]
fn should_build_connect_frame() {
    // Arrange
    let realm = "test-realm";
    let jwt = "fake-jwt-token";

    // Act
    let frame = build_connect_frame(realm, jwt);

    // Assert
    let (header, value) =
        crate::protocol::wire3::header::decode_message(&frame, u32::MAX).expect("one message");
    let core = crate::protocol::wire3::extensions::decode_core_payload(
        value,
        crate::protocol::wire3::extensions::CONNECT_MESSAGE_TYPE,
        crate::protocol::wire3::extensions::ExtensionDirection::ClientToBroker,
        header.flags.is_extensions_present(),
    )
    .expect("CONNECT extension envelope");
    let connect_core = core
        .get(value)
        .expect("CONNECT core range fits frame payload");
    let connect = crate::protocol::wire3::handshake::Connect::decode(connect_core)
        .expect("CONNECT core body");
    assert_eq!(
        header.message_type,
        crate::protocol::wire3::control::CONNECT
    );
    assert_eq!(connect.jwt, jwt);
    assert_eq!(connect.max_version, crate::protocol::wire3::WIRE_VERSION);
}

#[test]
fn should_generate_a_three_segment_jwt() {
    // Arrange
    let realm = "test-realm";

    // Act
    let jwt = generate_test_jwt(realm);

    // Assert
    let parts: Vec<&str> = jwt.split('.').collect();
    assert_eq!(
        parts.len(),
        3,
        "JWT should have header.payload.signature format"
    );
}

#[tokio::test]
async fn should_clean_up_only_state_owned_by_disconnected_websocket_peer() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");
    let mut tcp = server.connect().await.expect("connect TCP client");
    let mut websocket = server.connect_ws().await.expect("connect WebSocket client");
    let connect = build_connect_frame("test-realm", &generate_test_jwt("test-realm"));
    tcp.send_frame(&connect)
        .await
        .expect("authenticate TCP client");
    websocket
        .send_frame(&connect)
        .await
        .expect("authenticate WebSocket client");
    server
        .wait_for_authenticated_sessions(2)
        .await
        .expect("wait for authenticated sessions");
    tcp.send_frame(&crate::benchkit::build_kv_begin(
        "kv://test-realm/app/tcp",
        1,
    ))
    .await
    .expect("begin TCP transaction");
    websocket
        .send_frame(&crate::benchkit::build_kv_begin(
            "kv://test-realm/app/websocket",
            1,
        ))
        .await
        .expect("begin WebSocket transaction");
    server
        .wait_for_kv_transaction_count(2)
        .await
        .expect("wait for both transactions");
    let sessions = server.runtime.list_sessions();
    let tcp_session = sessions
        .iter()
        .find(|session| session.transport == "tcp")
        .expect("TCP session");

    // Act
    drop(websocket);
    server
        .wait_for_session_count(1)
        .await
        .expect("remove disconnected session");
    server
        .wait_for_kv_transaction_count(1)
        .await
        .expect("remove WebSocket transaction");

    // Assert
    let remaining = server.runtime.list_sessions();
    let [remaining_tcp] = remaining.as_slice() else {
        panic!("expected only the TCP session");
    };
    assert_eq!(remaining_tcp.session_id, tcp_session.session_id);
    let transactions = server.runtime.kv_list_transactions(None);
    let [remaining_transaction] = transactions.as_slice() else {
        panic!("expected only the TCP transaction");
    };
    assert_eq!(remaining_transaction.resource, "tcp");
    server.shutdown().await.expect("stop test server");
}

#[tokio::test]
async fn should_keep_authenticated_websocket_open_beyond_connect_deadline() {
    // Arrange
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let server = TestServer::start().await.expect("start test server");
    let (mut websocket, _) = tokio_tungstenite::connect_async(format!("ws://{}/", server.ws_addr))
        .await
        .expect("connect websocket client");
    let connect_frame = build_connect_frame("test-realm", &generate_test_jwt("test-realm"));
    websocket
        .send(Message::Binary(connect_frame.into()))
        .await
        .expect("send CONNECT frame");
    loop {
        match websocket.next().await {
            Some(Ok(Message::Ping(payload))) => websocket
                .send(Message::Pong(payload))
                .await
                .expect("reply to ping"),
            Some(Ok(Message::Binary(frame))) => {
                let header = crate::protocol::wire3::header::MessageHeader::decode_wire3(&frame)
                    .expect("HELLO header");
                assert_eq!(header.message_type, crate::protocol::wire3::control::HELLO);
                break;
            }
            other => panic!("expected HELLO: {other:?}"),
        }
    }
    let elapsed = tokio::time::sleep(
        crate::api::ingress::CONNECT_DEADLINE + std::time::Duration::from_millis(1),
    );
    tokio::pin!(elapsed);
    loop {
        tokio::select! {
            () = &mut elapsed => break,
            message = websocket.next() => match message {
                Some(Ok(Message::Ping(payload))) => websocket.send(Message::Pong(payload)).await.expect("reply to ping"),
                Some(Ok(_)) => {},
                other => panic!("websocket closed before deadline: {other:?}"),
            }
        }
    }
    let route = "kv://test-realm/app/connect-deadline";
    let mut payload = Vec::new();
    payload.extend_from_slice(
        &u32::try_from(route.len())
            .expect("route length fits u32")
            .to_be_bytes(),
    );
    payload.extend_from_slice(route.as_bytes());
    payload.push(1);
    let mut builder = FrameBuilder::new();
    builder.encode_field(100, &payload);

    // Act
    websocket
        .send(Message::Binary(builder.build().into()))
        .await
        .expect("send request");
    let response = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match websocket.next().await {
                Some(Ok(Message::Ping(payload))) => websocket
                    .send(Message::Pong(payload))
                    .await
                    .expect("reply to ping"),
                Some(Ok(Message::Binary(frame))) => break Some(frame),
                Some(Ok(_)) => {}
                _ => break None,
            }
        }
    })
    .await;

    // Assert
    assert!(
        matches!(response, Ok(Some(_))),
        "authenticated websocket closed after CONNECT: {response:?}"
    );
}

#[tokio::test]
async fn should_accept_websocket_upgrade_given_allowed_origin() {
    // Arrange
    let server = TestServer::start_with_ws_allowed_origins(&["https://app.example.com"])
        .await
        .expect("start test server");

    // Act
    let _websocket = server
        .connect_ws_with_origin("https://app.example.com")
        .await
        .expect("connect websocket");

    // Assert
    server
        .wait_for_session_count(1)
        .await
        .expect("wait for websocket session");
}

#[tokio::test]
async fn should_reject_websocket_upgrade_given_disallowed_origin() {
    // Arrange
    let server = TestServer::start_with_ws_allowed_origins(&["https://app.example.com"])
        .await
        .expect("start test server");

    // Act
    let status = server
        .websocket_upgrade_status(Some("https://evil.example.com"))
        .await
        .expect("read websocket status");

    // Assert
    assert_eq!(status, 403);
    assert_eq!(server.runtime.session_count(), 0);
}

#[tokio::test]
async fn should_allow_websocket_upgrade_given_missing_origin_when_origins_configured() {
    // Arrange
    let server = TestServer::start_with_ws_allowed_origins(&["https://app.example.com"])
        .await
        .expect("start test server");

    // Act
    let status = server
        .websocket_upgrade_status(None)
        .await
        .expect("read websocket status");

    // Assert
    assert_eq!(status, 101);
}

#[tokio::test]
async fn should_reject_websocket_upgrade_given_duplicate_origin_headers() {
    // Arrange
    let server = TestServer::start_with_ws_allowed_origins(&["https://app.example.com"])
        .await
        .expect("start test server");

    // Act
    let status = server
        .websocket_upgrade_status_with_origin_headers(&[
            "https://app.example.com",
            "https://app.example.com",
        ])
        .await
        .expect("read websocket status");

    // Assert
    assert_eq!(status, 403);
    assert_eq!(server.runtime.session_count(), 0);
}

#[tokio::test]
async fn should_allow_loopback_websocket_upgrade_without_origin_config() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");

    // Act
    let status = server
        .websocket_upgrade_status(None)
        .await
        .expect("read websocket status");

    // Assert
    assert_eq!(status, 101);
}

#[tokio::test]
async fn should_reject_websocket_upgrade_before_data_plane_readiness() {
    // Arrange
    let ws_socket = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind websocket listener");
    let ws_addr = ws_socket.local_addr().expect("websocket listener addr");
    let boot_config = crate::boot::BootConfig::with_memory_storage()
        .with_auth_config(crate::auth::AuthConfig::Disabled)
        .with_bind_addr("127.0.0.1".to_string())
        .with_http_port(ws_addr.port());
    let (_, ingress, ingress_config, runtime) =
        crate::boot::runtime::init(&boot_config).expect("initialize runtime");
    runtime.mark_auth_config_ready();
    let handle = crate::api::handlers::spawn_http_listener_with_bound_socket(
        ws_socket,
        ingress,
        &ingress_config,
        runtime,
        boot_config.ws_allowed_origins.clone(),
    )
    .expect("spawn websocket listener");
    handle.ready.await.expect("websocket listener ready");

    // Act
    let status = websocket_upgrade_status_for_addr(ws_addr)
        .await
        .expect("read websocket status");

    // Assert
    assert_eq!(status, 503);
    let _ = handle.shutdown.send(());
    handle.join.await.expect("websocket listener shutdown");
}

#[tokio::test]
async fn should_reject_tcp_session_before_data_plane_readiness() {
    // Arrange
    let tcp_socket = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tcp listener");
    let tcp_addr = tcp_socket.local_addr().expect("tcp listener addr");
    let boot_config = crate::boot::BootConfig::with_memory_storage()
        .with_auth_config(crate::auth::AuthConfig::Disabled)
        .with_bind_addr("127.0.0.1".to_string())
        .with_tcp_port(tcp_addr.port());
    let (_, ingress, ingress_config, runtime) =
        crate::boot::runtime::init(&boot_config).expect("initialize runtime");
    runtime.mark_auth_config_ready();
    let handle = crate::api::handlers::spawn_tcp_listener_with_bound_socket(
        tcp_socket,
        ingress,
        &ingress_config,
        runtime.clone(),
    )
    .expect("spawn tcp listener");
    handle.ready.await.expect("tcp listener ready");

    // Act
    let _stream = TcpStream::connect(tcp_addr)
        .await
        .expect("connect tcp socket");
    tokio::task::yield_now().await;

    // Assert
    assert_eq!(runtime.session_count(), 0);
    let _ = handle.shutdown.send(());
    handle.join.await.expect("tcp listener shutdown");
}

#[tokio::test]
async fn should_share_pending_handshake_capacity_across_transports() {
    // Arrange
    let tcp_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_addr = tcp_socket.local_addr().unwrap();
    let ws_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_socket.local_addr().unwrap();
    let boot_config = crate::boot::BootConfig::with_memory_storage()
        .with_auth_config(crate::auth::AuthConfig::Disabled)
        .with_bind_addr("127.0.0.1".to_string());
    let (router, ingress, config, runtime) = crate::boot::runtime::init(&boot_config).unwrap();
    for domain in crate::runtime::DomainKind::SESSION_CLEANUP_ORDER {
        router.register_domain_pattern(domain.as_str(), std::sync::Arc::new(AcceptCleanup));
    }
    let config = config.with_max_pending_connects(1);
    runtime.mark_storage_ready();
    runtime.mark_domains_ready();
    runtime.mark_auth_config_ready();
    runtime.mark_startup_complete();
    let tcp = crate::api::handlers::spawn_tcp_listener_with_bound_socket(
        tcp_socket,
        ingress.clone(),
        &config,
        runtime.clone(),
    )
    .unwrap();
    let ws = crate::api::handlers::spawn_http_listener_with_bound_socket(
        ws_socket,
        ingress.clone(),
        &config,
        runtime,
        Vec::new(),
    )
    .unwrap();
    tcp.ready.await.unwrap();
    ws.ready.await.unwrap();
    let stalled = TcpStream::connect(tcp_addr).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while ingress.session_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Act
    let rejected = websocket_upgrade_status_for_addr(ws_addr).await.unwrap();
    drop(stalled);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while ingress.session_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let recovered = websocket_upgrade_status_for_addr(ws_addr).await.unwrap();

    // Assert
    assert_eq!(rejected, 503);
    assert_eq!(recovered, 101);
    let _ = tcp.shutdown.send(());
    let _ = ws.shutdown.send(());
    tcp.join.await.unwrap();
    ws.join.await.unwrap();
}

#[tokio::test]
async fn should_reject_tcp_while_http_headers_hold_shared_handshake_capacity() {
    // Arrange
    let tcp_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_addr = tcp_socket.local_addr().unwrap();
    let http_socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_socket.local_addr().unwrap();
    let boot = crate::boot::BootConfig::with_memory_storage()
        .with_auth_config(crate::auth::AuthConfig::Disabled)
        .with_bind_addr("127.0.0.1".to_string());
    let (router, ingress, config, runtime) = crate::boot::runtime::init(&boot).unwrap();
    for domain in crate::runtime::DomainKind::SESSION_CLEANUP_ORDER {
        router.register_domain_pattern(domain.as_str(), std::sync::Arc::new(AcceptCleanup));
    }
    let config = config.with_max_pending_connects(1);
    runtime.mark_storage_ready();
    runtime.mark_domains_ready();
    runtime.mark_auth_config_ready();
    runtime.mark_startup_complete();
    let tcp = crate::api::handlers::spawn_tcp_listener_with_bound_socket(
        tcp_socket,
        ingress.clone(),
        &config,
        runtime.clone(),
    )
    .unwrap();
    let http = crate::api::handlers::spawn_http_listener_with_bound_socket(
        http_socket,
        ingress.clone(),
        &config,
        runtime,
        Vec::new(),
    )
    .unwrap();
    tcp.ready.await.unwrap();
    http.ready.await.unwrap();
    let mut stalled = TcpStream::connect(http_addr).await.unwrap();
    stalled.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while config.try_pending_connect().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Act
    let mut rejected = TcpStream::connect(tcp_addr).await.unwrap();
    let mut byte = [0_u8; 1];
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), rejected.read(&mut byte))
        .await
        .unwrap();
    drop(stalled);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if config.try_pending_connect().is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let recovered = TcpStream::connect(tcp_addr).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while ingress.session_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Assert
    assert!(matches!(result, Ok(0) | Err(_)));
    drop(recovered);
    let _ = tcp.shutdown.send(());
    let _ = http.shutdown.send(());
    tcp.join.await.unwrap();
    http.join.await.unwrap();
}

#[tokio::test]
async fn should_reject_websocket_upgrade_when_broker_is_draining() {
    // Arrange
    let server = TestServer::start_with_ws_allowed_origins(&["https://app.example.com"])
        .await
        .expect("start test server");
    server.runtime.begin_drain();

    // Act
    let status = server
        .websocket_upgrade_status(Some("https://app.example.com"))
        .await
        .expect("read websocket status");

    // Assert
    assert_eq!(status, 503);
    assert_eq!(server.runtime.session_count(), 0);
}

#[tokio::test]
async fn should_reject_new_data_plane_work_given_runtime_drain() {
    // Arrange
    let server = TestServer::start().await.expect("start test server");
    server.runtime.begin_drain();

    // Act
    let _stream = TcpStream::connect(server.tcp_addr)
        .await
        .expect("connect tcp socket");
    tokio::task::yield_now().await;

    // Assert
    assert_eq!(server.runtime.session_count(), 0);
}
