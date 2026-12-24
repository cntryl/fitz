use super::{
    drain_session_tasks, reap_session_tasks, record_connection_opened, session_tasks,
    websocket::handle_websocket, ConnectionLifecycle, ListenerHandle,
};
use crate::api::http::Request;
use crate::api::ingress::IngressConfig;
use crate::api::runtime_ingress::Ingress;
use crate::boot::{BootConfig, BootResult};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tracing::info;

fn http_connection_limit(max_connections: usize) -> usize {
    max_connections.div_ceil(4).clamp(1, 1_024)
}

const MAX_REJECTED_HTTP_CONNECTIONS: usize = 16;

/// Spawn HTTP/WebSocket listener on configured port.
///
/// # Errors
///
/// Returns an error if the socket cannot be bound or the listener task fails to start.
pub async fn spawn_http_listener(
    config: &BootConfig,
    ingress: Arc<dyn Ingress>,
    ingress_config: IngressConfig,
    runtime: crate::boot::Runtime,
) -> BootResult<ListenerHandle> {
    let http_addr = format!("{}:{}", config.bind_addr, config.http_port);
    let http_listener = TcpListener::bind(&http_addr).await?;
    info!("HTTP/WebSocket endpoint listening on {}", http_addr);

    spawn_http_listener_with_bound_socket(
        http_listener,
        ingress,
        &ingress_config,
        runtime,
        config.ws_allowed_origins.clone(),
    )
}

/// Spawn HTTP/WebSocket listener with a pre-bound socket.
///
/// # Errors
///
/// Returns an error if the listener task cannot be started.
pub fn spawn_http_listener_with_bound_socket(
    http_listener: TcpListener,
    ingress: Arc<dyn Ingress>,
    ingress_config: &IngressConfig,
    runtime: crate::boot::Runtime,
    ws_allowed_origins: Vec<crate::api::origin::ExactOrigin>,
) -> BootResult<ListenerHandle> {
    let http_config = ingress_config.clone();
    let connection_limiter = ingress_config.connection_limiter();
    let http_connection_limiter = Arc::new(tokio::sync::Semaphore::new(http_connection_limit(
        ingress_config.max_connections,
    )));
    let rejection_limiter = Arc::new(tokio::sync::Semaphore::new(MAX_REJECTED_HTTP_CONNECTIONS));
    let runtime = Arc::new(runtime);
    let mcp_cancellation_token = tokio_util::sync::CancellationToken::new();
    let mcp_state = crate::api::mcp::transport::McpHttpState::from_env(
        runtime.clone(),
        mcp_cancellation_token.clone(),
    )
    .map_err(std::io::Error::other)?
    .map(Arc::new);
    let ws_allowed_origins = Arc::new(ws_allowed_origins);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();

    let join = tokio::spawn(async move {
        let connections = session_tasks();
        let websockets = session_tasks();
        let mut accept_backoff = super::INITIAL_ACCEPT_BACKOFF;
        let mut accept_errors = 0_u64;
        let mut reap_interval = tokio::time::interval(std::time::Duration::from_millis(250));
        reap_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = ready_tx.send(());

        loop {
            tokio::select! {
                _ = &mut shutdown_rx => {
                    tracing::info!("HTTP listener shutdown requested");
                    mcp_cancellation_token.cancel();
                    break;
                }
                accept_result = http_listener.accept() => {
                    match accept_result {
                        Ok((stream, peer_addr)) => {
                            accept_backoff = super::INITIAL_ACCEPT_BACKOFF;
                            accept_errors = 0;
                            let Ok(permit) = connection_limiter.clone().try_acquire_owned() else {
                                reject_overloaded(stream, peer_addr, &connections, &rejection_limiter, "fitz_admission_rejections_http_connections_total").await;
                                continue;
                            };
                            let Ok(http_permit) =
                                http_connection_limiter.clone().try_acquire_owned()
                            else {
                                drop(permit);
                                reject_overloaded(stream, peer_addr, &connections, &rejection_limiter, "fitz_admission_rejections_http_capacity_total").await;
                                continue;
                            };
                            let Some(pending) = http_config.try_pending_connect() else {
                                drop(http_permit);
                                drop(permit);
                                reject_overloaded(stream, peer_addr, &connections, &rejection_limiter, "fitz_admission_rejections_http_pending_total").await;
                                continue;
                            };
                            record_connection_opened();

                            runtime.increment_connections();
                            let accepted_at = tokio::time::Instant::now();
                            let lifecycle = ConnectionLifecycle::new(runtime.clone(), permit);
                            lifecycle.set_pending(pending);
                            let ingress = ingress.clone();
                            let config = http_config.clone();
                            let runtime = runtime.clone();
                            let websocket_tasks = websockets.clone();
                            let ws_allowed_origins = ws_allowed_origins.clone();
                            let mcp_state = mcp_state.clone();
                            connections.lock().await.spawn(async move {
                                let _http_permit = http_permit;
                                if let Err(e) = handle_http_upgrade(stream, peer_addr, ingress, config, runtime, websocket_tasks, ws_allowed_origins, mcp_state, lifecycle, accepted_at).await {
                                    tracing::debug!(transport = "http", %peer_addr, error = %e, "HTTP connection ended with an error");
                                }
                            });
                        }
                        Err(e) => {
                            accept_errors = accept_errors.saturating_add(1);
                            if accept_errors.is_power_of_two() {
                                tracing::error!(error = %e, consecutive_errors = accept_errors, "HTTP accept error");
                            }
                            if !super::wait_after_accept_error(&mut shutdown_rx, &mut accept_backoff).await {
                                mcp_cancellation_token.cancel();
                                break;
                            }
                        }
                    }
                }
                _ = reap_interval.tick() => {
                    reap_session_tasks("http", &connections).await;
                    reap_session_tasks("websocket", &websockets).await;
                }
            }
        }

        drain_session_tasks("http", vec![connections, websockets]).await;
    });

    Ok(ListenerHandle {
        ready: ready_rx,
        shutdown: shutdown_tx,
        join,
    })
}

async fn reject_overloaded(
    stream: TcpStream,
    peer_addr: std::net::SocketAddr,
    connections: &super::SessionTasks,
    rejection_limiter: &Arc<tokio::sync::Semaphore>,
    metric: &'static str,
) {
    crate::observability::counter_inc(metric);
    if !spawn_overload_rejection(stream, connections, rejection_limiter).await {
        tracing::debug!(%peer_addr, "HTTP overload response capacity reached; dropping connection");
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_http_upgrade(
    stream: TcpStream,
    peer_addr: std::net::SocketAddr,
    ingress: Arc<dyn Ingress>,
    config: IngressConfig,
    runtime: Arc<crate::boot::Runtime>,
    websocket_tasks: super::SessionTasks,
    ws_allowed_origins: Arc<Vec<crate::api::origin::ExactOrigin>>,
    mcp_state: Option<Arc<crate::api::mcp::transport::McpHttpState>>,
    lifecycle: ConnectionLifecycle,
    accepted_at: tokio::time::Instant,
) -> Result<(), Box<dyn std::error::Error>> {
    stream.set_nodelay(true)?;

    let socket = super::peer_progress::PeerSocket::of(&stream);
    let runtime_clone = runtime.clone();
    let connection_lifecycle = lifecycle.clone();
    let service = service_fn(move |mut req| {
        req.extensions_mut()
            .insert(crate::api::admin::auth::AdminClientIp(peer_addr.ip()));
        let ingress = ingress.clone();
        let config = config.clone();
        let runtime = runtime_clone.clone();
        let websocket_tasks = websocket_tasks.clone();
        let ws_allowed_origins = ws_allowed_origins.clone();
        let mcp_state = mcp_state.clone();
        let connection_lifecycle = connection_lifecycle.clone();
        let accepted_at = accepted_at;

        async move {
            if is_websocket_upgrade(&req) {
                handle_websocket(
                    req,
                    ingress,
                    config,
                    runtime,
                    websocket_tasks,
                    ws_allowed_origins,
                    connection_lifecycle,
                    accepted_at,
                    socket,
                )
                .await
                .map(|response| response.map(http_body_util::BodyExt::boxed))
            } else if matches!(
                req.uri().path(),
                "/mcp" | "/.well-known/oauth-protected-resource/mcp"
            ) {
                drop(connection_lifecycle.take_pending());
                match mcp_state {
                    Some(mcp_state) => Ok(mcp_state.handle(req).await),
                    None => Ok(crate::api::admin::not_found().map(http_body_util::BodyExt::boxed)),
                }
            } else {
                drop(connection_lifecycle.take_pending());
                crate::api::admin::handlers::handle_request(req, runtime)
                    .await
                    .map(|response| response.map(http_body_util::BodyExt::boxed))
            }
        }
    });

    let io = TokioIo::new(stream);
    let mut builder = http1::Builder::new();
    builder
        .keep_alive(true)
        .timer(TokioTimer::new())
        .header_read_timeout(crate::api::ingress::HTTP_HEADER_READ_TIMEOUT);
    let conn = builder.serve_connection(io, service).with_upgrades();

    match tokio::time::timeout(crate::api::ingress::HTTP_CONNECTION_MAX_LIFETIME, conn).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            if error.is_timeout() && lifecycle.take_pending().is_some() {
                crate::observability::counter_inc("fitz_handshake_timeouts_http_total");
            }
            tracing::debug!("HTTP connection error: {error}");
        }
        Err(_) => tracing::debug!("HTTP connection reached its maximum lifetime"),
    }

    lifecycle.finish_http();

    Ok(())
}

async fn reject_http_connection(stream: TcpStream) {
    let service = service_fn(|_req: Request| async {
        Ok::<_, std::convert::Infallible>(
            hyper::http::Response::builder()
                .status(503)
                .header("Retry-After", "1")
                .body(crate::api::http::Body::from(
                    "Fitz connection limit reached",
                ))
                .unwrap(),
        )
    });
    let mut builder = http1::Builder::new();
    builder
        .keep_alive(false)
        .timer(TokioTimer::new())
        .header_read_timeout(crate::api::ingress::HTTP_HEADER_READ_TIMEOUT);
    let connection = builder.serve_connection(TokioIo::new(stream), service);
    let _ = tokio::time::timeout(
        crate::api::ingress::HTTP_CONNECTION_MAX_LIFETIME,
        connection,
    )
    .await;
}

async fn spawn_overload_rejection(
    stream: TcpStream,
    connections: &super::SessionTasks,
    rejection_limiter: &Arc<tokio::sync::Semaphore>,
) -> bool {
    let Ok(permit) = rejection_limiter.clone().try_acquire_owned() else {
        return false;
    };
    connections.lock().await.spawn(async move {
        let _permit = permit;
        reject_http_connection(stream).await;
    });
    true
}

fn is_websocket_upgrade(req: &Request) -> bool {
    req.headers()
        .get("upgrade")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn should_reserve_global_connection_capacity_from_http() {
        assert_eq!(http_connection_limit(10_000), 1_024);
        assert_eq!(http_connection_limit(100), 25);
        assert_eq!(http_connection_limit(1), 1);
    }

    #[tokio::test]
    async fn should_bound_http_overload_rejection_work() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("local address");
        let connections = session_tasks();
        let rejection_limiter =
            Arc::new(tokio::sync::Semaphore::new(MAX_REJECTED_HTTP_CONNECTIONS));
        let mut clients = Vec::with_capacity(MAX_REJECTED_HTTP_CONNECTIONS);
        for _ in 0..MAX_REJECTED_HTTP_CONNECTIONS {
            let client = TcpStream::connect(address).await.expect("client connect");
            let (server, _) = listener.accept().await.expect("accepted connection");
            assert!(spawn_overload_rejection(server, &connections, &rejection_limiter).await);
            clients.push(client);
        }
        let extra_client = TcpStream::connect(address)
            .await
            .expect("extra client connect");
        let (extra_server, _) = listener.accept().await.expect("extra accepted connection");

        // Act
        let rejected =
            spawn_overload_rejection(extra_server, &connections, &rejection_limiter).await;
        let mut extra_response = Vec::new();
        let read_result = tokio::time::timeout(
            Duration::from_millis(100),
            extra_client.take(1).read_to_end(&mut extra_response),
        )
        .await
        .expect("excess socket closes promptly");

        // Assert
        assert!(!rejected);
        assert_eq!(read_result.expect("read excess socket"), 0);
        for mut client in clients {
            client
                .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .expect("write request");
            let mut response = Vec::new();
            client
                .read_to_end(&mut response)
                .await
                .expect("read response");
            assert!(response.starts_with(b"HTTP/1.1 503"));
            assert!(String::from_utf8_lossy(&response)
                .to_ascii_lowercase()
                .contains("retry-after: 1\r\n"));
        }
        let mut tasks = connections.lock().await;
        while tasks.join_next().await.is_some() {}
    }
}
