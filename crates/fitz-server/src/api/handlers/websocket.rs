use crate::api::handlers::{ConnectionLifecycle, SessionCloseFinalizer};
use crate::api::http::{Body, Request, Response};
use crate::api::ingress::IngressConfig;
use crate::api::runtime_ingress::Ingress;
use crate::session::{
    generate_session_id, CloseReason, Session, SessionMetadata, SessionPermissions, TransportKind,
};
use bytes::Bytes;
use futures_util::{Sink, SinkExt};
use hyper_tungstenite::tungstenite::error::ProtocolError;
use hyper_tungstenite::tungstenite::protocol::WebSocketConfig;
use hyper_tungstenite::tungstenite::Error as WsError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod reader;

const MAX_WEBSOCKET_WRITE_BATCH_FRAMES: usize = 64;

fn websocket_session_frame_error_reason(error: &crate::session::SessionError) -> String {
    format!("session frame error: {error:?}")
}

fn websocket_close_reason(result: &Result<(), String>) -> CloseReason {
    match result {
        Ok(()) => CloseReason::ClientClose,
        Err(reason) if reason.contains("pong timeout") => CloseReason::Timeout,
        Err(reason) => CloseReason::Error(reason.clone()),
    }
}

fn monotonic_elapsed_millis(origin: Instant) -> u64 {
    origin.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

fn websocket_pong_timed_out(last_pong_ms: u64, now_ms: u64, timeout: Duration) -> bool {
    let timeout_ms = timeout.as_millis().try_into().unwrap_or(u64::MAX);
    now_ms.saturating_sub(last_pong_ms) >= timeout_ms
}

fn is_normal_websocket_disconnect(error: &WsError) -> bool {
    matches!(
        error,
        WsError::ConnectionClosed | WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake)
    )
}

fn bounded_websocket_config(max_frame_size: usize) -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(max_frame_size))
        .max_frame_size(Some(max_frame_size))
}

fn cache_websocket_authentication(authenticated: &mut bool, lookup: impl FnOnce() -> bool) -> bool {
    if !*authenticated {
        *authenticated = lookup();
    }
    *authenticated
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_websocket(
    req: Request,
    ingress: Arc<dyn Ingress>,
    config: IngressConfig,
    runtime: Arc<crate::boot::Runtime>,
    websocket_tasks: super::SessionTasks,
    ws_allowed_origins: Arc<Vec<crate::api::origin::ExactOrigin>>,
    connection_lifecycle: ConnectionLifecycle,
    accepted_at: tokio::time::Instant,
) -> Result<Response, std::convert::Infallible> {
    let accepted_pending = connection_lifecycle.take_pending();
    // Note: increment_connections / decrement_connections are handled by the
    // HTTP listener wrapper (handle_http_upgrade) — no additional counter here.
    if !runtime.is_ready_for_traffic() {
        crate::observability::counter_inc("fitz_admission_rejections_websocket_not_ready_total");
        tracing::debug!(
            lifecycle = runtime.lifecycle_state().as_str(),
            storage_ready = runtime.is_storage_ready(),
            domains_ready = runtime.are_domains_ready(),
            startup_complete = runtime.is_startup_complete(),
            "WebSocket upgrade rejected: broker data plane is not ready"
        );
        return Ok(hyper::http::Response::builder()
            .status(503)
            .header("Retry-After", "1")
            .body(Body::from("Fitz broker data plane is not ready"))
            .unwrap());
    }

    if !websocket_origin_allowed(&req, ws_allowed_origins.as_slice()) {
        tracing::warn!("WebSocket upgrade rejected: origin not allowed");
        return Ok(hyper::http::Response::builder()
            .status(403)
            .body(Body::from("WebSocket origin not allowed"))
            .unwrap());
    }

    let Some(pending_connect) = accepted_pending.or_else(|| config.try_pending_connect()) else {
        crate::observability::counter_inc("fitz_admission_rejections_websocket_pending_total");
        return Ok(hyper::http::Response::builder()
            .status(503)
            .header("Retry-After", "1")
            .body(Body::from("Fitz handshake capacity is full"))
            .unwrap());
    };

    let websocket_config = bounded_websocket_config(config.max_frame_size);
    match hyper_tungstenite::upgrade(req, Some(websocket_config)) {
        Ok((response, websocket_fut)) => {
            let runtime_clone = runtime.clone();
            let router = runtime.router.clone();
            connection_lifecycle.handoff_to_websocket();
            let websocket_lifecycle = connection_lifecycle.websocket_owner();
            websocket_tasks.lock().await.spawn(async move {
                match crate::api::ingress::within_connect_deadline(
                    websocket_fut,
                    false,
                    accepted_at + crate::api::ingress::CONNECT_DEADLINE,
                    "fitz_handshake_timeouts_websocket_total",
                )
                .await
                {
                    Ok(Ok(ws_stream)) => {
                        tracing::debug!("WebSocket upgrade completed");
                        if let Err(e) = run_websocket_session(
                            ws_stream,
                            ingress,
                            config,
                            runtime_clone,
                            router,
                            websocket_lifecycle,
                            (accepted_at, pending_connect),
                        )
                        .await
                        {
                            tracing::debug!("WebSocket session error: {}", e);
                        }
                    }
                    Ok(Err(e)) => {
                        tracing::debug!("WebSocket upgrade error: {}", e);
                    }
                    Err(error) => tracing::debug!(%error, "WebSocket upgrade timed out"),
                }
            });

            Ok(response)
        }
        Err(e) => {
            tracing::debug!("WebSocket upgrade rejected: {}", e);
            Ok(hyper::http::Response::builder()
                .status(400)
                .body(Body::from("Bad WebSocket upgrade request"))
                .unwrap())
        }
    }
}

fn websocket_origin_allowed<B>(
    req: &hyper::Request<B>,
    allowed_origins: &[crate::api::origin::ExactOrigin],
) -> bool {
    if allowed_origins.is_empty() {
        return true;
    }

    let mut origin_values = req.headers().get_all("origin").iter();
    let Some(origin_value) = origin_values.next() else {
        return true;
    };
    if origin_values.next().is_some() {
        return false;
    }
    let Some(origin) = origin_value
        .to_str()
        .ok()
        .and_then(|value| crate::api::origin::parse_exact_origin(value).ok())
    else {
        return false;
    };

    allowed_origins
        .iter()
        .any(|allowed| allowed.same_origin(&origin))
}

async fn send_websocket_batch<S>(
    ws_sender: &mut S,
    first_frame: Bytes,
    outbound_rx: &mut tokio::sync::mpsc::Receiver<Bytes>,
    outbound_sink: Option<&crate::api::outbound::SessionOutboundSink>,
) -> Result<usize, String>
where
    S: Sink<hyper_tungstenite::tungstenite::Message> + Unpin,
    S::Error: std::fmt::Display,
{
    use hyper_tungstenite::tungstenite::Message;

    let mut rejected = super::is_connect_rejected_frame(&first_frame);
    // The sender copies a frame and drops it. Retain the reservations until the
    // batch reaches the socket.
    let mut retained_frames = vec![first_frame.clone()];
    ws_sender
        .feed(Message::Binary(first_frame))
        .await
        .map_err(|error| format!("WebSocket writer error: {error}"))?;
    let mut frame_count = 1usize;
    while frame_count < MAX_WEBSOCKET_WRITE_BATCH_FRAMES {
        let Ok(frame) = outbound_rx.try_recv() else {
            break;
        };
        rejected |= super::is_connect_rejected_frame(&frame);
        retained_frames.push(frame.clone());
        ws_sender
            .feed(Message::Binary(frame))
            .await
            .map_err(|error| format!("WebSocket writer error: {error}"))?;
        frame_count += 1;
    }
    ws_sender
        .flush()
        .await
        .map_err(|error| format!("WebSocket writer error: {error}"))?;
    if let Some(sink) = outbound_sink.filter(|_| rejected) {
        sink.connection.mark_rejection_flushed();
    }
    Ok(frame_count)
}

#[allow(clippy::too_many_arguments)]
async fn run_websocket_writer<S>(
    mut ws_sender: futures_util::stream::SplitSink<
        hyper_tungstenite::WebSocketStream<S>,
        hyper_tungstenite::tungstenite::Message,
    >,
    mut outbound_rx: tokio::sync::mpsc::Receiver<Bytes>,
    ws_session_id: u64,
    runtime_for_writes: Arc<crate::boot::Runtime>,
    ingress_for_writes: Arc<dyn Ingress>,
    mut control_rx: tokio::sync::mpsc::Receiver<hyper_tungstenite::tungstenite::Message>,
    last_pong: Arc<AtomicU64>,
    monotonic_origin: Arc<Instant>,
    outbound_sink: Arc<crate::api::outbound::SessionOutboundSink>,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use hyper_tungstenite::tungstenite::Message;

    tracing::debug!(
        session_id = ws_session_id,
        "WS outbound writer task started"
    );
    let mut ping_interval = tokio::time::interval(crate::api::ingress::WEBSOCKET_PING_INTERVAL);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut outbound_open = true;
    let mut control_open = true;
    let mut ping_sent = false;

    loop {
        tokio::select! {
            frame = outbound_rx.recv(), if outbound_open => {
                match frame {
                    Some(frame) => {
                        tracing::debug!(session_id = ws_session_id, frame_len = frame.len(), "WS outbound: sending frame to wire");
                        let frame_count = send_websocket_batch(
                            &mut ws_sender,
                            frame,
                            &mut outbound_rx,
                            Some(&outbound_sink),
                        ).await?;
                        for _ in 0..frame_count {
                            runtime_for_writes.increment_messages_sent();
                            ingress_for_writes.record_frame_sent(ws_session_id);
                        }
                    }
                    None => outbound_open = false,
                }
            }
            control = control_rx.recv(), if control_open => {
                match control {
                    Some(control) => ws_sender.send(control).await.map_err(|error| format!("WebSocket control writer error: {error}"))?,
                    None => control_open = false,
                }
            }
            _ = ping_interval.tick() => {
                let now_ms = monotonic_elapsed_millis(*monotonic_origin);
                if ping_sent && websocket_pong_timed_out(
                    last_pong.load(Ordering::Acquire),
                    now_ms,
                    crate::api::ingress::WEBSOCKET_PONG_TIMEOUT,
                ) {
                    return Err("websocket pong timeout".to_string());
                }
                ws_sender.send(Message::Ping(bytes::Bytes::new())).await.map_err(|error| format!("WebSocket ping error: {error}"))?;
                ping_sent = true;
            }
            else => break,
        }

        if !outbound_open && !control_open {
            break;
        }
    }
    tracing::debug!(session_id = ws_session_id, "WS outbound writer task ended");
    Ok(())
}

async fn finish_websocket_writer(
    writer_handle: &mut tokio::task::JoinHandle<Result<(), String>>,
    writer_already_joined: bool,
    session_id: u64,
) {
    if writer_already_joined {
        return;
    }
    if let Err(error) = tokio::time::timeout(Duration::from_secs(1), &mut *writer_handle).await {
        tracing::warn!(
            session_id,
            error = %error,
            "WS writer task did not terminate in time; aborting"
        );
        writer_handle.abort();
        if let Err(join_error) = writer_handle.await {
            if !join_error.is_cancelled() {
                tracing::warn!(
                    session_id,
                    error = %join_error,
                    "WS writer task failed while being joined"
                );
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn run_websocket_session<S>(
    ws_stream: hyper_tungstenite::WebSocketStream<S>,
    ingress: Arc<dyn Ingress>,
    config: IngressConfig,
    runtime: Arc<crate::boot::Runtime>,
    router: Arc<crate::runtime::Router>,
    connection_lifecycle: ConnectionLifecycle,
    handshake: (
        tokio::time::Instant,
        crate::api::ingress::PendingConnectPermit,
    ),
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use futures_util::StreamExt;

    let session_id = generate_session_id();

    let session_config = crate::session::NewSessionConfig::unauthenticated(
        TransportKind::WebSocket,
        None,
        SessionPermissions::empty(),
        SessionMetadata::new().with_connect_deadline(
            (handshake.0 + crate::api::ingress::CONNECT_DEADLINE).into_std(),
        ),
        config.channel_capacity,
        None,
        crate::runtime::routing::RouteFamily::new(1),
    );
    let mut session = Session::new(session_id, session_config);

    let session_id = ingress.on_open(session.info()).await?;

    tracing::debug!(
        session_id = session_id,
        "WebSocket session accepted by ingress"
    );

    let (ws_sender, mut ws_receiver) = ws_stream.split();
    let (outbound_tx, outbound_rx) = tokio::sync::mpsc::channel::<Bytes>(config.channel_capacity);
    let (control_tx, control_rx) = tokio::sync::mpsc::channel(8);
    let monotonic_origin = Arc::new(Instant::now());
    let last_pong = Arc::new(AtomicU64::new(0));

    let buffer_budget = config.session_buffer_budget();
    let (frame_tx, frame_rx) = tokio::sync::mpsc::channel(config.channel_capacity);
    let (sink, mut close_signal) =
        crate::api::outbound::SessionOutboundSink::with_close_signal(outbound_tx.clone());
    let sink = Arc::new(
        sink.with_max_message_bytes(config.max_frame_size)
            .with_buffer_budget(buffer_budget.clone()),
    );
    let mut inbox_route =
        crate::runtime::routing::session_inbox_address(session.info().route_family, session_id);
    tracing::debug!(
        session_id = session_id,
        inbox = %inbox_route,
        "Registering outbound sink at inbox route"
    );
    router.register(
        inbox_route.clone(),
        sink.clone() as std::sync::Arc<dyn crate::runtime::router::MailboxSink>,
    );
    let finalizer = Arc::new(SessionCloseFinalizer::new(
        ingress.clone(),
        router.clone(),
        session_id,
        inbox_route.clone(),
    ));

    let ws_session_id = session_id;
    let runtime_for_writes = runtime.clone();
    let ingress_for_writes = ingress.clone();
    // Capture the handle so we can await graceful drain when the session closes.
    let writer_last_pong = last_pong.clone();
    let writer_monotonic_origin = monotonic_origin.clone();
    let writer_sink = sink.clone();
    let writer_handle = tokio::spawn(async move {
        run_websocket_writer(
            ws_sender,
            outbound_rx,
            ws_session_id,
            runtime_for_writes,
            ingress_for_writes,
            control_rx,
            writer_last_pong,
            writer_monotonic_origin,
            writer_sink,
        )
        .await
    });

    let mut writer_handle = writer_handle;
    let runtime_for_shutdown = runtime.clone();
    let mut writer_already_joined = false;
    let result = tokio::select! {
        _ = close_signal.changed() => {
            writer_handle.abort();
            Err(close_signal.borrow().unwrap_or("session close control ended").to_string())
        }
        result = reader::read_frames(
            &mut ws_receiver,
            reader::ReaderContext {
                config: &config,
                budget: buffer_budget,
                frames: frame_tx,
                control: &control_tx,
                last_pong: &last_pong,
                monotonic_origin: &monotonic_origin,
                session_id,
                sink: &sink,
            },
        ) => {
            writer_handle.abort();
            result
        }
        result = process_websocket_frames(
            frame_rx,
            WebSocketFrameContext {
                session: &mut session,
                ingress: ingress.as_ref(),
                runtime: &runtime,
                router: &router,
                session_id,
                sink: &sink,
                inbox_route: &mut inbox_route,
                finalizer: &finalizer,
                connect_deadline: handshake.0 + crate::api::ingress::CONNECT_DEADLINE,
                pending_connect: Some(handshake.1),
            },
        ) => {
            writer_handle.abort();
            result
        }
        writer_result = &mut writer_handle => {
            writer_already_joined = true;
            match writer_result {
                Ok(Ok(())) => Err("WebSocket writer stopped".to_string()),
                Ok(Err(error)) => Err(error),
                Err(error) => Err(format!("WebSocket writer task failed: {error}")),
            }
        }
        () = async {
            while !runtime_for_shutdown.is_shutting_down() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        } => {
            writer_handle.abort();
            Err("server shutdown".to_string())
        }
    };

    let close_reason = websocket_close_reason(&result);
    finalizer.finish(close_reason).await;

    drop(sink);
    drop(outbound_tx);
    drop(control_tx);
    finish_websocket_writer(&mut writer_handle, writer_already_joined, session_id).await;

    connection_lifecycle.finish();

    if result.is_ok() {
        tracing::debug!("WebSocket connection closed, session {}", session_id);
    }
    result
}

struct WebSocketFrameContext<'a> {
    session: &'a mut Session,
    ingress: &'a dyn Ingress,
    runtime: &'a Arc<crate::boot::Runtime>,
    router: &'a Arc<crate::runtime::Router>,
    session_id: u64,
    sink: &'a Arc<crate::api::outbound::SessionOutboundSink>,
    inbox_route: &'a mut crate::runtime::routing::RouteAddress,
    finalizer: &'a Arc<SessionCloseFinalizer>,
    connect_deadline: tokio::time::Instant,
    pending_connect: Option<crate::api::ingress::PendingConnectPermit>,
}

async fn process_websocket_frames(
    mut frames: tokio::sync::mpsc::Receiver<reader::ReceivedFrame>,
    mut context: WebSocketFrameContext<'_>,
) -> Result<(), String> {
    let mut authenticated = false;
    loop {
        let authentication_complete = cache_websocket_authentication(&mut authenticated, || {
            context
                .ingress
                .get_session_info(context.session_id)
                .is_some_and(|session| session.authenticated)
        });
        let next = crate::api::ingress::within_connect_deadline(
            frames.recv(),
            authentication_complete,
            context.connect_deadline,
            "fitz_handshake_timeouts_websocket_total",
        )
        .await?;
        let Some(reader::ReceivedFrame { frame, received_at }) = next else {
            return Ok(());
        };
        context.runtime.increment_messages_received();
        context.ingress.record_frame_received(context.session_id);
        let process = async {
            let _busy = context.sink.begin_frame();
            crate::api::session::process_bounded_session_frame_at(
                context.session,
                frame,
                context.ingress,
                received_at,
                context.sink,
            )
            .await
        };
        let frame_result = crate::api::ingress::within_connect_deadline(
            process,
            authentication_complete,
            context.connect_deadline,
            "fitz_handshake_timeouts_websocket_total",
        )
        .await?;
        if let Err(crate::session::SessionError::Unsupported {
            message_type,
            correlation,
            reason,
        }) = &frame_result
        {
            if let Err(reason) = super::answer_unsupported_frame(
                context.sink,
                context.session_id,
                *message_type,
                *correlation,
                reason,
            ) {
                break Err(reason);
            }
            continue;
        }
        if let Err(error) = frame_result {
            context.sink.connection.flush_rejection().await;
            if crate::api::session::is_stale_session_frame_error(&error) {
                tracing::debug!(
                    session_id = context.session_id,
                    error = %error,
                    "WS frame processing encountered a stale frame for an already-closed session"
                );
                break Ok(());
            }
            let reason = websocket_session_frame_error_reason(&error);
            tracing::debug!(session_id = context.session_id, error = %reason, "WS session frame processing error");
            break Err(reason);
        }

        if let Some(session) = context
            .ingress
            .get_session_info(context.session_id)
            .filter(|session| session.authenticated)
        {
            drop(context.pending_connect.take());
            authenticated = true;
            context.sink.join_family(session.route_family);
        }

        if let Some(updated_route_family) = context.ingress.get_route_family(context.session_id) {
            if updated_route_family != *context.inbox_route.family() {
                context.router.unregister(context.inbox_route);
                *context.inbox_route = crate::runtime::routing::session_inbox_address(
                    updated_route_family,
                    context.session_id,
                );
                context.router.register(
                    context.inbox_route.clone(),
                    context.sink.clone() as std::sync::Arc<dyn crate::runtime::router::MailboxSink>,
                );
                context.finalizer.add_route(context.inbox_route.clone());
            }
        }
        tracing::trace!(
            session_id = context.session_id,
            "WS inbound frame processed successfully"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{
        bounded_websocket_config, cache_websocket_authentication, finish_websocket_writer,
        is_normal_websocket_disconnect, send_websocket_batch, websocket_close_reason,
        websocket_origin_allowed, websocket_pong_timed_out, websocket_session_frame_error_reason,
    };
    use crate::protocol::frame::ChannelId;
    use crate::session::{CloseReason, SessionError};
    use bytes::Bytes;
    use hyper::Request;
    use hyper_tungstenite::tungstenite::error::ProtocolError;
    use hyper_tungstenite::tungstenite::Error as WsError;
    use hyper_tungstenite::tungstenite::Message;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn should_expire_pong_only_after_monotonic_timeout_boundary() {
        // Arrange
        let last_pong_ms = 250;

        // Act
        let timeout_ms = u64::try_from(crate::api::ingress::WEBSOCKET_PONG_TIMEOUT.as_millis())
            .expect("timeout fits");
        let before_deadline = websocket_pong_timed_out(
            last_pong_ms,
            last_pong_ms + timeout_ms - 1,
            crate::api::ingress::WEBSOCKET_PONG_TIMEOUT,
        );
        let at_deadline = websocket_pong_timed_out(
            last_pong_ms,
            last_pong_ms + timeout_ms,
            crate::api::ingress::WEBSOCKET_PONG_TIMEOUT,
        );

        // Assert
        assert!(!before_deadline);
        assert!(at_deadline);
    }

    struct DropSignal(Arc<AtomicBool>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn should_ignore_stale_websocket_frame_after_session_shutdown() {
        // Arrange
        let error = SessionError::IngressClose("unknown session: 42".to_string());

        // Act
        let result = crate::api::session::is_stale_session_frame_error(&error);

        // Assert
        assert!(result);
    }

    #[tokio::test]
    async fn should_not_poll_websocket_writer_after_it_won_the_session_race() {
        // Arrange
        let mut writer_handle = tokio::spawn(async { Ok(()) });
        let writer_result = (&mut writer_handle).await;
        assert!(matches!(writer_result, Ok(Ok(()))));

        // Act
        let cleanup = tokio::spawn(async move {
            finish_websocket_writer(&mut writer_handle, true, 7).await;
        })
        .await;

        // Assert
        assert!(cleanup.is_ok(), "cleanup panicked: {cleanup:?}");
    }

    #[tokio::test]
    async fn should_terminate_websocket_writer_after_cleanup_timeout() {
        // Arrange
        let dropped = Arc::new(AtomicBool::new(false));
        let signal = DropSignal(dropped.clone());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut writer_handle = tokio::spawn(async move {
            let _signal = signal;
            let _ = started_tx.send(());
            std::future::pending::<Result<(), String>>().await
        });
        started_rx.await.expect("writer task started");

        // Act
        finish_websocket_writer(&mut writer_handle, false, 7).await;

        // Assert
        assert!(dropped.load(Ordering::Acquire));
        assert!(writer_handle.is_finished());
    }

    #[test]
    fn should_stop_authentication_lookups_after_websocket_authenticates() {
        // Arrange
        let lookups = std::cell::Cell::new(0);
        let mut authenticated = false;

        // Act
        for _ in 0..2 {
            assert!(cache_websocket_authentication(&mut authenticated, || {
                lookups.set(lookups.get() + 1);
                true
            }));
        }

        // Assert
        assert_eq!(lookups.get(), 1);
    }

    #[test]
    fn should_treat_websocket_backpressure_as_terminal_session_error() {
        // Arrange
        let reason =
            websocket_session_frame_error_reason(&SessionError::Backpressure(ChannelId::Control));
        let result = Err(reason.clone());

        // Act
        let close_reason = websocket_close_reason(&result);

        // Assert: a non-timeout session error maps to CloseReason::Error (not
        // Timeout/ClientClose), and the close carries the same reason that was
        // produced — not a fixed string, since the reason text is itself derived
        // from the SessionError and may evolve.
        assert!(matches!(
            close_reason,
            CloseReason::Error(message) if message == reason
        ));
    }

    #[test]
    fn should_treat_connection_reset_without_close_handshake_as_graceful_disconnect() {
        // Arrange
        let error = WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake);

        // Act
        let result = is_normal_websocket_disconnect(&error);

        // Assert
        assert!(result);
    }

    #[test]
    fn should_bound_websocket_decoder_to_ingress_frame_limit() {
        // Arrange
        let max_frame_size = 512 * 1024;

        // Act
        let config = bounded_websocket_config(max_frame_size);

        // Assert
        assert_eq!(config.max_message_size, Some(max_frame_size));
        assert_eq!(config.max_frame_size, Some(max_frame_size));
    }

    #[tokio::test]
    async fn should_batch_queued_websocket_frames_in_wire_order() {
        // Arrange
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        tx.try_send(Bytes::from_static(b"second"))
            .expect("queue second frame");
        tx.try_send(Bytes::from_static(b"third"))
            .expect("queue third frame");
        let mut messages = Vec::new();

        // Act
        let frame_count = {
            let mut sink = futures_util::sink::unfold(&mut messages, |messages, message| {
                messages.push(message);
                std::future::ready(Ok::<_, std::convert::Infallible>(messages))
            });
            send_websocket_batch(&mut sink, Bytes::from_static(b"first"), &mut rx, None)
                .await
                .expect("send WebSocket frame batch")
        };

        // Assert
        assert_eq!(frame_count, 3);
        assert_eq!(
            messages,
            vec![
                Message::Binary(Bytes::from_static(b"first")),
                Message::Binary(Bytes::from_static(b"second")),
                Message::Binary(Bytes::from_static(b"third")),
            ]
        );
    }

    #[tokio::test]
    async fn should_hold_the_room_of_websocket_frames_until_a_slow_client_reads() {
        use crate::api::buffer_budget::{BrokerBudget, BufferBudget, TransportLimits};
        use hyper_tungstenite::tungstenite::protocol::Role;

        // Arrange
        let limits = TransportLimits::for_message_limit(1024 * 1024);
        let broker = Arc::new(BrokerBudget::new(limits));
        let budget = BufferBudget::new(broker.clone());
        budget.join_family(1);
        let frame = || {
            let bytes = Bytes::from(vec![7; 100 * 1024]);
            budget.outgoing(bytes, |_| true).expect("room")
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        for _ in 0..3 {
            tx.try_send(frame()).expect("queue frame");
        }
        let (server, client) = tokio::io::duplex(1024);
        let mut server =
            hyper_tungstenite::WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client =
            hyper_tungstenite::WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut batch = Box::pin(send_websocket_batch(&mut server, frame(), &mut rx, None));

        // Act
        let blocked = futures_util::poll!(&mut batch).is_pending();
        let while_blocked = broker.held();
        let read = async {
            for _ in 0..4 {
                futures_util::StreamExt::next(&mut client)
                    .await
                    .expect("message")
                    .expect("frame");
            }
        };
        let (sent, ()) = tokio::join!(batch, read);

        // Assert
        assert!(blocked);
        assert!(while_blocked >= 256 * 1024, "{while_blocked}");
        assert_eq!(sent, Ok(4));
        assert_eq!(broker.held(), 0);
    }

    #[test]
    fn should_allow_configured_websocket_origin() {
        // Arrange
        let allowed = vec![
            crate::api::origin::parse_exact_origin("https://app.example.com").expect("origin"),
        ];
        let request = Request::builder()
            .header("Origin", "https://app.example.com")
            .body(crate::api::http::Body::default())
            .expect("request");

        // Act
        let result = websocket_origin_allowed(&request, &allowed);

        // Assert
        assert!(result);
    }

    #[test]
    fn should_allow_missing_websocket_origin_when_origins_are_configured() {
        // Arrange
        let allowed = vec![
            crate::api::origin::parse_exact_origin("https://app.example.com").expect("origin"),
        ];
        let request = Request::builder()
            .body(crate::api::http::Body::default())
            .expect("request");

        // Act
        let result = websocket_origin_allowed(&request, &allowed);

        // Assert
        assert!(result);
    }
}
