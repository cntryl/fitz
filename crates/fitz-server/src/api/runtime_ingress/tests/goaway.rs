//! GOAWAY reaches every live session when the broker drains.

use super::*;

struct CapturingSink(Arc<std::sync::Mutex<Vec<crate::runtime::EncodedClientFrame>>>);

struct FullInbox;

impl MailboxSink for FullInbox {
    fn deliver(&self, _: Envelope) -> Result<(), DeliveryError> {
        Err(DeliveryError::MailboxFull {
            capacity: 1,
            current_len: 1,
        })
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

impl MailboxSink for CapturingSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        if let Some(frame) = envelope.payload::<crate::runtime::EncodedClientFrame>() {
            self.0.lock().unwrap().push(frame.clone());
        }
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

type Captured = Arc<std::sync::Mutex<Vec<crate::runtime::EncodedClientFrame>>>;

fn open_connected_session(
    rt: &tokio::runtime::Runtime,
    router: &Arc<crate::runtime::Router>,
    ingress: &RuntimeIngress,
    session_id: u64,
) -> Captured {
    let frames: Captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    router.register(
        crate::runtime::routing::RouteAddress::new(
            crate::runtime::routing::RouteFamily::new(1),
            crate::runtime::routing::Route::new(format!("inbox://session/{session_id}")),
        ),
        Arc::new(CapturingSink(frames.clone())) as Arc<dyn MailboxSink>,
    );
    let mut session = make_session_info(session_id, TransportKind::Tcp);
    session.route_family = crate::runtime::routing::RouteFamily::new(1);
    rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        ingress
            .on_frame(
                session_id,
                ChannelId::Control,
                crate::protocol::message::MessageType::CONNECT,
                connect_payload(""),
                None,
            )
            .await
    });
    frames
}

#[tokio::test]
async fn should_close_connect_when_hello_cannot_be_queued() {
    // Arrange
    let router = Arc::new(crate::runtime::Router::new());
    let session_id = 9_299;
    router.register(
        crate::runtime::routing::session_inbox_address(RouteFamily::new(1), session_id),
        Arc::new(FullInbox),
    );
    let ingress = RuntimeIngress::new(false).with_router(router);
    ingress
        .on_open(make_session_info(session_id, TransportKind::Tcp))
        .await
        .unwrap();

    // Act
    let result = ingress
        .on_frame(
            session_id,
            ChannelId::Control,
            MessageType::CONNECT,
            connect_payload(""),
            None,
        )
        .await;

    // Assert
    assert!(matches!(result, IngressDecision::Close(reason) if reason.contains("HELLO")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_not_queue_hello_when_connect_expires_during_announcement() {
    // Arrange
    let router = Arc::new(crate::runtime::Router::new());
    let ingress = Arc::new(RuntimeIngress::new(false).with_router(router.clone()));
    for (session_id, transport) in [
        (9_300, TransportKind::Tcp),
        (9_301, TransportKind::WebSocket),
    ] {
        let frames: Captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        router.register(
            crate::runtime::routing::session_inbox_address(RouteFamily::new(1), session_id),
            Arc::new(CapturingSink(frames.clone())),
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        let mut session = make_session_info(session_id, transport);
        session.metadata = Arc::new(SessionMetadata::new().with_connect_deadline(deadline));
        ingress.on_open(session).await.unwrap();
        let locking_ingress = ingress.clone();
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _lock = locking_ingress.dispatcher.drain_announcements.lock();
            let _ = locked_tx.send(());
            release_rx.recv().unwrap();
        });
        locked_rx.await.unwrap();
        let connecting = ingress.clone();
        let connect = tokio::spawn(async move {
            connecting
                .on_frame(
                    session_id,
                    ChannelId::Control,
                    MessageType::CONNECT,
                    connect_payload(""),
                    None,
                )
                .await
        });
        tokio::time::timeout(Duration::from_millis(500), async {
            while !ingress
                .get_session(session_id)
                .is_some_and(|session| session.authenticated)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Act
        tokio::time::sleep_until(
            tokio::time::Instant::from_std(deadline) + Duration::from_millis(10),
        )
        .await;
        release_tx.send(()).unwrap();
        let result = connect.await.unwrap();
        holder.join().unwrap();

        // Assert
        assert!(matches!(result, IngressDecision::Close(_)));
        assert!(frames.lock().unwrap().is_empty());
    }
}

fn decoded_goaway(frames: &Captured) -> crate::protocol::wire3::handshake::GoAway {
    let frames = frames.lock().unwrap();
    assert_eq!(frames.len(), 2, "HELLO then GOAWAY, got {frames:?}");
    assert_eq!(
        frames[1].meta.message_type,
        crate::protocol::wire3::control::GOAWAY
    );
    assert!(frames[1].meta.correlation.is_none());
    crate::protocol::wire3::handshake::GoAway::decode(&frames[1].payload).expect("GOAWAY body")
}

#[test]
fn should_send_goaway_with_the_grace_to_every_live_session() {
    // Arrange
    let rt = tokio::runtime::Runtime::new().unwrap();
    let router = Arc::new(crate::runtime::Router::new());
    let ingress = RuntimeIngress::new(false).with_router(router.clone());
    let first = open_connected_session(&rt, &router, &ingress, 9_200);
    let second = open_connected_session(&rt, &router, &ingress, 9_201);

    // Act
    ingress.announce_goaway(
        crate::protocol::wire2::catalog::DRAINING,
        25_000,
        "redeploy",
    );

    // Assert
    for frames in [&first, &second] {
        let goaway = decoded_goaway(frames);
        assert_eq!(goaway.code, crate::protocol::wire2::catalog::DRAINING);
        assert_eq!(goaway.grace_ms, 25_000);
        assert_eq!(goaway.reason, "redeploy");
    }
}

#[test]
fn should_announce_goaway_when_the_runtime_begins_draining() {
    // Arrange
    let rt = tokio::runtime::Runtime::new().unwrap();
    let router = Arc::new(crate::runtime::Router::new());
    let ingress = Arc::new(RuntimeIngress::new(false).with_router(router.clone()));
    let frames = open_connected_session(&rt, &router, &ingress, 9_202);
    let runtime = crate::boot::Runtime::new(router.clone());
    runtime.attach_ingress(ingress.clone());

    // Act
    runtime.begin_drain();
    runtime.begin_drain();

    // Assert
    let goaway = decoded_goaway(&frames);
    assert_eq!(goaway.code, crate::protocol::wire2::catalog::DRAINING);
    assert_eq!(
        u64::from(goaway.grace_ms),
        runtime.drain_grace_seconds() * 1_000
    );
    assert_eq!(goaway.reason, runtime.drain_close_reason());
}

#[test]
fn should_wait_until_hello_to_announce_goaway_to_a_connecting_session() {
    // Arrange
    let rt = tokio::runtime::Runtime::new().unwrap();
    let router = Arc::new(crate::runtime::Router::new());
    let ingress = RuntimeIngress::new(false).with_router(router.clone());
    let session_id = 9_203;
    let frames: Captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    router.register(
        crate::runtime::routing::RouteAddress::new(
            crate::runtime::routing::RouteFamily::new(1),
            crate::runtime::routing::Route::new(format!("inbox://session/{session_id}")),
        ),
        Arc::new(CapturingSink(frames.clone())) as Arc<dyn MailboxSink>,
    );
    let mut session = make_session_info(session_id, TransportKind::Tcp);
    session.route_family = crate::runtime::routing::RouteFamily::new(1);
    rt.block_on(ingress.on_open(session)).unwrap();

    // Act
    ingress.announce_goaway(
        crate::protocol::wire2::catalog::DRAINING,
        25_000,
        "redeploy",
    );
    let before_connect = frames.lock().unwrap().clone();
    rt.block_on(ingress.on_frame(
        session_id,
        ChannelId::Control,
        crate::protocol::message::MessageType::CONNECT,
        connect_payload(""),
        None,
    ));

    // Assert
    assert!(before_connect.is_empty(), "GOAWAY cannot precede HELLO");
    let captured = frames.lock().unwrap();
    assert_eq!(captured.len(), 2, "HELLO followed by GOAWAY");
    assert_eq!(
        captured[0].meta.message_type,
        crate::protocol::wire3::control::HELLO
    );
    assert_eq!(
        captured[1].meta.message_type,
        crate::protocol::wire3::control::GOAWAY
    );
}
