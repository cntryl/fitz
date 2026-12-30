//! The frame loop against an ingress whose admission and receipts are scripted.

use super::*;
use crate::api::buffer_budget::Incoming;
use crate::api::runtime_ingress::IngressDecision;
use crate::protocol::frame::ChannelId;
use crate::protocol::message::MessageType;
use crate::protocol::wire2::header::{encode_message, HeaderFlags};
use crate::runtime::routing::RouteFamily;
use crate::session::{
    CloseReason, NewSessionConfig, SessionInfo, SessionMetadata, SessionPermissions, TransportKind,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::num::NonZeroU64;

const SESSION: u64 = 42;
const LEASE: u16 = 400;
const PUBLISH: u16 = 500;
const UNREGISTER: u16 = 301;
const RESULT: u16 = 303;
const CANCELLATION: u16 = 304;
const CREDITS: usize = 64;

/// A gate hands out one pass for each permit.
#[derive(Default)]
struct ScriptedIngress {
    /// Message types that wait for a pass before their admission.
    admission: HashMap<u16, Semaphore>,
    /// Message types that wait for a pass before their receipt.
    receipt: HashMap<u16, Semaphore>,
    /// The answer to a message type that is not accepted.
    refusal: HashMap<u16, IngressDecision>,
    admitted: parking_lot::Mutex<Vec<u16>>,
    progress: tokio::sync::Notify,
}

impl ScriptedIngress {
    fn holding_admission(kinds: &[u16]) -> Self {
        Self {
            admission: gates(kinds),
            ..Self::default()
        }
    }

    fn holding_receipts(kinds: &[u16]) -> Self {
        Self {
            receipt: gates(kinds),
            ..Self::default()
        }
    }

    fn admitted(&self, kind: u16) -> usize {
        let admitted = self.admitted.lock();
        admitted.iter().filter(|other| **other == kind).count()
    }

    /// Whether `count` messages of `kind` are admitted before `limit` ends.
    async fn admits(&self, kind: u16, count: usize, limit: Duration) -> bool {
        tokio::time::timeout(limit, async {
            while self.admitted(kind) < count {
                self.progress.notified().await;
            }
        })
        .await
        .is_ok()
    }
}

fn gates(kinds: &[u16]) -> HashMap<u16, Semaphore> {
    kinds
        .iter()
        .map(|kind| (*kind, Semaphore::new(0)))
        .collect()
}

async fn pass(gate: Option<&Semaphore>) {
    if let Some(gate) = gate {
        gate.acquire().await.expect("open gate").forget();
    }
}

#[async_trait::async_trait]
impl Ingress for ScriptedIngress {
    async fn on_open(&self, _session: SessionInfo) -> Result<u64, String> {
        Ok(SESSION)
    }

    async fn on_frame(
        &self,
        _session_id: u64,
        _channel_id: ChannelId,
        msg_type: MessageType,
        _message_payload: Bytes,
        _correlation: Option<NonZeroU64>,
    ) -> IngressDecision {
        let kind = msg_type.as_u16();
        pass(self.admission.get(&kind)).await;
        self.admitted.lock().push(kind);
        self.progress.notify_one();
        admitted();
        pass(self.receipt.get(&kind)).await;
        self.refusal
            .get(&kind)
            .cloned()
            .unwrap_or(IngressDecision::Accept)
    }

    async fn on_close(&self, _session_id: u64, _reason: CloseReason) {}

    fn get_session_info(&self, _session_id: u64) -> Option<SessionInfo> {
        Some(SessionInfo {
            session_id: SESSION,
            transport_kind: TransportKind::Tcp,
            peer_addr: None,
            metadata: Arc::new(SessionMetadata::new()),
            permissions_snapshot: SessionPermissions::empty(),
            claims: None,
            authenticated: true,
            route_family: RouteFamily::new(1),
        })
    }

    fn record_frame_received(&self, _session_id: u64) {}

    fn record_frame_sent(&self, _session_id: u64) {}
}

fn frame(kind: u16, correlation: u64, payload: &[u8]) -> BrokerFrame {
    BrokerFrame {
        frame: Incoming {
            bytes: Bytes::from(encode_message(
                kind,
                HeaderFlags::none(),
                NonZeroU64::new(correlation),
                payload,
            )),
            room: None,
        },
        received_at: Instant::now(),
    }
}

type Running = tokio::task::JoinHandle<Result<(), String>>;

/// A connected session whose frame loop reads what the sender offers.
async fn connect(
    ingress: &Arc<ScriptedIngress>,
    capacity: usize,
) -> (mpsc::Sender<BrokerFrame>, Running) {
    let (frames, received) = mpsc::channel(capacity);
    let ingress = ingress.clone();
    let running = tokio::spawn(async move {
        let router = Arc::new(crate::runtime::Router::new());
        let runtime = Arc::new(crate::boot::Runtime::new(router.clone()));
        let family = RouteFamily::new(1);
        let mut inbox_route = session_inbox_address(family, SESSION);
        let (outbound, _replies) = mpsc::channel(8);
        let sink = Arc::new(SessionOutboundSink::new(outbound));
        let finalizer = Arc::new(SessionCloseFinalizer::new(
            ingress.clone(),
            router.clone(),
            SESSION,
            inbox_route.clone(),
        ));
        let mut session = Session::new(
            SESSION,
            NewSessionConfig::unauthenticated(
                TransportKind::Tcp,
                None,
                SessionPermissions::empty(),
                SessionMetadata::new(),
                capacity,
                None,
                family,
            ),
        );
        let context = FrameContext {
            session: &mut session,
            ingress: ingress.as_ref(),
            runtime: &runtime,
            router: &router,
            session_id: SESSION,
            sink: &sink,
            inbox_route: &mut inbox_route,
            finalizer: &finalizer,
            connect_deadline: tokio::time::Instant::now() + Duration::from_secs(10),
            pending_connect: None,
            timeout_metric: "test_handshake_timeouts_total",
        };
        process_frames(received, context).await
    });
    send(&frames, frame(1, 0, b"token")).await;
    (frames, running)
}

async fn send(frames: &mpsc::Sender<BrokerFrame>, frame: BrokerFrame) {
    assert!(frames.send(frame).await.is_ok(), "the session ended");
}

async fn publish(frames: &mpsc::Sender<BrokerFrame>, count: usize) {
    for _ in 0..count {
        send(frames, frame(PUBLISH, 0, b"news")).await;
    }
}

#[tokio::test(start_paused = true)]
async fn should_admit_every_received_frame_when_the_client_stops_sending() {
    // Arrange
    let ingress = Arc::new(ScriptedIngress::holding_admission(&[PUBLISH]));
    let (frames, running) = connect(&ingress, 8).await;
    publish(&frames, 3).await;
    drop(frames);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Act
    ingress.admission[&PUBLISH].add_permits(3);
    let result = running.await.expect("frame loop");

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(ingress.admitted(PUBLISH), 3);
}

#[tokio::test(start_paused = true)]
async fn should_offer_an_unregister_only_after_the_results_sent_before_it() {
    // Arrange
    let ingress = Arc::new(ScriptedIngress::holding_admission(&[RESULT]));
    let (frames, _running) = connect(&ingress, 8).await;
    send(&frames, frame(RESULT, 0, b"done")).await;
    send(&frames, frame(LEASE, 1, b"lease")).await;
    send(&frames, frame(UNREGISTER, 2, b"route")).await;
    let limit = Duration::from_secs(1);
    let independent = ingress.admits(LEASE, 1, limit).await;

    // Act
    let overtook = ingress.admits(UNREGISTER, 1, limit).await;
    ingress.admission[&RESULT].add_permits(1);
    let followed = ingress.admits(UNREGISTER, 1, limit).await;

    // Assert
    assert_eq!((independent, overtook, followed), (true, false, true));
}

#[tokio::test(start_paused = true)]
async fn should_stop_reading_when_too_many_frames_wait_for_their_turn() {
    // Arrange
    const CAPACITY: usize = 100;
    const SENT: usize = 5_000;
    let ingress = Arc::new(ScriptedIngress::holding_admission(&[CANCELLATION]));
    let (frames, _running) = connect(&ingress, CAPACITY).await;
    // Ingress discards these controls, so they take neither a slot nor a credit.
    let malformed = || frame(CANCELLATION, 0, &[3]);

    // Act
    let mut taken = 0;
    while taken < SENT {
        let offered = frames.send(malformed());
        if tokio::time::timeout(Duration::from_secs(1), offered)
            .await
            .is_err()
        {
            break;
        }
        taken += 1;
    }
    ingress.admission[&CANCELLATION].add_permits(SENT);
    for _ in taken..SENT {
        send(&frames, malformed()).await;
    }
    let caught_up = ingress
        .admits(CANCELLATION, SENT, Duration::from_secs(1))
        .await;

    // Assert
    assert!(taken < 1_000, "{taken} frames taken from the client");
    assert!(caught_up);
}

#[tokio::test(start_paused = true)]
async fn should_keep_the_session_open_when_notice_hangs() {
    // Arrange
    let ingress = Arc::new(ScriptedIngress::holding_receipts(&[PUBLISH]));
    let (frames, running) = connect(&ingress, 256).await;
    let dropped = || {
        crate::observability::metrics()
            .counter_get(crate::observability::METRIC_TRANSPORT_DROPPED_MESSAGES)
    };
    let before = dropped();

    // Act
    publish(&frames, CREDITS + 20).await;
    send(&frames, frame(RESULT, 0, b"done")).await;
    send(&frames, frame(LEASE, 1, b"lease")).await;
    // Results expire after five seconds, so publishes must not hold them for long.
    let served = ingress.admits(RESULT, 1, Duration::from_secs(2)).await
        && ingress.admits(LEASE, 1, Duration::from_secs(2)).await;

    // Assert
    assert!(served);
    assert!(!running.is_finished());
    assert_eq!(ingress.admitted(PUBLISH), CREDITS);
    assert!(dropped() - before >= 20);
}

#[tokio::test(start_paused = true)]
async fn should_wait_for_a_slow_notice_family_without_dropping_publishes() {
    // Arrange
    const EXCESS: usize = 10;
    let ingress = Arc::new(ScriptedIngress::holding_receipts(&[PUBLISH]));
    let (frames, _running) = connect(&ingress, 256).await;

    // Act
    publish(&frames, CREDITS + EXCESS).await;
    for _ in 0..EXCESS {
        tokio::time::sleep(Duration::from_millis(900)).await;
        ingress.receipt[&PUBLISH].add_permits(1);
    }
    let all = ingress
        .admits(PUBLISH, CREDITS + EXCESS, Duration::from_secs(1))
        .await;

    // Assert
    assert!(all, "{} publishes admitted", ingress.admitted(PUBLISH));
}

#[tokio::test(start_paused = true)]
async fn should_accept_old_publishes_while_credits_are_free() {
    // Arrange
    let ingress = Arc::new(ScriptedIngress::default());
    let (frames, _running) = connect(&ingress, 256).await;
    let received_at = Instant::now()
        .checked_sub(Duration::from_secs(6))
        .expect("host clock");

    // Act
    for _ in 0..CREDITS {
        let mut publish = frame(PUBLISH, 0, b"news");
        publish.received_at = received_at;
        send(&frames, publish).await;
    }
    let all = ingress
        .admits(PUBLISH, CREDITS, Duration::from_secs(1))
        .await;

    // Assert
    assert!(all, "{} publishes admitted", ingress.admitted(PUBLISH));
}

#[tokio::test(start_paused = true)]
async fn should_end_quietly_when_a_stale_frame_settles_during_a_credit_wait() {
    // Arrange
    let stale = IngressDecision::Close(format!("unknown session: {SESSION}"));
    let mut ingress = ScriptedIngress::holding_receipts(&[RESULT]);
    ingress.refusal.insert(RESULT, stale);
    let ingress = Arc::new(ingress);
    let (frames, running) = connect(&ingress, 256).await;
    for _ in 0..=CREDITS {
        send(&frames, frame(RESULT, 0, b"done")).await;
    }
    ingress
        .admits(RESULT, CREDITS, Duration::from_secs(1))
        .await;

    // Act
    ingress.receipt[&RESULT].add_permits(1);
    let result = running.await.expect("frame loop");

    // Assert
    assert_eq!(result, Ok(()));
}
