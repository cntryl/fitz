mod connection;
mod domain_deliveries;
mod frame_loop;
mod rejection;
pub(crate) use connection::MAX_IN_FLIGHT;

use crate::api::buffer_budget::Full;
use crate::observability as obs;
use crate::protocol::frame_context::FrameContext;
use crate::runtime::envelope::Envelope;
use crate::runtime::router::DeliveryError;
use crate::runtime::router::MailboxSink;
use crate::runtime::EncodedClientFrame;

use bytes::Bytes;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, trace, warn};

/// `MailboxSink` that forwards domain responses to a session's outbound channel
pub struct SessionOutboundSink {
    pub(crate) connection: connection::ConnectionState,
    tx: mpsc::Sender<Bytes>,
    close_signal: Option<tokio::sync::watch::Sender<Option<&'static str>>>,
    frame_loop: frame_loop::FrameLoopClock,
    /// The largest message, header included, this sink will frame: the same
    /// limit HELLO advertised to the client.
    max_message_bytes: usize,
    buffer_budget: super::buffer_budget::BufferBudget,
}

impl SessionOutboundSink {
    #[must_use]
    pub fn new(tx: mpsc::Sender<Bytes>) -> Self {
        Self {
            connection: connection::ConnectionState::default(),
            tx,
            close_signal: None,
            frame_loop: frame_loop::FrameLoopClock::default(),
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            buffer_budget: super::buffer_budget::BufferBudget::default(),
        }
    }

    /// Bound framed messages by the configured, advertised limit.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.max_message_bytes = max_message_bytes;
        self
    }

    pub(crate) fn with_buffer_budget(mut self, budget: super::buffer_budget::BufferBudget) -> Self {
        self.buffer_budget = budget;
        self
    }

    /// The session authenticated, so its frames now count in its family.
    pub(crate) fn join_family(&self, family: crate::runtime::routing::RouteFamily) {
        self.buffer_budget.join_family(family.id());
    }

    /// Takes an in-flight slot for a request that gets a reply, or says whose limit
    /// keeps the session from starting it now: its own, if too many requests are in
    /// flight, or the shared one, if it has unread replies and there is no room.
    pub(crate) fn admit(&self, message: &crate::protocol::mux::ChannelMessage) -> Result<(), Full> {
        if !self.buffer_budget.has_room_for_replies()
            && connection::ConnectionState::starts_work(message)
        {
            return Err(Full::Shared);
        }
        if !self.connection.admit(message) {
            return Err(Full::Session);
        }
        Ok(())
    }

    /// Counts a frame as waiting for this session's frame loop from now on.
    pub(crate) fn admitted(&self, arrival: Instant) {
        self.frame_loop.admitted(arrival);
    }

    pub(crate) fn frame_arrived(&self, received_at: Instant) {
        self.frame_loop.frame_arrived(received_at);
    }

    /// Takes back the last [`Self::frame_arrived`]: the loop never gets it.
    pub(crate) fn last_frame_refused(&self) {
        self.frame_loop.last_frame_refused();
    }

    /// Marks this session's frame loop busy with the oldest waiting frame until
    /// the returned guard drops. That frame is then finished.
    pub(crate) fn begin_frame(&self) -> frame_loop::FrameLoopBusy<'_> {
        self.frame_loop.begin_frame(Instant::now())
    }

    /// Marks this session busy until the returned guard drops: its connection reads
    /// nothing while a frame waits for room.
    pub(crate) fn wait_for_room(&self) -> frame_loop::WaitingForRoom<'_> {
        self.frame_loop.wait_for_room(Instant::now())
    }
}

impl SessionOutboundSink {
    /// Creates a sink with a bounded control signal independent of outbound data.
    #[must_use]
    pub fn with_close_signal(
        tx: mpsc::Sender<Bytes>,
    ) -> (Self, tokio::sync::watch::Receiver<Option<&'static str>>) {
        let (close_signal, receiver) = tokio::sync::watch::channel(None);
        (
            Self {
                connection: connection::ConnectionState::default(),
                tx,
                close_signal: Some(close_signal),
                frame_loop: frame_loop::FrameLoopClock::default(),
                max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
                buffer_budget: super::buffer_budget::BufferBudget::default(),
            },
            receiver,
        )
    }
}

impl MailboxSink for SessionOutboundSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let _deliver_latency =
            crate::observability::ScopedHistogramUs::new(obs::METRIC_OUTBOUND_DELIVER_LATENCY);
        if let Some(request) = envelope.payload::<crate::runtime::SessionCloseRequest>() {
            let signal = self
                .close_signal
                .as_ref()
                .ok_or(DeliveryError::UnsupportedPayload)?;
            if signal.is_closed() {
                return Err(DeliveryError::ActorStopped);
            }
            // Preserve the first cause and coalesce duplicate close requests.
            signal.send_if_modified(|reason| {
                if reason.is_some() {
                    return false;
                }
                *reason = Some(request.reason);
                true
            });
            return Ok(());
        }
        if let Some(ctx) = envelope.payload::<FrameContext>() {
            return self.deliver_frame_context(ctx);
        }

        if let Some(frame) = envelope.payload::<EncodedClientFrame>() {
            return self.deliver_encoded_client_frame(frame);
        }

        if let Some(response) = envelope.payload::<crate::domains::rpc::RpcClientResponse>() {
            return self.deliver_rpc_client_response(response);
        }

        if let Some(delivery) =
            envelope.payload::<crate::domains::rpc::protocol::RpcLifecycleControlDelivery>()
        {
            return self.send_encoded_frame(delivery.session_id, &delivery.frame);
        }

        if let Some(delivery) = envelope.payload::<crate::domains::rpc::RpcWorkerRequestDelivery>()
        {
            return self.deliver_rpc_worker_request(delivery);
        }

        if let Some(forwarded) =
            envelope.payload::<crate::domains::rpc::RpcClientForwardedResponse>()
        {
            return self.deliver_rpc_forwarded_response(forwarded, envelope.reply_room());
        }

        if let Some(response) = envelope.payload::<crate::domains::kv::KvClientResponse>() {
            return self.deliver_kv_client_response(response);
        }

        if let Some(notification) = envelope.payload::<crate::domains::kv::KvClientNotification>() {
            return self.deliver_kv_notification(notification);
        }

        if let Some(response) = envelope.payload::<crate::domains::lease::LeaseClientResponse>() {
            return self.deliver_lease_client_response(response);
        }

        if let Some(notification) =
            envelope.payload::<crate::domains::lease::LeaseClientNotification>()
        {
            return self.deliver_lease_notification(notification);
        }

        if let Some(response) = envelope.payload::<crate::domains::notice::NoticeClientResponse>() {
            return self.deliver_notice_client_response(response);
        }

        if let Some(notification) =
            envelope.payload::<crate::domains::notice::NoticeClientNotification>()
        {
            return self.deliver_notice_notification(notification);
        }

        if let Some(response) =
            envelope.payload::<crate::domains::schedule::ScheduleClientResponse>()
        {
            return self.deliver_schedule_client_response(response);
        }

        if let Some(notification) =
            envelope.payload::<crate::domains::schedule::ScheduleClientNotification>()
        {
            return self.deliver_schedule_notification(notification);
        }

        if let Some(response) = envelope.payload::<crate::domains::stream::StreamClientResponse>() {
            return self.deliver_stream_client_response(response);
        }

        if let Some(notification) =
            envelope.payload::<crate::domains::stream::StreamClientNotification>()
        {
            return self.deliver_stream_notification(notification);
        }

        if let Some(response) = envelope.payload::<crate::domains::queue::QueueClientResponse>() {
            return self.deliver_queue_client_response(response);
        }

        if let Some(notification) =
            envelope.payload::<crate::domains::queue::QueueClientNotification>()
        {
            return self.deliver_queue_notification(notification);
        }

        warn!(
            destination = ?envelope.destination(),
            "Outbound sink: envelope payload cannot be encoded for transport"
        );
        Err(DeliveryError::UnsupportedPayload)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        // Session transport has one lane; choose ordinary delivery explicitly.
        self.deliver(envelope)
    }

    fn frame_loop_busy_time(&self, now: Instant) -> Option<Duration> {
        Some(self.frame_loop.busy_time(now))
    }

    fn unfinished_frames_since(&self) -> Option<Instant> {
        self.frame_loop.unfinished_since()
    }
}

impl SessionOutboundSink {
    pub(super) fn elapsed_micros_u64(start: Instant) -> u64 {
        u64::try_from(start.elapsed().as_micros().min(u128::from(u64::MAX))).unwrap_or(u64::MAX)
    }

    pub(super) fn encode_latency_start() -> Option<Instant> {
        obs::hot_path_metrics_enabled().then(Instant::now)
    }

    pub(super) fn observe_encode_latency(start: Option<Instant>) {
        if let Some(start) = start {
            crate::observability::hot_path_histogram_observe_us(
                obs::METRIC_OUTBOUND_ENCODE_LATENCY,
                Self::elapsed_micros_u64(start),
            );
        }
    }

    fn deliver_frame_context(&self, ctx: &FrameContext) -> Result<(), DeliveryError> {
        debug!(
            session_id = ctx.session_id,
            msg_type = ctx.msg_type.as_u16(),
            payload_len = ctx.payload.len(),
            "Outbound sink: encoding message response for session"
        );
        let encode_start = Self::encode_latency_start();
        let flags = if ctx.correlation.is_some() && ctx.response_final {
            crate::protocol::wire2::header::HeaderFlags::response_final()
        } else {
            crate::protocol::wire2::header::HeaderFlags::none()
        };
        let bytes = self.encode_frame_with_flags(
            ctx.msg_type.as_u16(),
            ctx.correlation,
            flags,
            &ctx.payload,
        )?;
        Self::observe_encode_latency(encode_start);
        self.send_encoded_frame(ctx.session_id, &bytes)
    }

    fn deliver_encoded_client_frame(
        &self,
        frame: &EncodedClientFrame,
    ) -> Result<(), DeliveryError> {
        debug!(
            session_id = frame.meta.session_id,
            msg_type = frame.meta.message_type,
            payload_len = frame.payload.len(),
            channel = ?frame.meta.channel,
            "Outbound sink: encoding runtime client frame"
        );
        let encode_start = Self::encode_latency_start();
        let mut flags = if frame.meta.correlation.is_some() && frame.meta.response_final {
            crate::protocol::wire2::header::HeaderFlags::response_final()
        } else {
            crate::protocol::wire2::header::HeaderFlags::none()
        };
        if frame.meta.extensions_present {
            flags = flags.with_extensions_present();
        }
        let bytes = self.encode_frame_with_flags(
            frame.meta.message_type,
            frame.meta.correlation,
            flags,
            &frame.payload,
        )?;
        Self::observe_encode_latency(encode_start);
        self.send_encoded_frame(frame.meta.session_id, &bytes)
    }

    // Every `deliver_*` caller of this reaches `SessionOutboundSink::deliver`
    // synchronously from whatever domain actor thread produced the response -
    // that thread is shared by every session routed to the same actor/key.
    // A budget that can sleep (previously up to ~177ms across 100 attempts)
    // lets one session's saturated outbound channel stall every other
    // session queued behind it on that actor. Use the same yield-only budget
    // already required for the Queue ready-notification path below, for the
    // same reason: give up in microseconds rather than block the actor.
    pub(super) fn send_encoded_frame(
        &self,
        session_id: u64,
        bytes: &Bytes,
    ) -> Result<(), DeliveryError> {
        self.send_encoded_frame_with_budget(session_id, bytes, OUTBOUND_BEST_EFFORT_RETRIES)
    }

    /// Frame one message with its header and send it.
    pub(super) fn send_message(
        &self,
        session_id: u64,
        msg_type: u16,
        correlation: Option<std::num::NonZeroU64>,
        payload: &[u8],
    ) -> Result<(), DeliveryError> {
        let bytes = self.encode_frame(msg_type, correlation, payload)?;
        self.send_encoded_frame(session_id, &bytes)
    }

    fn encode_frame(
        &self,
        msg_type: u16,
        correlation: Option<std::num::NonZeroU64>,
        payload: &[u8],
    ) -> Result<Bytes, DeliveryError> {
        let flags = if correlation.is_some() {
            crate::protocol::wire2::header::HeaderFlags::response_final()
        } else {
            crate::protocol::wire2::header::HeaderFlags::none()
        };
        self.encode_frame_with_flags(msg_type, correlation, flags, payload)
    }

    pub(super) fn encode_frame_with_flags(
        &self,
        msg_type: u16,
        correlation: Option<std::num::NonZeroU64>,
        flags: crate::protocol::wire2::header::HeaderFlags,
        payload: &[u8],
    ) -> Result<Bytes, DeliveryError> {
        encode_message_frame_with_flags(
            msg_type,
            correlation,
            flags,
            payload,
            self.max_message_bytes,
        )
        .inspect_err(|_| {
            if required_message(msg_type) {
                self.signal_delivery_failure();
            }
        })
    }

    /// Answer a rejected frame that never acquired an admission slot.
    pub(super) fn send_unadmitted_response(
        &self,
        session_id: u64,
        msg_type: u16,
        correlation: Option<std::num::NonZeroU64>,
        payload: &[u8],
    ) -> Result<(), DeliveryError> {
        let bytes = encode_message_frame(msg_type, correlation, payload, self.max_message_bytes)?;
        self.queue_frame(
            session_id,
            &bytes,
            OUTBOUND_BEST_EFFORT_RETRIES,
            false,
            None,
        )
    }

    /// Wait for room as briefly as [`Self::send_message`] does, but before the
    /// message costs an encoding. For a sender that offers it again when this
    /// fails, and counts what is lost.
    pub(super) fn expect_room(&self) -> Result<(), DeliveryError> {
        for _ in 0..OUTBOUND_BEST_EFFORT_RETRIES {
            if self.tx.capacity() > 0 || self.tx.is_closed() {
                return Ok(());
            }
            crate::observability::hot_path_counter_inc(obs::METRIC_OUTBOUND_BACKPRESSURE);
            std::thread::yield_now();
        }
        let capacity = self.tx.max_capacity();
        Err(DeliveryError::MailboxFull {
            capacity,
            current_len: capacity,
        })
    }

    pub(super) fn send_encoded_frame_with_budget(
        &self,
        session_id: u64,
        bytes: &Bytes,
        max_retries: usize,
    ) -> Result<(), DeliveryError> {
        self.send_required_frame(session_id, bytes, max_retries, None)
    }

    fn send_required_frame(
        &self,
        session_id: u64,
        bytes: &Bytes,
        max_retries: usize,
        room: Option<&super::buffer_budget::ReplyRoom>,
    ) -> Result<(), DeliveryError> {
        let result = self.queue_frame(session_id, bytes, max_retries, true, room);
        if result.is_err() && required_delivery(bytes) {
            self.signal_delivery_failure();
        }
        result
    }

    fn signal_delivery_failure(&self) {
        if let Some(signal) = &self.close_signal {
            signal.send_if_modified(|reason| {
                if reason.is_some() {
                    return false;
                }
                *reason =
                    Some("required response could not be delivered; in-flight outcomes unknown");
                true
            });
        }
    }

    fn queue_frame(
        &self,
        session_id: u64,
        bytes: &Bytes,
        max_retries: usize,
        completes_request: bool,
        room: Option<&super::buffer_budget::ReplyRoom>,
    ) -> Result<(), DeliveryError> {
        let metrics_enabled = obs::hot_path_metrics_enabled();
        let taken = match room {
            Some(room) => self.buffer_budget.forwarded(bytes.clone(), room),
            None => self
                .buffer_budget
                .outgoing(bytes.clone(), required_delivery),
        };
        let bytes = taken.map_err(|full| {
            warn!(session_id, ?full, "Outbound byte admission refused frame");
            DeliveryError::MailboxFull {
                capacity: self.tx.max_capacity(),
                current_len: self.tx.max_capacity() - self.tx.capacity(),
            }
        })?;

        trace!(
            session_id = session_id,
            encoded_len = bytes.len(),
            "Outbound sink: sending message frame to transport channel"
        );

        let mut attempt = 0;
        loop {
            let send_start = metrics_enabled.then(Instant::now);
            let send_result = self.tx.try_send(bytes.clone());
            if let Some(send_start) = send_start {
                crate::observability::hot_path_histogram_observe_us(
                    obs::METRIC_OUTBOUND_SEND_LATENCY,
                    Self::elapsed_micros_u64(send_start),
                );
            }

            match send_result {
                Ok(()) => {
                    if completes_request {
                        self.connection.sent(&bytes);
                    }
                    if metrics_enabled {
                        crate::observability::hot_path_counter_inc(obs::METRIC_FRAMES_SENT);
                    }
                    debug!(
                        session_id = session_id,
                        "Outbound sink: frame sent to transport successfully"
                    );
                    return Ok(());
                }
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    let capacity = self.tx.max_capacity();
                    if metrics_enabled {
                        crate::observability::hot_path_counter_inc(
                            obs::METRIC_OUTBOUND_BACKPRESSURE,
                        );
                    }
                    attempt += 1;
                    if attempt >= max_retries {
                        warn!(
                            session_id = session_id,
                            capacity = capacity,
                            attempts = attempt,
                            "Outbound sink: transport channel full"
                        );
                        return Err(DeliveryError::MailboxFull {
                            capacity,
                            current_len: capacity,
                        });
                    }
                    // A best-effort budget never leaves the yield-only range,
                    // so it can never reach the sleeping tail of the backoff.
                    match outbound_retry_backoff(attempt) {
                        Some(delay) => std::thread::sleep(delay),
                        None => std::thread::yield_now(),
                    }
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    warn!(
                        session_id = session_id,
                        "Outbound sink: transport channel closed"
                    );
                    return Err(DeliveryError::ActorStopped);
                }
            }
        }
    }
}

/// A call on its way to a worker. Callers send this type too, but the broker
/// answers them with a 303.
pub(super) const RPC_CALL_DELIVERY: u16 = 302;

/// Live domain notifications may be lost. A call that a worker does not take stays
/// with the RPC domain, which lets it wait or answers its caller. Replies, other
/// RPC traffic and handshake/control messages must either reach the queue or end
/// the session.
fn required_delivery(frame: &[u8]) -> bool {
    let Ok(header) = crate::protocol::wire3::header::MessageHeader::decode_wire3(frame) else {
        return true;
    };
    required_message(header.message_type)
}

fn required_message(message_type: u16) -> bool {
    use crate::protocol::manifest::{ManifestDecoder, ManifestDirection};
    message_type != RPC_CALL_DELIVERY
        && !crate::protocol::manifest::entry(crate::protocol::message::MessageType::new(
            message_type,
        ))
        .is_some_and(|entry| {
            entry.direction == ManifestDirection::ServerToClient
                && !matches!(
                    entry.decoder,
                    ManifestDecoder::Control | ManifestDecoder::Rpc
                )
        })
}

/// Sample size used only to exercise `outbound_retry_backoff`'s general
/// escalation shape in tests; no live caller requests this many attempts
/// since every `deliver_*` path now uses the yield-only best-effort budget.
#[cfg(test)]
const MAX_OUTBOUND_SEND_RETRIES: usize = 100;
/// Attempts for a best-effort delivery made synchronously from a domain
/// actor thread with its own reply deadline (e.g. Queue ready-notifications).
/// Bounded to the yield-only range so this can never sleep - see
/// `outbound_retry_backoff`.
pub(super) const OUTBOUND_BEST_EFFORT_RETRIES: usize = OUTBOUND_YIELD_ATTEMPTS;
/// Attempts served by a cheap yield before real waiting begins.
const OUTBOUND_YIELD_ATTEMPTS: usize = 8;
/// Ceiling on any single wait between send attempts.
const OUTBOUND_MAX_RETRY_BACKOFF: Duration = Duration::from_millis(2);

/// How long to wait before outbound send attempt `attempt`.
///
/// `None` means yield instead of sleeping. The first few attempts stay on a
/// yield because a transport channel that is momentarily full usually drains
/// within a scheduling quantum. Past that, spinning is not waiting: a hundred
/// `yield_now` calls elapse in microseconds, so a frame would be abandoned
/// before a briefly-saturated consumer could possibly catch up. The remaining
/// attempts escalate to a bounded sleep so a real burst gets real time.
fn outbound_retry_backoff(attempt: usize) -> Option<Duration> {
    if attempt < OUTBOUND_YIELD_ATTEMPTS {
        return None;
    }
    let step = attempt - OUTBOUND_YIELD_ATTEMPTS;
    let micros = 100_u64.saturating_mul(1_u64 << step.min(5));
    Some(Duration::from_micros(micros).min(OUTBOUND_MAX_RETRY_BACKOFF))
}

/// The limit a sink frames against until configuration sets one.
pub(super) const DEFAULT_MAX_MESSAGE_BYTES: usize =
    crate::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize;

/// Frame one message: the 15-byte header, then exactly `payload`, bounded by
/// `max_message_bytes` with the header counted.
pub(super) fn encode_message_frame(
    msg_type: u16,
    correlation: Option<std::num::NonZeroU64>,
    payload: &[u8],
    max_message_bytes: usize,
) -> Result<Bytes, DeliveryError> {
    let flags = if correlation.is_some() {
        crate::protocol::wire2::header::HeaderFlags::response_final()
    } else {
        crate::protocol::wire2::header::HeaderFlags::none()
    };
    encode_message_frame_with_flags(msg_type, correlation, flags, payload, max_message_bytes)
}

pub(super) fn encode_message_frame_with_flags(
    msg_type: u16,
    correlation: Option<std::num::NonZeroU64>,
    flags: crate::protocol::wire2::header::HeaderFlags,
    payload: &[u8],
    max_message_bytes: usize,
) -> Result<Bytes, DeliveryError> {
    let max_payload = max_message_bytes.saturating_sub(crate::protocol::wire2::header::HEADER_LEN);
    if payload.len() > max_payload {
        return Err(DeliveryError::InvalidPayload {
            len: payload.len(),
            max: max_payload,
        });
    }
    Ok(Bytes::from(crate::protocol::wire2::header::encode_message(
        msg_type,
        flags,
        correlation,
        payload,
    )))
}

#[cfg(test)]
mod close_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::frame::ChannelId;
    use crate::protocol::frame_context::FrameContext;
    use crate::protocol::message::MessageType;
    use crate::runtime::routing::{Route, RouteAddress, RouteFamily};

    fn test_envelope(payload: Bytes) -> Envelope {
        Envelope::new(
            RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/1")),
            FrameContext::new(
                1,
                ChannelId::Control,
                MessageType::new(101),
                payload,
                RouteFamily::new(1),
            ),
        )
    }

    #[tokio::test]
    async fn should_deliver_encoded_frame_given_available_outbound_capacity() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(1);
        let sink = SessionOutboundSink::new(tx);

        // Act
        let result = sink.deliver(test_envelope(Bytes::from_static(b"ok")));
        let frame = rx.recv().await.expect("encoded frame");

        // Assert
        assert_eq!(result, Ok(()));
        assert_eq!(
            frame.as_ref(),
            &[0, 101, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, b'o', b'k']
        );
    }

    #[tokio::test]
    async fn should_encode_the_extension_flag_for_extended_client_frames() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(1);
        let sink = SessionOutboundSink::new(tx);
        let client_frame = EncodedClientFrame::new(
            crate::runtime::ClientFrameMeta::new(
                1,
                crate::runtime::ClientChannel::Control,
                crate::protocol::wire3::control::HELLO,
                RouteFamily::new(1),
            )
            .with_extensions_present(true),
            Bytes::from_static(&[0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0]),
        );
        let envelope = Envelope::new(
            RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/1")),
            client_frame,
        );

        // Act
        let result = sink.deliver(envelope);
        let frame = rx.recv().await.expect("encoded Wire 3 frame");

        // Assert
        assert_eq!(result, Ok(()));
        let (header, _) =
            crate::protocol::wire3::header::decode_message(&frame, u32::MAX).expect("Wire 3 frame");
        assert_eq!(header.message_type, crate::protocol::wire3::control::HELLO);
        assert!(header.flags.is_extensions_present());
    }

    #[test]
    fn should_not_report_unsupported_outbound_payload_as_stopped_actor() {
        // Arrange
        let (tx, _rx) = mpsc::channel(1);
        let sink = SessionOutboundSink::new(tx);
        let envelope = Envelope::new(
            RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/1")),
            42_u64,
        );

        // Act
        let result = sink.deliver(envelope);

        // Assert
        assert_eq!(result, Err(DeliveryError::UnsupportedPayload));
    }

    #[tokio::test]
    async fn should_bound_saturated_queue_watcher_delivery_without_sleeping() {
        // Arrange
        // Queue delivers ready-notifications to every watcher SERIALLY, on the
        // actor thread, before it replies to the client whose SEND just
        // committed - see `mailbox_sink_impl.rs`'s notify loop ahead of
        // `route_queue_response`. The default retry budget blocks up to ~177ms
        // per saturated consumer (8 yields then escalating sleeps to 100
        // attempts); six saturated watchers alone would exceed
        // QUEUE_ACTOR_REPLY_TIMEOUT (1s) even though the write already
        // succeeded. A best-effort notification must give up fast instead.
        let (tx, _rx) = mpsc::channel(1);
        // Fill the channel so every attempt is met with Full. `_rx` is kept
        // alive (never read) so the channel stays Full rather than Closed.
        tx.try_send(Bytes::from_static(b"occupied"))
            .expect("prime the channel to capacity");
        let sink = SessionOutboundSink::new(tx);
        let notification = crate::domains::queue::QueueClientNotification::new(
            1,
            RouteFamily::new(1),
            7,
            Route::new("queue://acme/jobs/watched"),
            crate::domains::queue::QueueNotification {
                ready_messages: 1,
                delayed_messages: 0,
                inflight_messages: 0,
            },
        );

        // Act
        let result = sink.deliver(Envelope::new(
            RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/1")),
            notification,
        ));
        let retry_schedule = (1..OUTBOUND_BEST_EFFORT_RETRIES)
            .map(outbound_retry_backoff)
            .collect::<Vec<_>>();

        // Assert
        assert!(result.is_err(), "a permanently full channel must fail");
        assert!(
            retry_schedule.iter().all(Option::is_none),
            "best-effort delivery must never enter the sleeping backoff path: {retry_schedule:?}"
        );
    }

    #[tokio::test]
    async fn should_return_backpressure_given_full_outbound_channel() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(Bytes::from_static(b"occupied")).unwrap();
        let sink = SessionOutboundSink::new(tx);

        // Act
        let result = sink.deliver(test_envelope(Bytes::from_static(b"ok")));
        let occupied = rx.recv().await.expect("occupied frame");

        // Assert
        assert_eq!(
            result,
            Err(DeliveryError::MailboxFull {
                capacity: 1,
                current_len: 1,
            })
        );
        assert_eq!(occupied, Bytes::from_static(b"occupied"));
    }

    #[tokio::test]
    async fn should_retry_outbound_send_when_channel_is_briefly_full() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(Bytes::from_static(b"occupied")).unwrap();

        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("create runtime");
            let occupied = rt.block_on(async { rx.recv().await.expect("drained occupied frame") });
            ready_tx.send(()).expect("signal ready");
            release_rx.recv().expect("wait for release");
            occupied
        });

        let sink = SessionOutboundSink::new(tx);
        ready_rx
            .recv()
            .expect("wait until receiver drained occupied frame");

        // Act
        let result = sink.deliver(test_envelope(Bytes::from_static(b"ok")));
        release_tx.send(()).expect("release receiver thread");

        // Assert
        assert_eq!(result, Ok(()));
        let occupied = handle.join().expect("thread joined");
        assert_eq!(occupied, Bytes::from_static(b"occupied"));
    }

    #[test]
    fn should_wait_meaningfully_before_giving_up_on_a_full_outbound_channel() {
        // Arrange
        // Spinning on `yield_now` for every attempt takes microseconds, so a
        // frame is abandoned long before a briefly-saturated consumer has any
        // chance to drain. The schedule must yield for the first few attempts
        // (the genuinely transient case) and then wait in escalating steps.
        let schedule = (0..MAX_OUTBOUND_SEND_RETRIES)
            .map(outbound_retry_backoff)
            .collect::<Vec<_>>();

        // Act
        let total_wait: Duration = schedule.iter().flatten().copied().sum();
        let yielded_attempts = schedule.iter().filter(|delay| delay.is_none()).count();

        // Assert
        assert!(
            yielded_attempts >= 4,
            "the first attempts should stay on a cheap yield, got {yielded_attempts}"
        );
        assert!(
            total_wait >= Duration::from_millis(50),
            "a frame must not be dropped after only {total_wait:?} of waiting"
        );
        assert!(
            total_wait <= Duration::from_millis(500),
            "the wait must stay bounded, got {total_wait:?}"
        );
        assert!(
            schedule.windows(2).all(|pair| {
                pair[0].unwrap_or(Duration::ZERO) <= pair[1].unwrap_or(Duration::ZERO)
            }),
            "the backoff must be monotonically non-decreasing"
        );
    }

    #[test]
    fn should_reject_an_oversized_message_instead_of_panicking() {
        // Arrange
        let payload = vec![0x5a; DEFAULT_MAX_MESSAGE_BYTES + 1];

        // Act
        let result = encode_message_frame(701, None, &payload, DEFAULT_MAX_MESSAGE_BYTES);

        // Assert
        let Err(error) = result else {
            panic!("oversized payload must not be framed");
        };
        assert!(
            matches!(error, DeliveryError::InvalidPayload { .. }),
            "unexpected error: {error:?}"
        );
    }

    #[tokio::test]
    async fn should_put_the_correlation_in_the_message_header() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(4);
        let sink = SessionOutboundSink::new(tx);

        // Act
        sink.send_message(1, 101, std::num::NonZeroU64::new(7), b"body")
            .expect("send");

        // Assert
        let sent = rx.try_recv().expect("frame sent");
        assert_eq!(
            sent.as_ref(),
            &[0, 101, 2, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 4, b'b', b'o', b'd', b'y']
        );
    }

    #[tokio::test]
    async fn should_send_a_zero_correlation_for_an_unsolicited_message() {
        // Arrange
        let (tx, mut rx) = mpsc::channel(4);
        let sink = SessionOutboundSink::new(tx);

        // Act
        sink.send_message(1, 101, None, b"body").expect("send");

        // Assert
        let sent = rx.try_recv().expect("frame sent");
        assert_eq!(&sent[3..11], &[0; 8]);
        assert_eq!(&sent[15..], b"body");
    }
}
