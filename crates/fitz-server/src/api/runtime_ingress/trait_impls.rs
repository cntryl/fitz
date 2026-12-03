use super::{
    debug, extract_auth_route_for_domain, obs, trace, Bytes, ChannelId, CloseReason,
    DomainDispatchPayload, Ingress, IngressDecision, RuntimeIngress, SessionEvent, SessionFrame,
};
use crate::session::SessionInfo;
use std::sync::atomic::Ordering;

struct ClosingSessionGuard<'a> {
    sessions: &'a dashmap::DashMap<u64, ()>,
    session_id: u64,
}

impl Drop for ClosingSessionGuard<'_> {
    fn drop(&mut self) {
        self.sessions.remove(&self.session_id);
    }
}

impl Default for RuntimeIngress {
    fn default() -> Self {
        Self::new(true) // Default: auth required
    }
}

#[async_trait::async_trait]
impl Ingress for RuntimeIngress {
    async fn on_open(&self, session: SessionInfo) -> Result<u64, String> {
        if !self.registry.accepting_sessions.load(Ordering::Acquire) {
            return Err("broker is shutting down".to_string());
        }

        if let Err(error) = self.cleanup.reserve(session.session_id) {
            let metric = match session.transport_kind {
                crate::session::TransportKind::Tcp => "fitz_admission_rejections_tcp_cleanup_total",
                crate::session::TransportKind::WebSocket => {
                    "fitz_admission_rejections_websocket_cleanup_total"
                }
            };
            crate::observability::counter_inc(metric);
            return Err(error);
        }

        let session_id = self.session_registry().open_session(session);
        if !self.registry.accepting_sessions.load(Ordering::Acquire) {
            self.on_close(
                session_id,
                CloseReason::ServerClose("broker is shutting down".to_string()),
            )
            .await;
            return Err("broker is shutting down".to_string());
        }

        Ok(session_id)
    }

    async fn on_frame(
        &self,
        session_id: u64,
        channel_id: ChannelId,
        msg_type: crate::protocol::message::MessageType,
        message_payload: Bytes,
        correlation: Option<std::num::NonZeroU64>,
    ) -> IngressDecision {
        self.on_frame_received_at(
            session_id,
            channel_id,
            msg_type,
            message_payload,
            crate::protocol::wire2::header::HeaderLabels::correlated(correlation),
            std::time::Instant::now(),
        )
        .await
    }

    fn reject_connect(&self, session_id: u64, reason: &str) -> IngressDecision {
        self.session_authenticator()
            .reject_malformed_connect(session_id, reason)
    }

    async fn on_frame_received_at(
        &self,
        session_id: u64,
        channel_id: ChannelId,
        msg_type: crate::protocol::message::MessageType,
        message_payload: Bytes,
        labels: crate::protocol::wire2::header::HeaderLabels,
        received_at: std::time::Instant,
    ) -> IngressDecision {
        // Keep the router's disconnect flag alive for the entire frame, even
        // while authentication or a bounded domain handoff is waiting.
        let _work_anchor = match self
            .registry
            .retain_session_work(session_id, self.cleanup.router.as_deref())
        {
            Ok(anchor) => anchor,
            Err(error) => return IngressDecision::Close(error),
        };
        let _ingress_latency =
            crate::observability::ScopedHistogramUs::new(obs::METRIC_INGRESS_FRAME_TOTAL_LATENCY);
        // Record frame received counter
        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            collector.counter_inc(obs::METRIC_FRAMES_RECEIVED);
        }

        let should_notify_handler = self.registry.event_handler.is_some();

        let authenticated = match self
            .session_authenticator()
            .authenticate_frame(
                session_id,
                channel_id,
                msg_type,
                &message_payload,
                should_notify_handler,
            )
            .await
        {
            Ok(authenticated) => authenticated,
            Err(decision) => return decision,
        };
        let route_family = authenticated.route_family;
        let notify_frame = authenticated.notify_frame;

        // First frame on the session, before any domain response can be queued
        // behind it on the single outbound channel, so the client always sees
        // HELLO ahead of any answer.
        if authenticated.session_established {
            if let Err(reason) = self
                .domain_frame_dispatcher()
                .announce_hello(session_id, authenticated.control_reply_family)
            {
                if msg_type == crate::protocol::message::MessageType::CONNECT {
                    return IngressDecision::Close(reason.to_string());
                }
            }
        }
        if let Some(service_name) = &authenticated.service_name {
            self.domain_frame_dispatcher()
                .apply_service_name(session_id, service_name);
        }
        if let Some(frame) = &notify_frame {
            debug!(
                session_id = session_id,
                "Ingress: auth completed, notifying frame handler"
            );
            if let Some(handler) = &self.registry.event_handler {
                handler(SessionEvent::Frame(frame.clone()));
            }
            // We've performed auth as a side-effect (anonymous or JWT on any frame)
            // and should continue processing the current message.
        }

        // CONNECT is fully answered by HELLO; it carries nothing for a domain.
        if msg_type == crate::protocol::message::MessageType::CONNECT {
            return IngressDecision::Accept;
        }

        let should_notify_handler_late = should_notify_handler && notify_frame.is_none();
        if should_notify_handler_late {
            if let Err(decision) = self
                .domain_frame_dispatcher()
                .dispatch_if_domain(
                    session_id,
                    channel_id,
                    route_family,
                    msg_type,
                    DomainDispatchPayload::Shared(&message_payload),
                    labels,
                    received_at,
                )
                .await
            {
                return decision;
            }

            if let Some(handler) = &self.registry.event_handler {
                handler(SessionEvent::Frame(SessionFrame {
                    session_id,
                    channel_id,
                    payload: message_payload,
                }));
            }
        } else if let Err(decision) = self
            .domain_frame_dispatcher()
            .dispatch_if_domain(
                session_id,
                channel_id,
                route_family,
                msg_type,
                DomainDispatchPayload::Owned(message_payload),
                labels,
                received_at,
            )
            .await
        {
            return decision;
        }

        trace!(
            session_id = session_id,
            msg_type = msg_type.as_u16(),
            "Ingress: returning Accept"
        );
        IngressDecision::Accept
    }

    fn get_session_info(&self, session_id: u64) -> Option<SessionInfo> {
        self.get_session(session_id)
    }

    fn get_route_family(&self, session_id: u64) -> Option<crate::runtime::routing::RouteFamily> {
        self.session_registry().route_family(session_id)
    }

    fn record_frame_received(&self, session_id: u64) {
        self.session_registry().record_frame_received(session_id);
    }

    fn record_frame_sent(&self, session_id: u64) {
        self.session_registry().record_frame_sent(session_id);
    }

    async fn on_close(&self, session_id: u64, reason: CloseReason) {
        if self
            .registry
            .closing_sessions
            .insert(session_id, ())
            .is_some()
        {
            return;
        }
        let _closing_guard = ClosingSessionGuard {
            sessions: &self.registry.closing_sessions,
            session_id,
        };
        if self.session_registry().session(session_id).is_none() {
            return;
        }

        // Record session closed counter
        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            collector.counter_inc(obs::METRIC_SESSIONS_CLOSED);
        }

        debug!(session_id = session_id, reason = %reason, "Ingress: session closing");

        let route_family = self
            .session_registry()
            .finalize_close(session_id)
            .map(|session| session.route_family);
        if let (Some(router), Some(family)) = (&self.cleanup.router, route_family) {
            router.invalidate_session_work(family, session_id);
        }
        self.session_cleanup_coordinator()
            .cleanup_on_close(session_id, route_family)
            .await;

        self.domain_frame_dispatcher()
            .forget_session_announcement(session_id);

        // Notify handler if present
        if let Some(handler) = &self.registry.event_handler {
            handler(SessionEvent::Close(session_id, reason));
        }
    }
}

impl RuntimeIngress {
    /// Try to derive a precise Route from the frame payload for authorization
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::unused_self)]
    pub(super) fn derive_route_for_frame(
        &self,
        _session_info: &SessionInfo,
        msg_type: crate::protocol::message::MessageType,
        payload: &Bytes,
    ) -> Result<Option<crate::runtime::routing::Route>, String> {
        let Some(spec) =
            RuntimeIngress::domain_dispatch_for_msg_type(msg_type).map_err(str::to_string)?
        else {
            return Ok(None);
        };

        extract_auth_route_for_domain(spec.domain, msg_type.as_u16(), payload.as_ref())
            .map(|route| route.map(|route| crate::runtime::routing::Route::new(route.as_ref())))
    }
}
