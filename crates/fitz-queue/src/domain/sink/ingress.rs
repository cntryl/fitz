//! Envelope intake: cleanup/request extraction, frame parsing, and operation
//! dispatch entry point.

use super::model::{QueueFamilyState, ReserveRequest, ReserveSelector};
use crate::domain::{QueueClientFrame, QueueClientRequest};
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::SessionScoped as _;
use fitz_core::runtime::{DeliveryError, Envelope};
use std::time::{Duration, Instant};

/// A request with its frame, and when it started.
pub(super) type AcceptedRequest = (
    fitz_core::runtime::ClientFrameMeta,
    Option<Instant>,
    QueueClientFrame,
);

impl QueueFamilyState {
    pub(super) fn deliver_envelope(&mut self, envelope: &Envelope) -> Result<(), DeliveryError> {
        let _operation = envelope.enter_operation();
        let Some((meta, request_started, parsed_frame)) = self.accept_request(envelope)? else {
            return Ok(());
        };

        match parsed_frame {
            QueueClientFrame::Sub(sub_msg) => {
                self.handle_subscription_frame(envelope, meta, request_started, sub_msg);
            }
            QueueClientFrame::Op(queue_msg) => {
                self.handle_actor_operation_frame(envelope, meta, request_started, queue_msg);
            }
        }
        // After the reply, so that a waiting worker does not delay it.
        self.settle_arrivals(Instant::now());
        self.unload_surplus_empty_actors();
        Ok(())
    }

    /// Returns the request that is left to run, if there is one. A request
    /// that is refused here has its answer.
    pub(super) fn accept_request(
        &mut self,
        envelope: &Envelope,
    ) -> Result<Option<AcceptedRequest>, DeliveryError> {
        if self.handle_cleanup_envelope(envelope) {
            return Ok(None);
        }
        self.ensure_active()?;
        Self::log_delivery(envelope);

        let Some(request) = Self::extract_request(envelope)? else {
            return Ok(None);
        };
        let meta = request.meta;
        let route_family = *envelope.destination().family();
        let request_started = self.record_request_start();

        #[cfg(feature = "benchkit")]
        if let Some(queued_at) = envelope.queued_at() {
            use crate::domain::actor::ack_timing::{observe, Phase};
            match &request.frame {
                Ok(QueueClientFrame::Op(crate::domain::protocol::QueueMessage::Ack { .. })) => {
                    observe(Phase::AckDispatchWaiting, queued_at.elapsed());
                }
                Ok(QueueClientFrame::Op(crate::domain::protocol::QueueMessage::Receive {
                    ..
                })) => observe(Phase::ReserveDispatchWaiting, queued_at.elapsed()),
                _ => {}
            }
        }

        if meta.route_family != route_family
            || envelope
                .source()
                .is_some_and(|source| *source.family() != meta.route_family)
        {
            let response = crate::domain::QueueResponse::BadRequest {
                reason: "route family mismatch".to_string(),
            };
            let response_meta = envelope.source().map_or(meta, |source| {
                let mut response_meta = meta;
                response_meta.route_family = *source.family();
                response_meta
            });
            self.route_queue_response(envelope, response_meta, &response);
            if let (Some(metrics), Some(started_at)) = (self.metrics.as_ref(), request_started) {
                metrics.record_failure(started_at);
            }
            return Ok(None);
        }

        // This request was already queued (on the normal lane) before this
        // session's disconnect cleanup ran (on the high-priority/control-plane
        // lane) and jumped ahead of it. Reject rather than silently
        // recreating a subscription or pending reserve for a session that is
        // already gone and will never be cleaned up again.
        if self.is_cleaned_up_request(meta.session_id, envelope) {
            let response = crate::domain::QueueResponse::BadRequest {
                reason: "session already closed".to_string(),
            };
            self.route_queue_response(envelope, meta, &response);
            if let (Some(metrics), Some(started_at)) = (self.metrics.as_ref(), request_started) {
                metrics.record_failure(started_at);
            }
            return Ok(None);
        }

        let Some(parsed_frame) =
            self.parse_request_frame(envelope, meta, request.frame, request_started)
        else {
            return Ok(None);
        };

        self.maybe_sweep_idle_actors();

        Ok(Some((meta, request_started, parsed_frame)))
    }

    fn ensure_active(&mut self) -> Result<(), DeliveryError> {
        fitz_core::runtime::ingress_support::ensure_actor_active(&self.active)
    }

    fn log_delivery(envelope: &Envelope) {
        fitz_core::runtime::ingress_support::log_envelope_received(
            "queue",
            "Queue domain sink: received envelope",
            envelope,
        );
    }

    fn extract_request(envelope: &Envelope) -> Result<Option<QueueClientRequest>, DeliveryError> {
        if let Some(request) = Self::request_from_envelope(envelope) {
            return Ok(Some(request));
        }

        tracing::warn!(
            domain = "queue",
            "Envelope payload was not QueueClientRequest"
        );
        Err(DeliveryError::ActorStopped)
    }

    fn record_request_start(&mut self) -> Option<Instant> {
        self.metrics
            .as_ref()
            .map(crate::domain::QueueMetrics::record_request_start)
    }

    fn parse_request_frame(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        frame: Result<QueueClientFrame, String>,
        request_started: Option<Instant>,
    ) -> Option<QueueClientFrame> {
        use crate::wire::queue_codec::msg_type;

        let parsed_frame = match frame {
            Ok(frame) => frame,
            Err(reason) => {
                // The contract documents one code for any invalid SUBSCRIBE or
                // UNSUBSCRIBE.
                let response = if matches!(meta.message_type, msg_type::WATCH | msg_type::UNWATCH) {
                    crate::domain::QueueResponse::InvalidSubscriptionPattern { reason }
                } else {
                    crate::domain::QueueResponse::BadRequest { reason }
                };
                self.route_queue_response(envelope, meta, &response);
                if let (Some(metrics), Some(started_at)) = (self.metrics.as_ref(), request_started)
                {
                    metrics.record_failure(started_at);
                }
                return None;
            }
        };

        tracing::debug!(
            domain = "queue",
            session = meta.session_id,
            msg_type = meta.message_type,
            "Parsed Queue message successfully"
        );

        Some(parsed_frame)
    }

    fn handle_actor_operation_frame(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        request_started: Option<Instant>,
        queue_msg: crate::domain::protocol::QueueMessage,
    ) {
        if Self::queue_message_family(&queue_msg)
            .is_some_and(|family_id| family_id != meta.route_family)
        {
            let response = crate::domain::QueueResponse::BadRequest {
                reason: "route family mismatch".to_string(),
            };
            self.route_queue_response(envelope, meta, &response);
            if let (Some(metrics), Some(started_at)) = (self.metrics.as_ref(), request_started) {
                metrics.record_failure(started_at);
            }
            return;
        }

        let queue_msg = match queue_msg {
            crate::domain::protocol::QueueMessage::Receive {
                family_id,
                route,
                inflight_seconds,
                batch_size,
                wait_seconds,
            } => {
                let request =
                    ReserveSelector::from_route(family_id, &route).map(|selector| ReserveRequest {
                        selector,
                        session_id: meta.session_id,
                        inflight_seconds,
                        batch_size: batch_size.unwrap_or(1),
                    });
                let wait = wait_seconds.map(Duration::from_secs);
                self.handle_reserve(envelope, meta, request_started, request, wait);
                return;
            }
            other => other,
        };

        let op_kind = Self::classify_operation(&queue_msg);
        let trace_context = envelope.trace_context().cloned();
        let response = self.dispatch_queue_operation(meta.session_id, queue_msg, trace_context);
        self.mark_admin_snapshot_dirty();
        self.announce_arrivals();
        self.route_queue_response(envelope, meta, &response);
        self.record_operation_metrics(request_started, &response, op_kind);
    }

    pub(in crate::domain::sink) fn queue_message_family(
        queue_msg: &crate::domain::protocol::QueueMessage,
    ) -> Option<RouteFamily> {
        match queue_msg {
            crate::domain::protocol::QueueMessage::Send { family_id, .. }
            | crate::domain::protocol::QueueMessage::Receive { family_id, .. }
            | crate::domain::protocol::QueueMessage::Extend { family_id, .. }
            | crate::domain::protocol::QueueMessage::Nack { family_id, .. }
            | crate::domain::protocol::QueueMessage::Ack { family_id, .. } => Some(*family_id),
            crate::domain::protocol::QueueMessage::InflightExpired { .. } => None,
        }
    }

    fn request_from_envelope(envelope: &Envelope) -> Option<QueueClientRequest> {
        if let Some(request) = envelope.payload::<QueueClientRequest>() {
            return Some(request.clone());
        }

        #[cfg(test)]
        {
            let frame_ctx = envelope.payload::<FrameContext>()?.clone();
            let subscriber = envelope.source().cloned().unwrap_or_else(|| {
                Self::session_inbox_address(frame_ctx.route_family, frame_ctx.session_id)
            });
            let meta = fitz_core::runtime::ClientFrameMeta::new(
                frame_ctx.session_id,
                test_client_channel_from_protocol(frame_ctx.channel_id),
                frame_ctx.msg_type.as_u16(),
                frame_ctx.route_family,
            )
            .with_correlation(frame_ctx.correlation);
            let parsed = crate::wire::queue_codec::parse_frame(
                &frame_ctx,
                &frame_ctx.payload,
                frame_ctx.route_family,
                frame_ctx.session_id,
                subscriber,
            )
            .map(|frame| match frame {
                crate::wire::queue_codec::ParsedQueueFrame::Op(message) => {
                    QueueClientFrame::Op(message)
                }
                crate::wire::queue_codec::ParsedQueueFrame::Sub(message) => {
                    QueueClientFrame::Sub(message)
                }
            });
            Some(QueueClientRequest::new(meta, parsed))
        }

        #[cfg(not(test))]
        {
            None
        }
    }
}

#[cfg(test)]
fn test_client_channel_from_protocol(
    channel: crate::wire::frame::ChannelId,
) -> fitz_core::runtime::ClientChannel {
    match channel {
        crate::wire::frame::ChannelId::Control => fitz_core::runtime::ClientChannel::Control,
        crate::wire::frame::ChannelId::Pub => fitz_core::runtime::ClientChannel::Pub,
        crate::wire::frame::ChannelId::Sub => fitz_core::runtime::ClientChannel::Sub,
        crate::wire::frame::ChannelId::Rpc => fitz_core::runtime::ClientChannel::Rpc,
        crate::wire::frame::ChannelId::Lease => fitz_core::runtime::ClientChannel::Lease,
        crate::wire::frame::ChannelId::Internal => fitz_core::runtime::ClientChannel::Internal,
    }
}
