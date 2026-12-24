//! Response and recovery-error routing back to clients.

use super::model::QueueFamilyState;
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::Envelope;
#[cfg(feature = "benchkit")]
use std::time::Instant;

impl QueueFamilyState {
    /// Count a response the actor produced but the transport could not carry.
    fn record_response_route_failure(&mut self) {
        if let Some(metrics) = self.metrics.as_ref() {
            metrics.counter_inc(crate::domain::metrics::METRIC_RESPONSE_ROUTE_FAILURES_TOTAL);
        }
    }

    pub(super) fn route_queue_response(
        &mut self,
        request_envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        response: &crate::domain::QueueResponse,
    ) -> bool {
        self.route_queue_answer(request_envelope, meta, response, None)
    }

    /// Route a response with the `trace_contexts` field of the messages in it.
    pub(super) fn route_queue_answer(
        &mut self,
        request_envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        response: &crate::domain::QueueResponse,
        trace_contexts: Option<bytes::Bytes>,
    ) -> bool {
        #[cfg(feature = "benchkit")]
        let started = Instant::now();
        if request_envelope.source().is_none() || !request_envelope.try_claim_reply() {
            tracing::debug!(
                domain = "queue",
                session = meta.session_id,
                "Suppressed Queue response after another terminal response won"
            );
            return false;
        }
        let delivered;
        #[cfg(test)]
        {
            let response_bytes =
                crate::wire::queue_codec::encode_response(meta.message_type, response);
            let response_bytes =
                test_payload(meta.message_type, &response_bytes, trace_contexts.as_ref());
            let response_ctx = FrameContext::new(
                meta.session_id,
                crate::wire::test_support::channel_id_from_client(meta.channel),
                crate::wire::message::MessageType::new(meta.message_type),
                bytes::Bytes::from(response_bytes),
                meta.route_family,
            )
            .with_correlation(meta.correlation);
            delivered = if let Some(response_envelope) = request_envelope.try_reply_to(response_ctx)
            {
                if let Err(error) = self.router.route(response_envelope) {
                    self.record_response_route_failure();
                    tracing::warn!(
                        domain = "queue",
                        session = meta.session_id,
                        error = ?error,
                        "Failed to route queue response"
                    );
                    false
                } else {
                    true
                }
            } else {
                false
            };
        }

        #[cfg(not(test))]
        {
            let response = crate::domain::QueueClientResponse::new(meta, response.clone())
                .with_trace_contexts(trace_contexts);
            delivered = if let Some(response_envelope) = request_envelope.try_reply_to(response) {
                if let Err(error) = self.router.route(response_envelope) {
                    self.record_response_route_failure();
                    tracing::warn!(
                        domain = "queue",
                        session = meta.session_id,
                        error = ?error,
                        "Failed to route queue response"
                    );
                    false
                } else {
                    true
                }
            } else {
                false
            };
        }
        #[cfg(feature = "benchkit")]
        {
            use crate::domain::actor::ack_timing::{observe, Phase};
            use crate::wire::queue_codec::msg_type;
            // Reply cloning/routing ends at the session inbox, before socket encoding.
            match meta.message_type {
                msg_type::RESERVE => observe(Phase::ReserveReplyDelivery, started.elapsed()),
                msg_type::COMPLETE => observe(Phase::AckReplyDelivery, started.elapsed()),
                _ => {}
            }
        }
        delivered
    }

    pub(super) fn queue_recovery_error(
        key: &crate::domain::QueueKey,
        message: String,
    ) -> crate::domain::QueueResponse {
        tracing::error!(
            domain = "queue",
            queue = ?key,
            error = %message,
            "Queue actor recovery failed"
        );
        crate::domain::QueueResponse::Error { message }
    }

    /// Exhaustive, so that a new response has to be classified here.
    pub(super) fn queue_response_is_failure(response: &crate::domain::QueueResponse) -> bool {
        use crate::domain::QueueResponse;

        match response {
            QueueResponse::Sent { .. }
            | QueueResponse::SentBatch { .. }
            | QueueResponse::Received { .. }
            | QueueResponse::ReceivedRouted { .. }
            | QueueResponse::Extended
            | QueueResponse::Acked
            | QueueResponse::Nacked
            | QueueResponse::WatchOk { .. }
            | QueueResponse::UnwatchOk => false,
            QueueResponse::InvalidToken
            | QueueResponse::InflightExpired
            | QueueResponse::NotFound
            | QueueResponse::QueueNotFound
            | QueueResponse::Busy
            | QueueResponse::Unsettled
            | QueueResponse::Timeout { .. }
            | QueueResponse::BadRequest { .. }
            | QueueResponse::InvalidSubscriptionPattern { .. }
            | QueueResponse::SubscriptionLimit
            | QueueResponse::Error { .. } => true,
        }
    }
}

/// A test frame has the payload that the transport edge would send.
#[cfg(test)]
fn test_payload(message_type: u16, core: &[u8], trace_contexts: Option<&bytes::Bytes>) -> Vec<u8> {
    use fitz_core::protocol::wire3::extensions::{
        encode_payload, ExtensionDirection, ExtensionField, TRACE_CONTEXTS_FIELD_ID,
    };

    let fields: Vec<_> = trace_contexts
        .map(|value| ExtensionField {
            field_id: TRACE_CONTEXTS_FIELD_ID,
            value,
        })
        .into_iter()
        .collect();
    encode_payload(
        core,
        message_type,
        ExtensionDirection::BrokerToClient,
        &fields,
    )
    .expect("encode test payload")
    .value
    .into_owned()
}
