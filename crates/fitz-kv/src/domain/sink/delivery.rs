//! Request delivery, lifecycle rejection, parsing, and dispatch selection.

use super::parked_commits::KvReply;
use super::state::KvFamilyRuntime;
use crate::domain::{KvClientFrame, KvClientRequest, KvError, KvResponse};
use fitz_core::runtime::SessionScoped as _;
use fitz_core::runtime::{DeliveryError, Envelope};

impl KvFamilyRuntime<'_> {
    pub(super) fn deliver_envelope(&mut self, envelope: &Envelope) -> Result<(), DeliveryError> {
        let _operation = envelope.enter_operation();
        if self.handle_cleanup_envelope(envelope) {
            return Ok(());
        }
        Self::log_delivery(envelope);

        let request = Self::extract_request(envelope)?;
        let meta = request.meta;
        let request_started = self.record_request_start();
        if !Self::valid_request_envelope(envelope, meta) {
            let response = Self::family_mismatch_response();
            let response_meta = Self::response_meta_for_source(envelope, meta);
            self.route_kv_response(envelope, response_meta, &response, request_started)?;
            return Ok(());
        }

        // This request was already queued (on the normal lane) before this
        // session's disconnect cleanup ran (on the high-priority lane) and
        // jumped ahead of it. Reject rather than silently recreating
        // per-session state -- an actor and, for a write BEGIN, a resource
        // lock -- for a session that is already gone and will never be
        // cleaned up again.
        if self.is_cleaned_up_request(meta.session_id, envelope) {
            let response = KvResponse::Error {
                error: KvError::InvalidRequest("session already closed".to_string()),
            };
            let response_meta = Self::response_meta_for_source(envelope, meta);
            self.route_kv_response(envelope, response_meta, &response, request_started)?;
            return Ok(());
        }

        let operation_started = Self::record_operation_start();
        let Some(parsed_frame) =
            self.parse_request_frame(envelope, meta, request.frame, request_started)
        else {
            return Ok(());
        };

        if parsed_frame.route_family() != meta.route_family {
            let response = Self::family_mismatch_response();
            return self.route_kv_response(envelope, meta, &response, request_started);
        }

        match parsed_frame {
            KvClientFrame::Sub(sub_msg) => {
                self.handle_subscription_frame(envelope, meta, request_started, sub_msg)
            }
            KvClientFrame::Drop(request) => {
                self.handle_drop_frame(envelope, meta, request_started, &request)
            }
            KvClientFrame::Op(kv_message) => {
                let reply = KvReply {
                    meta,
                    request_started,
                    operation_started,
                };
                self.handle_actor_operation_frame(
                    envelope,
                    reply,
                    request.received_at,
                    kv_message,
                    request.expected_write_count,
                )
            }
        }
    }

    fn log_delivery(envelope: &Envelope) {
        tracing::debug!(
            domain = "kv",
            destination = %envelope.destination(),
            source = ?envelope.source(),
            "KV domain sink: received envelope"
        );
    }

    fn extract_request(envelope: &Envelope) -> Result<KvClientRequest, DeliveryError> {
        Self::request_from_envelope(envelope).ok_or_else(|| {
            tracing::warn!(
                domain = "kv",
                destination = ?envelope.destination(),
                "Envelope payload was not KvClientRequest"
            );
            DeliveryError::ActorStopped
        })
    }

    fn record_operation_start() -> std::time::Instant {
        std::time::Instant::now()
    }

    fn record_request_start(&self) -> std::time::Instant {
        if let Some(metrics) = self.core.metrics.as_ref() {
            metrics.record_request_start()
        } else {
            fitz_core::observability::counter_inc(crate::domain::metrics::METRIC_REQUESTS_TOTAL);
            std::time::Instant::now()
        }
    }

    fn parse_request_frame(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        frame: Result<KvClientFrame, KvError>,
        request_started: std::time::Instant,
    ) -> Option<KvClientFrame> {
        let parsed_frame = match frame {
            Ok(msg) => msg,
            Err(error) => {
                tracing::warn!(
                    domain = "kv",
                    session = meta.session_id,
                    msg_type = meta.message_type,
                    error = %error,
                    "Failed to parse KV message"
                );
                let response = KvResponse::Error { error };
                let response_meta = Self::response_meta_for_source(envelope, meta);
                let _ = self.route_kv_response(envelope, response_meta, &response, request_started);
                return None;
            }
        };

        tracing::debug!(
            domain = "kv",
            session = meta.session_id,
            channel = ?meta.channel,
            msg_type = meta.message_type,
            "Parsed KV message successfully"
        );

        Some(parsed_frame)
    }
}
