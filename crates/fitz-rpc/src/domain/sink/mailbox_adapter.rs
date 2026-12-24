use super::state_model::RpcFamilyRuntime;
#[cfg(test)]
use super::state_model::RPC_MSG_TYPE_RESPONSE;
#[cfg(not(test))]
use crate::domain::{
    RpcClientForwardedResponse, RpcClientForwardedResponseBody, RpcClientResponse,
};
use crate::domain::{RpcClientRequest, RpcClientResponseBody};
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::Envelope;

impl RpcFamilyRuntime<'_> {
    pub(super) fn request_from_envelope(
        envelope: &Envelope,
    ) -> Option<crate::domain::protocol::RpcClientRequestIngress> {
        if let Some(request) =
            envelope.payload::<crate::domain::protocol::RpcClientRequestIngress>()
        {
            return Some(request.clone());
        }
        if let Some(request) = envelope.payload::<RpcClientRequest>() {
            return Some(crate::domain::protocol::RpcClientRequestIngress {
                request: request.clone(),
                received_at: std::time::Instant::now(),
            });
        }

        #[cfg(test)]
        {
            let frame_ctx = envelope.payload::<FrameContext>()?.clone();
            let meta = fitz_core::runtime::ClientFrameMeta::new(
                frame_ctx.session_id,
                test_client_channel_from_protocol(frame_ctx.channel_id),
                frame_ctx.msg_type.as_u16(),
                frame_ctx.route_family,
            )
            .with_correlation(frame_ctx.correlation);
            let parsed = crate::wire::rpc_codec::parse_request(
                &frame_ctx,
                &frame_ctx.payload,
                *envelope.destination().family(),
            );
            Some(crate::domain::protocol::RpcClientRequestIngress {
                request: RpcClientRequest::new_with_payload(meta, parsed, frame_ctx.payload),
                received_at: std::time::Instant::now(),
            })
        }

        #[cfg(not(test))]
        {
            None
        }
    }

    pub(super) fn route_rpc_client_response(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        response: &RpcClientResponseBody,
    ) -> bool {
        // One request gets exactly one terminal frame on this path. RPC
        // `deliver` blocks on the actor for its reply timeout, so a stalled
        // actor lets ingress answer the request as indeterminate while this
        // response is still in flight. Streamed worker responses are correlated
        // by their own UUID and travel a different envelope, so they are
        // unaffected by this claim.
        if !self.claim_answer(envelope) || envelope.source().is_none() {
            tracing::debug!(
                domain = "rpc",
                session = meta.session_id,
                "Suppressed RPC response after another terminal response won"
            );
            return false;
        }

        #[cfg(test)]
        let response_ctx = {
            let mut payload_encoder =
                crate::wire::payload_codec::PayloadEncoder::with_capacity(256);
            let response_bytes =
                crate::wire::rpc_codec::encode_response_into(response, &mut payload_encoder);
            FrameContext::new(
                meta.session_id,
                crate::wire::test_support::channel_id_from_client(meta.channel),
                crate::wire::message::MessageType::new(meta.message_type),
                bytes::Bytes::from(response_bytes),
                meta.route_family,
            )
            .with_correlation(meta.correlation)
        };

        #[cfg(not(test))]
        let response_ctx = RpcClientResponse::new(meta, response.clone());

        if let Some(response_envelope) = envelope.try_reply_to(response_ctx) {
            if let Err(error) = self.core.router.route(response_envelope) {
                Self::record_response_drop(meta.session_id, "response", &error);
                return false;
            }
            true
        } else {
            false
        }
    }

    pub(super) fn route_rpc_terminal_error_response(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        correlation_id: uuid::Uuid,
        code: u16,
        message: &'static str,
    ) {
        // Ingress may have answered the call while this family was stalled.
        if !self.claim_answer(envelope) {
            return;
        }

        #[cfg(test)]
        let response_ctx = {
            let mut response_encoder = crate::wire::payload_codec::PayloadEncoder::with_capacity(
                crate::wire::rpc_codec::terminal_error_response_message_capacity(message),
            );
            let mut error_encoder = crate::wire::payload_codec::PayloadEncoder::with_capacity(
                crate::wire::rpc_codec::error_body_capacity(message),
            );
            let response_bytes =
                crate::wire::rpc_codec::encode_terminal_error_response_message_into(
                    &correlation_id,
                    code,
                    message,
                    &mut response_encoder,
                    &mut error_encoder,
                );
            FrameContext::new(
                meta.session_id,
                crate::wire::test_support::channel_id_from_client(meta.channel),
                crate::wire::message::MessageType::new(RPC_MSG_TYPE_RESPONSE),
                bytes::Bytes::from(response_bytes),
                meta.route_family,
            )
            .with_correlation(meta.correlation)
        };

        #[cfg(not(test))]
        let response_ctx = RpcClientForwardedResponse::new(
            meta.session_id,
            meta.route_family,
            RpcClientForwardedResponseBody::TerminalError {
                correlation_id,
                code,
                message,
            },
        );

        if let Some(response_envelope) = envelope.try_reply_to(response_ctx) {
            if let Err(error) = self.core.router.route(response_envelope) {
                Self::record_response_drop(meta.session_id, "terminal_error", &error);
            }
        }
    }

    /// Record a client response the router could not deliver.
    ///
    /// A dropped RPC response is invisible to the caller until its own timeout
    /// expires, and a dropped terminal error converts a fast failure into that
    /// same silent wait. Per Law 7 this only reports the drop; delivery is not
    /// retried and correctness does not depend on the counter existing.
    fn record_response_drop(
        session_id: u64,
        response_kind: &'static str,
        error: &fitz_core::runtime::RouteError,
    ) {
        fitz_core::observability::counter_inc(crate::domain::metrics::METRIC_RESPONSE_DROPS_TOTAL);
        tracing::warn!(
            domain = "rpc",
            session = session_id,
            response_kind = response_kind,
            error = %error,
            "Failed to route RPC client response"
        );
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
