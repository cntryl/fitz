//! Response-envelope construction and routing.

use super::state::KvFamilyRuntime;
use crate::domain::{KvError, KvResponse};
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::{ClientFrameMeta, DeliveryError, Envelope, LastAnswer, Router};
use std::sync::Arc;

/// How a request is answered when its route family fails.
pub(super) fn last_answer(router: Arc<Router>) -> Arc<LastAnswer> {
    LastAnswer::new(
        router,
        |envelope| {
            let request = KvFamilyRuntime::request_from_envelope(envelope)?;
            Some(KvFamilyRuntime::response_meta_for_source(
                envelope,
                request.meta,
            ))
        },
        |envelope, meta| {
            let failed = KvError::BackendError(fitz_core::runtime::FAMILY_FAILED.to_string());
            let error = KvError::OutcomeUnknown(Box::new(failed));
            response_to(envelope, meta, &KvResponse::Error { error })
        },
    )
}

/// The frame with `response`, or `None` when the request names no sender.
fn response_to(
    envelope: &Envelope,
    meta: ClientFrameMeta,
    response: &KvResponse,
) -> Option<Envelope> {
    #[cfg(test)]
    let response_ctx = {
        let response_bytes = crate::wire::kv::encode_response(response);
        tracing::trace!(
            domain = "kv",
            session = meta.session_id,
            response_len = response_bytes.len(),
            "KV response encoded"
        );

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
    let response_ctx = crate::domain::KvClientResponse::new(meta, response.clone());

    envelope.try_reply_to(response_ctx)
}

impl KvFamilyRuntime<'_> {
    pub(super) fn route_kv_response(
        &self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        response: &KvResponse,
        request_started: std::time::Instant,
    ) -> Result<(), DeliveryError> {
        let Some(response_envelope) = response_to(envelope, meta, response) else {
            self.record_response_metrics(response, request_started);
            tracing::warn!(
                domain = "kv",
                session = meta.session_id,
                "Cannot route response: envelope has no source address"
            );
            return Ok(());
        };
        if !envelope.try_claim_reply() {
            tracing::debug!(
                domain = "kv",
                session = meta.session_id,
                "Suppressed KV response after another terminal response won"
            );
            return Ok(());
        }

        match self.core.router.route(response_envelope) {
            Ok(()) => {
                if matches!(
                    response,
                    KvResponse::GetResult { .. }
                        | KvResponse::GetBatchResult { .. }
                        | KvResponse::ScanResult { .. }
                ) {
                    if let Some(activity) = &self.core.activity {
                        activity.record(0, 1);
                    }
                }
                self.record_response_metrics(response, request_started);
                tracing::debug!(
                    domain = "kv",
                    session = meta.session_id,
                    "KV message handled and response routed"
                );
                Ok(())
            }
            Err(fitz_core::runtime::RouteError::RouteNotFound(_)) => {
                self.record_response_metrics(response, request_started);
                tracing::debug!(
                    domain = "kv",
                    session = meta.session_id,
                    "Dropped KV response after the session route closed"
                );
                Ok(())
            }
            Err(fitz_core::runtime::RouteError::DeliveryFailed(_, delivery_error)) => {
                self.record_request_metrics(true, request_started);
                tracing::warn!(
                    domain = "kv",
                    session = meta.session_id,
                    error = %delivery_error,
                    "Failed to deliver KV response"
                );
                // Preserve mailbox occupancy so a transient full inbox is not
                // misreported as a stopped actor.
                Err(delivery_error)
            }
        }
    }
}
