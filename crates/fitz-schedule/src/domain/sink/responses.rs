//! Response encoding and best-effort routing back to the requester.

use super::model::ScheduleDomainRuntime;
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::{ClientFrameMeta, Envelope, LastAnswer, Router};
use std::sync::Arc;

pub(super) fn last_answer(router: Arc<Router>) -> Arc<LastAnswer> {
    LastAnswer::new(
        router,
        |envelope| {
            let request = ScheduleDomainRuntime::request_from_envelope(envelope)?;
            Some(ScheduleDomainRuntime::response_meta_for_source(
                envelope,
                request.meta,
            ))
        },
        |envelope, meta| {
            let failure = crate::domain::ScheduleFailure::new(
                crate::domain::ScheduleFailureCategory::Backend,
                fitz_core::runtime::FAMILY_FAILED,
            );
            response_to(
                envelope,
                meta,
                &crate::domain::ScheduleResponse::Error(failure),
            )
        },
    )
}

fn response_to(
    envelope: &Envelope,
    meta: ClientFrameMeta,
    response: &crate::domain::ScheduleResponse,
) -> Option<Envelope> {
    #[cfg(test)]
    let response_ctx = {
        let mut payload_encoder = crate::wire::payload_codec::PayloadEncoder::with_capacity(256);
        let response_bytes = crate::wire::schedule_codec::encode_response_into(
            &mut payload_encoder,
            meta.message_type,
            response,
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
    let response_ctx = crate::domain::ScheduleClientResponse::new(meta, response.clone());

    envelope.try_reply_to(response_ctx)
}

impl ScheduleDomainRuntime<'_> {
    pub(super) fn route_schedule_response(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        response: &crate::domain::ScheduleResponse,
        request_started: Option<std::time::Instant>,
    ) -> bool {
        self.publish_live_counts();
        if !envelope.try_claim_reply() {
            return false;
        }
        let delivered = if let Some(response_envelope) = response_to(envelope, meta, response) {
            if let Err(error) = self.core.router.route(response_envelope) {
                if let Some(metrics) = self.core.metrics.as_ref() {
                    metrics.record_response_drop();
                } else {
                    fitz_core::observability::counter_inc(
                        crate::domain::metrics::METRIC_RESPONSE_DROPS_TOTAL,
                    );
                }
                tracing::warn!(
                    domain = "schedule",
                    session_id = meta.session_id,
                    route_family = meta.route_family.as_u64(),
                    error = %error,
                    "Dropped best-effort Schedule response"
                );
                false
            } else {
                true
            }
        } else {
            false
        };

        if let (Some(metrics), Some(started_at)) = (self.core.metrics.as_ref(), request_started) {
            if Self::schedule_response_is_failure(response) {
                metrics.record_failure(started_at);
            } else {
                metrics.record_success(started_at);
            }
        }
        delivered
    }
}
