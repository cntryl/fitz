//! Actor lookup and request-envelope validation.

use super::state::KvFamilyRuntime;
use crate::domain::KvActor;
use crate::domain::KvClientRequest;
use crate::domain::{KvError, KvResponse};
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::Envelope;

impl KvFamilyRuntime<'_> {
    pub(super) fn actor_for_session(&mut self, session_id: u64, context: &str) -> &mut KvActor {
        self.core.actors.entry(session_id).or_insert_with(|| {
            tracing::trace!(
                domain = "kv",
                session_id = session_id,
                "Creating new KvActor instance ({context})"
            );
            KvActor::new(self.core.store.clone())
                .with_max_message_bytes(self.core.max_message_bytes)
                .with_write_policies(self.core.sync_write_policy, self.core.buffered_write_policy)
        })
    }

    pub(super) fn request_from_envelope(envelope: &Envelope) -> Option<KvClientRequest> {
        if let Some(request) = envelope.payload::<KvClientRequest>() {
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
            let parsed = crate::wire::kv::parse_frame(
                &frame_ctx,
                &frame_ctx.payload,
                frame_ctx.route_family,
                frame_ctx.session_id,
                subscriber,
            );
            let received_at = envelope.queued_at().unwrap_or_else(std::time::Instant::now);
            Some(
                KvClientRequest::new(meta, parsed, received_at)
                    .with_expected_write_count(frame_ctx.extensions.commit_write_count),
            )
        }

        #[cfg(not(test))]
        {
            None
        }
    }

    pub(super) fn valid_request_envelope(
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
    ) -> bool {
        meta.route_family == *envelope.destination().family()
            && envelope
                .source()
                .is_none_or(|source| *source.family() == meta.route_family)
    }

    pub(super) fn valid_subscription_request(
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        family_id: fitz_core::runtime::routing::RouteFamily,
        session_id: u64,
        subscriber: &fitz_core::runtime::routing::RouteAddress,
    ) -> bool {
        family_id == meta.route_family
            && *subscriber.family() == family_id
            && session_id == meta.session_id
            && envelope.source().is_none_or(|source| source == subscriber)
    }

    pub(super) fn family_mismatch_response() -> KvResponse {
        KvResponse::Error {
            error: KvError::InvalidRoute("route family mismatch".to_string()),
        }
    }

    pub(super) fn response_meta_for_source(
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
    ) -> fitz_core::runtime::ClientFrameMeta {
        envelope.source().map_or(meta, |source| {
            let mut response_meta = meta;
            response_meta.route_family = *source.family();
            response_meta
        })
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
