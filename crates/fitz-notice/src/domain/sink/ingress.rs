//! Envelope ingress: validate an inbound envelope, parse it into a Notice
//! request, and dispatch to the subscription/publish/response layers.

#[cfg(test)]
use super::{test_client_channel_from_protocol, FrameContext};
use super::{Envelope, NoticeFamilyState, NoticeMetrics};
use fitz_core::runtime::DeliveryError;
use fitz_core::runtime::SessionScoped as _;
use std::time::Instant;

impl NoticeFamilyState {
    pub(super) fn deliver_envelope(&mut self, envelope: &Envelope) -> Result<(), DeliveryError> {
        self.deliver_envelope_with_cleanup_check(envelope, true)
    }

    pub(super) fn deliver_accepted_envelope(
        &mut self,
        envelope: &Envelope,
    ) -> Result<(), DeliveryError> {
        self.deliver_envelope_with_cleanup_check(envelope, false)
    }

    fn deliver_envelope_with_cleanup_check(
        &mut self,
        envelope: &Envelope,
        reject_cleaned_up_session: bool,
    ) -> Result<(), DeliveryError> {
        if self.handle_cleanup_envelope(envelope) {
            return Ok(());
        }
        self.ensure_active()?;

        if self.handle_domain_publish_envelope(envelope) {
            return Ok(());
        }

        Self::log_delivery(envelope);

        let Some(request) = Self::extract_request(envelope)? else {
            return Ok(());
        };
        let meta = request.meta;
        let request_started = self.record_request_start();

        if !Self::valid_request_envelope(envelope, meta) {
            self.reject_with(envelope, meta, "route family mismatch", request_started);
            return Ok(());
        }

        // This request was already queued (on the normal lane) before this
        // session's disconnect cleanup ran (on the high-priority lane) and
        // jumped ahead of it. Reject rather than silently recreating a
        // subscription for a session that is already gone and will never be
        // cleaned up again.
        if reject_cleaned_up_session && self.is_cleaned_up_request(meta.session_id, envelope) {
            self.reject_with(envelope, meta, "session already closed", request_started);
            return Ok(());
        }

        Self::log_parse_start(meta);

        let Some(notice_msg) =
            self.parse_notice_message(envelope, meta, request.message, request_started)
        else {
            return Ok(());
        };

        if !Self::valid_notice_message(envelope, meta, &notice_msg) {
            self.reject_with(envelope, meta, "route family mismatch", request_started);
            return Ok(());
        }

        let acknowledges_publish = meta.ack_requested
            && matches!(
                notice_msg,
                crate::domain::protocol::NotificationMessage::Publish(_)
            );
        let (response_opt, should_sync_admin_snapshot) =
            self.dispatch_notice_message(notice_msg, envelope.trace_context());
        // Success here means accepted for fan-out, never delivered: a PUBLISH
        // with no matching subscriber is still acknowledged.
        let response_opt = response_opt
            .or_else(|| acknowledges_publish.then_some(crate::domain::NoticeResponse::Ok));
        if should_sync_admin_snapshot {
            self.mark_admin_snapshot_dirty();
        }

        if let Some(response) = response_opt {
            if !self.route_notice_response(envelope, meta, &response, request_started)
                && should_sync_admin_snapshot
                && self.rollback_undeliverable_subscribe(
                    meta.route_family,
                    meta.session_id,
                    &response,
                )
            {
                self.mark_admin_snapshot_dirty();
            }
        } else if let (Some(metrics), Some(started_at)) = (self.metrics.as_ref(), request_started) {
            metrics.record_success(started_at);
        }

        Ok(())
    }

    fn ensure_active(&mut self) -> Result<(), DeliveryError> {
        fitz_core::runtime::ingress_support::ensure_actor_active(&self.active)
    }

    fn handle_domain_publish_envelope(&mut self, envelope: &Envelope) -> bool {
        if let Some(event) = envelope.payload::<fitz_core::runtime::DomainPublishEvent>() {
            if *envelope.destination().family() != event.family_id {
                self.counter_add("fitz_notice_publish_family_mismatch_total", 1);
                return true;
            }
            self.handle_domain_publish(event);
            return true;
        }

        false
    }

    fn log_delivery(envelope: &Envelope) {
        fitz_core::runtime::ingress_support::log_envelope_received(
            "notice",
            "Notice domain sink: received envelope",
            envelope,
        );
    }

    fn extract_request(
        envelope: &Envelope,
    ) -> Result<Option<crate::domain::NoticeClientRequest>, DeliveryError> {
        if let Some(request) = Self::request_from_envelope(envelope) {
            Ok(Some(request))
        } else {
            tracing::warn!(
                domain = "notice",
                "Envelope payload was not NoticeClientRequest"
            );
            Err(DeliveryError::ActorStopped)
        }
    }

    fn record_request_start(&mut self) -> Option<Instant> {
        self.metrics
            .as_ref()
            .map(NoticeMetrics::record_request_start)
    }

    fn log_parse_start(meta: fitz_core::runtime::ClientFrameMeta) {
        tracing::debug!(
            domain = "notice",
            session = meta.session_id,
            msg_type = meta.message_type,
            "Notice: parsing request"
        );
    }

    fn parse_notice_message(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        message: Result<crate::domain::protocol::NotificationMessage, String>,
        request_started: Option<Instant>,
    ) -> Option<crate::domain::protocol::NotificationMessage> {
        match message {
            Ok(message) => Some(message),
            Err(error) => {
                tracing::warn!(domain = "notice", error = %error, "Failed to parse notice message");
                self.reject_with(envelope, meta, &error, request_started);
                None
            }
        }
    }

    fn valid_request_envelope(
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
    ) -> bool {
        meta.route_family == *envelope.destination().family()
            && envelope
                .source()
                .is_none_or(|source| *source.family() == meta.route_family)
    }

    fn valid_notice_message(
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        message: &crate::domain::protocol::NotificationMessage,
    ) -> bool {
        use crate::domain::protocol::NotificationMessage;

        match message {
            NotificationMessage::Publish(publish) => publish.family_id == meta.route_family,
            NotificationMessage::Subscribe(subscribe) => {
                subscribe.family_id == meta.route_family
                    && subscribe.session_id.0 == meta.session_id
                    && *subscribe.subscriber.family() == subscribe.family_id
                    && envelope
                        .source()
                        .is_none_or(|source| source == &subscribe.subscriber)
            }
            NotificationMessage::Unsubscribe(unsubscribe) => {
                unsubscribe.family_id == meta.route_family
                    && unsubscribe.session_id.0 == meta.session_id
            }
            NotificationMessage::UnsubscribeAll(unsubscribe_all) => {
                unsubscribe_all.session_id.0 == meta.session_id
                    && *unsubscribe_all.subscriber.family() == meta.route_family
                    && envelope
                        .source()
                        .is_none_or(|source| source == &unsubscribe_all.subscriber)
            }
            NotificationMessage::Deliver(_) => false,
        }
    }

    fn request_from_envelope(envelope: &Envelope) -> Option<crate::domain::NoticeClientRequest> {
        if let Some(request) = envelope.payload::<crate::domain::NoticeClientRequest>() {
            return Some(request.clone());
        }

        #[cfg(test)]
        {
            let frame_ctx = envelope.payload::<FrameContext>()?.clone();
            let subscriber = envelope.source().cloned().unwrap_or_else(|| {
                fitz_core::runtime::routing::RouteAddress::new(
                    *envelope.destination().family(),
                    fitz_core::runtime::routing::Route::new(format!(
                        "inbox://session/{}",
                        frame_ctx.session_id
                    )),
                )
            });
            let meta = fitz_core::runtime::ClientFrameMeta::new(
                frame_ctx.session_id,
                test_client_channel_from_protocol(frame_ctx.channel_id),
                frame_ctx.msg_type.as_u16(),
                frame_ctx.route_family,
            )
            .with_correlation(frame_ctx.correlation);
            let parsed = crate::wire::notice_codec::parse_request(
                &frame_ctx,
                &frame_ctx.payload,
                *envelope.destination().family(),
                fitz_core::session::SessionId(frame_ctx.session_id),
                subscriber,
            );
            Some(crate::domain::NoticeClientRequest::new(meta, parsed))
        }

        #[cfg(not(test))]
        {
            None
        }
    }
}
