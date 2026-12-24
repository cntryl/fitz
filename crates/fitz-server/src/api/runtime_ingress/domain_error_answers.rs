// LAYER: API
//! The frames ingress synthesizes when a domain cannot answer for itself.
//!
//! Each answers a request the domain never will, so each must carry the
//! request's correlation or the caller it belongs to waits until its own
//! timeout for a response that already arrived.

use super::domain_frame_dispatcher::DomainFrameDispatcher;
use super::unreadable_requests::{
    unreadable_request_answer, unreadable_request_message, UnreadableRequestAnswer,
};
use super::{DispatchDomain, DomainDispatchRequest, IngressDecision};
use crate::api::buffer_budget::Full;
use crate::api::request_telemetry;
use crate::observability as obs;
use bytes::Bytes;
use std::time::Instant;
use tracing::{debug, error, warn};

/// Counts the calls that are refused because the broker or a family is full.
const BACKPRESSURE_REJECTS: &str = "rpc_backpressure_rejects_total";

/// Addressing for one ingress-synthesized error frame.
///
/// Bundled rather than passed positionally so every synthesized failure keeps
/// its reply identity. RPC REQUEST uses its payload UUID, while other domains
/// may use optional frame-level correlation.
#[derive(Clone, Copy)]
pub(super) struct DomainErrorFrame<'a> {
    pub(super) session_id: u64,
    pub(super) channel_id: crate::protocol::frame::ChannelId,
    pub(super) msg_type: crate::protocol::message::MessageType,
    pub(super) route_family: crate::runtime::routing::RouteFamily,
    pub(super) domain: DispatchDomain,
    pub(super) router: &'a crate::runtime::Router,
    pub(super) correlation: Option<std::num::NonZeroU64>,
    /// Present only when an RPC REQUEST carries a complete 16-byte UUID.
    pub(super) rpc_request_id: Option<uuid::Uuid>,
    pub(super) received_at: Instant,
}

impl<'a> DomainErrorFrame<'a> {
    pub(super) fn for_dispatch(dispatch: &DomainDispatchRequest<'a>) -> Self {
        Self {
            session_id: dispatch.session_id,
            channel_id: dispatch.channel_id,
            msg_type: dispatch.msg_type,
            route_family: dispatch.route_family,
            domain: dispatch.domain,
            router: dispatch.router,
            correlation: dispatch.correlation,
            rpc_request_id: if super::types_and_helpers::ingress_descriptor(dispatch.domain)
                .answers_with_terminal_reply(dispatch.msg_type.as_u16())
            {
                crate::protocol::rpc_codec::extract_request_correlation_id(
                    dispatch.payload.as_bytes(),
                )
                .ok()
            } else {
                None
            },
            received_at: dispatch.received_at,
        }
    }

    /// Count the RPC call, if this is one, that ingress ends with an error.
    ///
    /// `cause` is the counter that the RPC domain raises when it ends a call for
    /// the same reason. The admin pages judge the domain by it.
    fn count_ended_call(&self, cause: Option<&'static str>) {
        if super::types_and_helpers::ingress_descriptor(self.domain)
            .answers_with_terminal_reply(self.msg_type.as_u16())
        {
            count_call_ended_by_ingress(self.received_at, cause);
        }
    }
}

/// Count an RPC call that ingress ends with an error.
///
/// Whoever claims the reply to a call counts it: ingress here, or the RPC domain
/// once it accepts or refuses the call. A call that never gets to the domain has
/// no other claimant.
fn count_call_ended_by_ingress(received_at: Instant, cause: Option<&'static str>) {
    if let Ok(collector) = std::panic::catch_unwind(obs::metrics) {
        crate::domains::rpc::RpcMetrics::new((*collector).clone())
            .record_refused_request(received_at);
    }
    if let Some(counter) = cause {
        obs::counter_inc(counter);
    }
}

/// Count an RPC call that the transport answers with BUSY.
///
/// One connection at its own limit says nothing about the state of the broker, so
/// it is not counted as backpressure.
pub(in crate::api) fn count_call_refused_by_transport(received_at: Instant, full: Full) {
    let cause = (full == Full::Shared).then_some(BACKPRESSURE_REJECTS);
    count_call_ended_by_ingress(received_at, cause);
}

impl DomainFrameDispatcher {
    fn unauthorized_error_code(domain: DispatchDomain) -> u16 {
        super::types_and_helpers::ingress_descriptor(domain).unauthorized_error_code
    }

    pub(super) fn backpressure_error_code(domain: DispatchDomain) -> u16 {
        super::types_and_helpers::ingress_descriptor(domain).backpressure_error_code
    }

    pub(super) fn timeout_error_code(domain: DispatchDomain) -> u16 {
        super::types_and_helpers::ingress_descriptor(domain).timeout_error_code
    }

    pub(super) fn unavailable_error_code(domain: DispatchDomain) -> u16 {
        super::types_and_helpers::ingress_descriptor(domain).unavailable_error_code
    }

    fn encode_domain_error_body(code: u16, message: &str) -> Bytes {
        let body = crate::protocol::error_codes::encode_error_body(code, message);
        Bytes::from(body)
    }

    fn route_error_response_delivery_failure(
        session_id: u64,
        domain: DispatchDomain,
        error: crate::runtime::router::RouteError,
    ) -> IngressDecision {
        match error {
            crate::runtime::router::RouteError::DeliveryFailed(
                _,
                crate::runtime::router::DeliveryError::MailboxFull { .. }
                | crate::runtime::router::DeliveryError::HighLaneFull { .. },
            ) => {
                warn!(
                    session_id = session_id,
                    domain = domain.as_str(),
                    "Ingress: domain error response backpressure"
                );
                IngressDecision::Backpressure
            }
            error => {
                error!(
                    session_id = session_id,
                    domain = domain.as_str(),
                    error = %error,
                    "Ingress: domain error response delivery failed"
                );
                IngressDecision::Close(format!("domain error response delivery failed: {error}"))
            }
        }
    }

    fn encode_rpc_terminal_error_payload(
        correlation_id: &uuid::Uuid,
        code: u16,
        message: &str,
    ) -> Bytes {
        let mut response_encoder = crate::protocol::payload_codec::PayloadEncoder::with_capacity(
            crate::protocol::rpc_codec::terminal_error_response_message_capacity(message),
        );
        let mut error_encoder = crate::protocol::payload_codec::PayloadEncoder::with_capacity(
            crate::protocol::rpc_codec::error_body_capacity(message),
        );
        Bytes::from(
            crate::protocol::rpc_codec::encode_terminal_error_response_message_into(
                correlation_id,
                code,
                message,
                &mut response_encoder,
                &mut error_encoder,
            ),
        )
    }

    pub(super) fn send_unauthorized_domain_response(
        &self,
        dispatch: &DomainDispatchRequest<'_>,
    ) -> Result<(), IngressDecision> {
        DomainErrorFrame::for_dispatch(dispatch).count_ended_call(None);
        self.send_domain_error_response(
            dispatch,
            Self::unauthorized_error_code(dispatch.domain),
            crate::protocol::error_codes::rpc::ERR_UNAUTHORIZED,
            "unauthorized: permission denied",
        )
    }

    /// Answer one frame with a domain error, leaving the session intact.
    fn send_domain_error_response(
        &self,
        dispatch: &DomainDispatchRequest<'_>,
        domain_code: u16,
        rpc_submit_code: u16,
        message: &'static str,
    ) -> Result<(), IngressDecision> {
        self.send_domain_error_frame(
            DomainErrorFrame::for_dispatch(dispatch),
            if super::types_and_helpers::ingress_descriptor(dispatch.domain)
                .answers_with_terminal_reply(dispatch.msg_type.as_u16())
            {
                rpc_submit_code
            } else {
                domain_code
            },
            message,
        )
    }

    pub(super) fn send_domain_error_frame(
        &self,
        frame: DomainErrorFrame<'_>,
        domain_code: u16,
        message: &str,
    ) -> Result<(), IngressDecision> {
        let DomainErrorFrame {
            session_id,
            channel_id,
            msg_type,
            route_family,
            domain,
            router,
            correlation,
            rpc_request_id,
            received_at: _,
        } = frame;
        if let Some(operation) = request_telemetry::current()
            .as_ref()
            .and_then(|context| context.operation.as_ref())
        {
            operation.note_error(domain_code);
        }
        let (response_type, payload, frame_correlation) =
            if super::types_and_helpers::ingress_descriptor(domain)
                .answers_with_terminal_reply(msg_type.as_u16())
            {
                let Some(request_id) = rpc_request_id else {
                    return Err(IngressDecision::Close(
                    "rpc submit error correlation extraction failed: RPC request payload too short for correlation_id".to_string(),
                ));
                };
                // REQUEST has no success ACK. All broker-synthesized failures use
                // the RPC UUID in a terminal RESPONSE, never frame correlation.
                (
                    crate::protocol::message::MessageType::new(303),
                    Self::encode_rpc_terminal_error_payload(&request_id, domain_code, message),
                    None,
                )
            } else if (600..=608).contains(&msg_type.0) {
                (
                    msg_type,
                    crate::protocol::stream_codec::encode_error_response_into(
                        &mut crate::protocol::payload_codec::PayloadEncoder::new(),
                        msg_type.0,
                        domain_code,
                        message,
                    )
                    .into(),
                    correlation,
                )
            } else {
                (
                    msg_type,
                    Self::encode_domain_error_body(domain_code, message),
                    correlation,
                )
            };
        let response_ctx = crate::protocol::frame_context::FrameContext::new(
            session_id,
            channel_id,
            response_type,
            payload,
            route_family,
        )
        .with_correlation(frame_correlation);
        let source = crate::runtime::routing::RouteAddress::new(
            route_family,
            domain.inbound_route().clone(),
        );
        let destination = crate::runtime::routing::RouteAddress::new(
            route_family,
            self.cached_session_inbox_route(session_id),
        );
        let envelope =
            crate::runtime::envelope::Envelope::from_route(source, destination, response_ctx);

        router
            .route(envelope)
            .map_err(|error| Self::route_error_response_delivery_failure(session_id, domain, error))
    }

    /// Answer a request whose route could not be read.
    ///
    /// Without a route there is no permission check, so the request must not
    /// reach the domain. A session that merely sent one bad request keeps its
    /// connection unless the contract documents a close.
    pub(super) fn answer_unreadable_request(
        &self,
        dispatch: &DomainDispatchRequest<'_>,
        error: &str,
    ) -> Result<(), IngressDecision> {
        // The session may stay open, so a client can repeat this at will. The
        // counter shows it without filling the log.
        obs::counter_inc(obs::METRIC_INGRESS_MALFORMED_REQUESTS);
        let frame = DomainErrorFrame::for_dispatch(dispatch);
        frame.count_ended_call(None);
        debug!(
            session_id = dispatch.session_id,
            domain = dispatch.domain.as_str(),
            msg_type = dispatch.msg_type.as_u16(),
            error = %error,
            "Ingress: request route cannot be read"
        );
        let answer = unreadable_request_answer(
            dispatch.domain,
            dispatch.msg_type.as_u16(),
            dispatch.payload.as_bytes(),
        );
        let code = match answer {
            Some(UnreadableRequestAnswer::Code(code)) => code,
            Some(UnreadableRequestAnswer::CodeOrCloseWithAuth(code)) if !self.auth_required => code,
            _ => {
                return Err(IngressDecision::Close(format!(
                    "authorization parse failed: {error}"
                )))
            }
        };
        let message = unreadable_request_message(
            dispatch.domain,
            dispatch.msg_type.as_u16(),
            dispatch.payload.as_bytes(),
            code,
            error,
        );
        self.send_domain_error_frame(frame, code, &message)
    }

    /// Refuse a `PUBLISH` that is too large to be delivered to a subscriber.
    pub(super) fn answer_undeliverable_publish(
        &self,
        dispatch: &DomainDispatchRequest<'_>,
    ) -> Result<(), IngressDecision> {
        self.send_domain_error_frame(
            DomainErrorFrame::for_dispatch(dispatch),
            crate::protocol::error_codes::notice::ERR_BAD_REQUEST,
            "publish does not fit a notification within the message size limit",
        )
    }

    /// Answer a frame whose domain could not reply in time.
    ///
    /// The actor is alive but did not answer. That is the client's problem for
    /// this one request, not grounds to destroy a multiplexed session along
    /// with every other domain's in-flight work on it.
    ///
    /// The command was already enqueued and may still execute, so this reports
    /// an indeterminate outcome rather than a retryable rejection. Closing the
    /// session would not make this at-most-once either - the command keeps
    /// running and the client reconnects and retries with the same uncertainty
    /// - it would only add collateral damage.
    pub(super) fn answer_indeterminate_dispatch(
        &self,
        frame: DomainErrorFrame<'_>,
        error: &crate::runtime::router::RouteError,
        reply_claim: &crate::runtime::envelope::ReplyClaim,
    ) -> IngressDecision {
        obs::counter_inc(obs::METRIC_INGRESS_DOMAIN_DISPATCH_TIMEOUTS);
        // Every domain whose `deliver` can time out must be able to win this
        // race, not just Queue. Queue, Stream, RPC and Notice all block on an
        // actor reply, so each can have a terminal response in flight when the
        // dispatch deadline expires. Domains that never block simply never
        // contend for the claim, so taking it here is a no-op for them.
        if !reply_claim.try_claim() {
            warn!(
                session_id = frame.session_id,
                domain = frame.domain.as_str(),
                error = %error,
                outcome = "domain-response-won",
                "Ingress: domain dispatch timed out after its terminal response was claimed"
            );
            return IngressDecision::Accept;
        }
        frame.count_ended_call(Some("rpc_request_timeouts_total"));
        warn!(
            session_id = frame.session_id,
            domain = frame.domain.as_str(),
            error = %error,
            outcome = Self::dispatch_timeout_outcome(),
            "Ingress: domain dispatch timed out; answering with an indeterminate outcome"
        );
        self.send_domain_error_frame(
            frame,
            Self::timeout_error_code(frame.domain),
            "domain timeout: request outcome unknown, do not blindly retry",
        )
        .map_or_else(|decision| decision, |()| IngressDecision::Accept)
    }

    /// Reject a frame whose domain mailbox stayed full past the retry budget.
    ///
    /// The command was never enqueued, which makes this the one failure a
    /// client can safely re-send. Answering with a rejection frame preserves
    /// that: returning `IngressDecision::Backpressure` instead closes the
    /// connection at the transport, which turns a clean retryable rejection
    /// into an unknown outcome the caller dare not retry.
    pub(super) fn answer_exhausted_backpressure(
        &self,
        frame: DomainErrorFrame<'_>,
        retries: u64,
        backpressure_started_at: Instant,
    ) -> IngressDecision {
        Self::record_backpressure_exhausted(backpressure_started_at);
        frame.count_ended_call(Some(BACKPRESSURE_REJECTS));
        warn!(
            session_id = frame.session_id,
            domain = frame.domain.as_str(),
            retries = retries,
            waited_us = Self::elapsed_micros_u64(backpressure_started_at),
            "Ingress: domain dispatch backpressure"
        );
        self.send_domain_error_frame(
            frame,
            Self::backpressure_error_code(frame.domain),
            "domain at capacity: request was not accepted, retry with backoff",
        )
        .map_or_else(|decision| decision, |()| IngressDecision::Accept)
    }

    /// Decide what a frame that reports finished work becomes when the domain
    /// did not confirm it.
    ///
    /// The frame has no reply, so its sender is told nothing: an error frame of
    /// this type is not something a worker can decode.
    pub(super) fn settle_undelivered_completion(
        frame: DomainErrorFrame<'_>,
        error: &crate::runtime::router::RouteError,
        started_at: Instant,
    ) -> IngressDecision {
        let refused = Self::domain_dispatch_backpressured(error);
        warn!(
            session_id = frame.session_id,
            domain = frame.domain.as_str(),
            msg_type = frame.msg_type.as_u16(),
            waited_us = Self::elapsed_micros_u64(started_at),
            refused,
            error = %error,
            "Ingress: domain did not confirm a frame that finishes work"
        );
        if refused {
            // Only the domain knows who waits for this work. Ending the session
            // makes it answer them now instead of when they time out.
            Self::record_backpressure_exhausted(started_at);
            return IngressDecision::Close(
                "domain at capacity: finished work could not be accepted".to_string(),
            );
        }
        if Self::domain_dispatch_timed_out(error) {
            // The domain has the frame and handles it when it gets there.
            obs::counter_inc(obs::METRIC_INGRESS_DOMAIN_DISPATCH_TIMEOUTS);
        }
        IngressDecision::Accept
    }

    /// Answer a frame whose domain could not be reached at all.
    ///
    /// A dead actor, a panicked sink, an unroutable domain or a response that
    /// cannot be framed are all failures of THIS request. None is a client
    /// protocol violation, so none justifies destroying a multiplexed session
    /// and every other domain's in-flight work on it. Reported with the
    /// domain's BACKEND code, whose effect is indeterminate: the command may
    /// have partially applied (the actor died holding it) or can never succeed.
    pub(super) fn answer_unavailable_dispatch(
        &self,
        frame: DomainErrorFrame<'_>,
        error: &crate::runtime::router::RouteError,
        reply_claim: &crate::runtime::envelope::ReplyClaim,
    ) -> IngressDecision {
        error!(
            session_id = frame.session_id,
            domain = frame.domain.as_str(),
            error = %error,
            "Ingress: router.route failed for domain dispatch"
        );
        // A domain may have already claimed and routed its terminal response
        // before its actor/sink fails. The non-timeout error is not evidence
        // that no reply escaped; honor the same one-terminal claim as timeout.
        if !reply_claim.try_claim() {
            warn!(
                session_id = frame.session_id,
                domain = frame.domain.as_str(),
                error = %error,
                outcome = "domain-response-won",
                "Ingress: domain dispatch failed after its terminal response was claimed"
            );
            return IngressDecision::Accept;
        }
        frame.count_ended_call(None);
        self.send_domain_error_frame(
            frame,
            Self::unavailable_error_code(frame.domain),
            "domain unavailable: request could not be completed",
        )
        .map_or_else(|decision| decision, |()| IngressDecision::Accept)
    }
}
