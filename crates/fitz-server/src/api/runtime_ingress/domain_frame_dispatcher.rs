use super::blocking_domain_dispatch::{BlockingHandoffs, FrameRole, COMPLETION_WAIT};
use super::control_announcements::DrainAnnouncements;
use super::domain_error_answers::DomainErrorFrame;
use super::{
    ChannelId, DispatchDomain, DomainAuthorizationSpec, DomainDispatchPayload,
    DomainDispatchRequest, IngressDecision, RuntimeIngress,
};
use crate::api::request_telemetry;
use crate::observability as obs;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

#[derive(Clone, Copy)]
struct DomainDispatchBackpressurePolicy {
    wait_budget: Duration,
    retry_delay: Duration,
}

impl DomainDispatchBackpressurePolicy {
    fn for_role(role: FrameRole) -> Self {
        match role {
            FrameRole::Request => Self {
                wait_budget: Duration::from_millis(2),
                retry_delay: Duration::from_micros(50),
            },
            FrameRole::Completion => Self {
                wait_budget: COMPLETION_WAIT,
                retry_delay: Duration::from_millis(1),
            },
        }
    }

    fn within_budget(self, started_at: tokio::time::Instant) -> bool {
        started_at.elapsed() < self.wait_budget
    }

    async fn wait_before_retry(self) {
        tokio::time::sleep(self.retry_delay).await;
    }
}

pub(super) struct DomainFrameDispatcher {
    pub(super) router: Option<std::sync::Arc<crate::runtime::Router>>,
    pub(super) registry: super::session_registry::SessionRegistry,
    pub(super) auth_required: bool,
    pub(super) blocking_handoffs: BlockingHandoffs,
    /// The limit HELLO advertises: the largest message, header included, the
    /// transport accepts and the outbound sink frames.
    pub(super) max_message_bytes: u32,
    pub(super) registration_limits: crate::protocol::wire3::extensions::RegistrationLimits,
    pub(super) drain_announcements: std::sync::Arc<parking_lot::Mutex<DrainAnnouncements>>,
}

impl RuntimeIngress {
    pub(super) fn domain_frame_dispatcher(&self) -> &DomainFrameDispatcher {
        &self.dispatcher
    }
}

impl DomainFrameDispatcher {
    /// Record the service name a client reported in CONNECT.
    pub(super) fn apply_service_name(&self, session_id: u64, service_name: &str) {
        let Some(session) = self.registry.session(session_id) else {
            return;
        };
        session.metadata.set_service_name(service_name.to_owned());
        if let Some(admin_read_model) = &self.registry.admin_read_model {
            admin_read_model.record_session_update(&session);
        }
    }

    pub(super) fn dispatch_timeout_outcome() -> &'static str {
        "indeterminate"
    }

    pub(super) fn elapsed_micros_u64(start: Instant) -> u64 {
        u64::try_from(start.elapsed().as_micros().min(u128::from(u64::MAX))).unwrap_or(u64::MAX)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn dispatch_if_domain(
        &self,
        session_id: u64,
        channel_id: ChannelId,
        route_family: crate::runtime::routing::RouteFamily,
        msg_type: crate::protocol::message::MessageType,
        payload: DomainDispatchPayload<'_>,
        labels: crate::protocol::wire2::header::HeaderLabels,
        received_at: Instant,
    ) -> Result<(), IngressDecision> {
        let Some(router) = &self.router else {
            return Ok(());
        };

        // CONNECT is consumed by the session authenticator and is not a
        // domain message. Every other client message must be present in the
        // exact protocol manifest.
        if msg_type == crate::protocol::message::MessageType::CONNECT {
            return Ok(());
        }

        match Self::domain_dispatch_for_msg_type(msg_type) {
            Err(reason) => {
                warn!(
                    session_id = session_id,
                    msg_type = msg_type.as_u16(),
                    reason = reason,
                    "Ingress: client sent server-to-client-only message type"
                );
                Err(IngressDecision::Close(reason.to_string()))
            }
            Ok(Some(spec)) => {
                let dispatch = DomainDispatchRequest {
                    router,
                    session_id,
                    channel_id,
                    route_family,
                    domain: spec.domain,
                    policy: spec.policy,
                    msg_type,
                    payload,
                    correlation: labels.correlation,
                    flags: labels.flags,
                    extensions: labels.extensions,
                    stream_gap_seq: labels.stream_gap_seq,
                    received_at,
                };
                self.authorize_and_dispatch_domain_frame(dispatch).await
            }
            Ok(None) => Err(IngressDecision::Close(format!(
                "unsupported message type: {}",
                msg_type.as_u16()
            ))),
        }
    }

    pub(super) fn domain_dispatch_for_msg_type(
        msg_type: crate::protocol::message::MessageType,
    ) -> Result<Option<DomainAuthorizationSpec>, &'static str> {
        crate::api::runtime_ingress::domain_registry::IngressDomainPolicy::dispatch_spec_for_msg_type(
            msg_type,
        )
    }

    pub(super) fn cached_session_inbox_route(
        &self,
        session_id: u64,
    ) -> crate::runtime::routing::Route {
        self.registry.cached_inbox_route(session_id)
    }

    pub(super) fn domain_dispatch_backpressured(
        error: &crate::runtime::router::RouteError,
    ) -> bool {
        matches!(
            error,
            crate::runtime::router::RouteError::DeliveryFailed(
                _,
                crate::runtime::router::DeliveryError::MailboxFull { .. }
                    | crate::runtime::router::DeliveryError::HighLaneFull { .. },
            )
        )
    }

    /// Whether the destination was alive but did not answer before its
    /// deadline - meaning the command was accepted and may still run.
    pub(super) fn domain_dispatch_timed_out(error: &crate::runtime::router::RouteError) -> bool {
        matches!(
            error,
            crate::runtime::router::RouteError::DeliveryFailed(
                _,
                crate::runtime::router::DeliveryError::Timeout,
            )
        )
    }

    fn record_backpressure_retry() {
        obs::counter_inc(obs::METRIC_INGRESS_DOMAIN_BACKPRESSURE_RETRIES);
    }

    fn record_backpressure_accepted(started_at: Instant, retries: u64) {
        if retries == 0 {
            return;
        }

        obs::counter_inc(obs::METRIC_INGRESS_DOMAIN_BACKPRESSURE_ACCEPTED);
        obs::histogram_observe_us(
            obs::METRIC_INGRESS_DOMAIN_BACKPRESSURE_WAIT_LATENCY,
            Self::elapsed_micros_u64(started_at),
        );
    }

    pub(super) fn record_backpressure_exhausted(started_at: Instant) {
        obs::counter_inc(obs::METRIC_INGRESS_DOMAIN_BACKPRESSURE_EXHAUSTED);
        obs::histogram_observe_us(
            obs::METRIC_INGRESS_DOMAIN_BACKPRESSURE_WAIT_LATENCY,
            Self::elapsed_micros_u64(started_at),
        );
    }

    /// Resolve the destination, reply source, and descriptor for one dispatch.
    fn dispatch_addressing(
        &self,
        session_id: u64,
        route_family: crate::runtime::routing::RouteFamily,
        domain: DispatchDomain,
    ) -> (
        crate::runtime::routing::RouteAddress,
        crate::runtime::routing::RouteAddress,
        &'static crate::api::runtime_ingress::domain_registry::IngressDomainDescriptor,
    ) {
        let addr = crate::runtime::routing::RouteAddress::new(
            route_family,
            domain.inbound_route().clone(),
        );
        let source = crate::runtime::routing::RouteAddress::new(
            route_family,
            self.cached_session_inbox_route(session_id),
        );
        let descriptor = super::types_and_helpers::ingress_descriptor(domain);
        (addr, source, descriptor)
    }

    fn record_dispatch_latency(started_at: Instant) {
        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            collector.histogram_observe_us(
                obs::METRIC_INGRESS_DOMAIN_DISPATCH_LATENCY,
                Self::elapsed_micros_u64(started_at),
            );
        }
    }

    pub(super) async fn dispatch_domain_frame(
        &self,
        dispatch: DomainDispatchRequest<'_>,
    ) -> Result<(), IngressDecision> {
        let error_frame = DomainErrorFrame::for_dispatch(&dispatch);
        let DomainDispatchRequest {
            router,
            session_id,
            channel_id,
            route_family,
            domain,
            policy: _,
            msg_type,
            payload,
            correlation,
            flags,
            extensions,
            stream_gap_seq,
            received_at,
        } = dispatch;
        let (addr, source, descriptor) = self.dispatch_addressing(session_id, route_family, domain);
        let dispatch_payload = payload.into_dispatch_bytes();
        let role = FrameRole::of(domain, msg_type.as_u16(), &dispatch_payload);
        // Transport/session queueing consumes an RPC deadline, but admission
        // retries get their own budget starting when dispatch begins.
        let backpressure_started_at = Instant::now();
        // Use the same clock for the retry budget and every async wait.
        let retry_started_at = tokio::time::Instant::now();
        let mut retries = 0_u64;
        let policy = DomainDispatchBackpressurePolicy::for_role(role);

        loop {
            let mut envelope =
                descriptor.build_request_envelope(crate::dispatch::DomainEnvelopeBuildRequest {
                    session_id,
                    channel_id,
                    route_family,
                    msg_type,
                    payload: dispatch_payload.clone(),
                    source: source.clone(),
                    destination: addr.clone(),
                    correlation,
                    ack_requested: flags.is_ack_requested(),
                    extensions,
                    stream_gap_seq,
                    received_at,
                });
            request_telemetry::hand_off(&mut envelope);
            if msg_type.as_u16() == 303 {
                crate::api::buffer_budget::hand_off(&mut envelope);
            }
            let reply_claim = envelope.reply_claim();

            debug!(
                session_id = session_id,
                domain = domain.as_str(),
                msg_type = msg_type.as_u16(),
                route = %addr,
                source = ?source,
                "Ingress: routing envelope to domain"
            );

            let dispatch_start = Instant::now();
            let dispatch_result = self
                .route_client_domain(router, domain, role, envelope, retry_started_at)
                .await;
            Self::record_dispatch_latency(dispatch_start);

            match dispatch_result {
                Ok(()) => {
                    Self::record_backpressure_accepted(backpressure_started_at, retries);
                    return Ok(());
                }
                // Always allow one retry. The budget bounds how long ingress
                // keeps trying, but a mailbox that was full for a microsecond
                // should not turn into a rejection just because this task was
                // descheduled past the budget between the two attempts.
                Err(error)
                    if Self::domain_dispatch_backpressured(&error)
                        && (retries == 0 || policy.within_budget(retry_started_at)) =>
                {
                    retries = retries.saturating_add(1);
                    Self::record_backpressure_retry();
                    policy.wait_before_retry().await;
                }
                Err(error) if role == FrameRole::Completion => {
                    return Err(Self::settle_undelivered_completion(
                        error_frame,
                        &error,
                        backpressure_started_at,
                    ));
                }
                Err(error) if Self::domain_dispatch_backpressured(&error) => {
                    return Err(self.answer_exhausted_backpressure(
                        error_frame,
                        retries,
                        backpressure_started_at,
                    ));
                }
                Err(error) if Self::domain_dispatch_timed_out(&error) => {
                    return Err(self.answer_indeterminate_dispatch(
                        error_frame,
                        &error,
                        &reply_claim,
                    ));
                }
                Err(error) => {
                    return Err(self.answer_unavailable_dispatch(
                        error_frame,
                        &error,
                        &reply_claim,
                    ));
                }
            }
        }
    }
}
