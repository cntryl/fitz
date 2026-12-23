// LAYER: API
//! Checks what a frame names against what its session may use.

use super::domain_frame_dispatcher::DomainFrameDispatcher;
use super::{
    AuthorizationFailure, AuthorizationTargets, DispatchDomain, DomainDispatchRequest,
    IngressDecision,
};
use crate::api::request_telemetry;
use crate::observability as obs;
use fitz_core::observability::operation::record_routes;
use std::time::Instant;
use tracing::{debug, warn};

impl DomainFrameDispatcher {
    fn authorize_domain_targets(
        &self,
        session_id: u64,
        msg_type: crate::protocol::message::MessageType,
        domain: DispatchDomain,
        access: crate::auth::Access,
        targets: &AuthorizationTargets<'_>,
    ) -> Result<(), AuthorizationFailure> {
        let Some(actor_ref) = self.registry.session_actor(session_id) else {
            warn!(
                session_id = session_id,
                "Ingress: missing session actor for authorization"
            );
            return Err(AuthorizationFailure::MissingSessionActor);
        };

        let (auth_target, auth_target_count) = targets.span_target();

        let span = tracing::debug_span!(
            obs::SPAN_PERMISSION_CHECK,
            session_id = session_id,
            route = tracing::field::Empty,
            route_count = auth_target_count,
            access = ?access,
        );
        if record_routes() {
            span.record("route", tracing::field::display(auth_target));
        }
        let _span_guard = span.enter();
        let start = Instant::now();

        let (authorized, denied_route, denied_route_count) =
            targets.authorize(&actor_ref, access, domain);

        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            let elapsed_us = Self::elapsed_micros_u64(start);
            collector.histogram_observe_us(obs::METRIC_PERMISSION_CHECK_LATENCY, elapsed_us);
        }

        if !authorized {
            warn!(
                session_id = session_id,
                msg_type = msg_type.as_u16(),
                route = denied_route,
                route_count = denied_route_count,
                access = ?access,
                "Ingress: authorization DENIED"
            );

            if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
                collector.counter_inc(obs::METRIC_AUTH_FAILURES);
            }

            return Err(AuthorizationFailure::PermissionDenied);
        }

        Ok(())
    }

    pub(super) async fn authorize_and_dispatch_domain_frame(
        &self,
        dispatch: DomainDispatchRequest<'_>,
    ) -> Result<(), IngressDecision> {
        debug!(
            session_id = dispatch.session_id,
            msg_type = dispatch.msg_type.as_u16(),
            domain = dispatch.domain.as_str(),
            "Ingress: resolved domain for msg_type"
        );

        let auth_route_start = Instant::now();
        let targets = match Self::resolve_authorization_targets(
            dispatch.domain,
            dispatch.msg_type,
            dispatch.payload.as_bytes(),
            dispatch.policy,
        ) {
            Ok((targets, access)) => (targets, access),
            Err(error) => {
                warn!(
                    session_id = dispatch.session_id,
                    error = %error,
                    domain = dispatch.domain.as_str(),
                    "Ingress: failed to derive route for authorization"
                );
                return self.answer_unreadable_request(&dispatch, &error);
            }
        };
        let (targets, access) = targets;
        if record_routes() {
            if let Some(operation) = request_telemetry::current()
                .as_ref()
                .and_then(|context| context.operation.as_ref())
            {
                operation.record_route(targets.span_target().0);
            }
        }

        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            collector.histogram_observe_us(
                obs::METRIC_INGRESS_AUTH_ROUTE_LATENCY,
                Self::elapsed_micros_u64(auth_route_start),
            );
        }

        if let Err(failure) = self.authorize_domain_targets(
            dispatch.session_id,
            dispatch.msg_type,
            dispatch.domain,
            access,
            &targets,
        ) {
            return Err(match failure {
                AuthorizationFailure::MissingSessionActor => {
                    IngressDecision::Close("unauthorized: session actor missing".to_string())
                }
                AuthorizationFailure::PermissionDenied => self
                    .send_unauthorized_domain_response(&dispatch)
                    .map_or_else(|decision| decision, |()| IngressDecision::Accept),
            });
        }

        if !self.delivery_fits(&dispatch) {
            return self.answer_undeliverable_publish(&dispatch);
        }

        self.dispatch_domain_frame(dispatch).await
    }

    /// Whether subscribers can receive a `PUBLISH`.
    ///
    /// NOTIFY carries the `PUBLISH` body behind a subscription id, so a body
    /// close to the message limit makes a frame no session can be sent.
    fn delivery_fits(&self, dispatch: &DomainDispatchRequest<'_>) -> bool {
        const NOTICE_PUBLISH: u16 = 500;
        const SUBSCRIPTION_ID_BYTES: usize = 8;
        let overhead = crate::protocol::wire3::header::HEADER_LEN + SUBSCRIPTION_ID_BYTES;
        let limit = usize::try_from(self.max_message_bytes).unwrap_or(usize::MAX);
        dispatch.msg_type.as_u16() != NOTICE_PUBLISH
            || dispatch.payload.as_bytes().len() <= limit.saturating_sub(overhead)
    }
}
