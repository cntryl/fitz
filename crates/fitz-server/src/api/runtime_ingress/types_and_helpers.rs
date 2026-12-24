// LAYER: API
// Ingress trait and reference implementation for the async to sync boundary
//
// # Purpose
//
// This module defines the async `Ingress` trait (the single async/sync boundary)
// and provides a reference implementation `RuntimeIngress` for session lifecycle
// management and event dispatching.
//
// # Design
//
// - **Trait definition** and **reference impl** live together to make the boundary
//   explicit and easy to review.
// - **API** (`api/tcp.rs`, `api/ws/mod.rs`) consumes this trait.
// - **Other session helpers** remain in their respective modules.

use super::{debug, Bytes, ChannelId, CloseReason, Cow, DispatchDomain, SessionInfo};

#[cfg(test)]
pub(super) fn dispatch_session_cleanup(
    router: &crate::runtime::Router,
    route_family: crate::runtime::routing::RouteFamily,
    session_id: u64,
) -> Vec<DispatchDomain> {
    dispatch_session_cleanup_for_domains(
        router,
        route_family,
        session_id,
        &crate::runtime::DomainKind::SESSION_CLEANUP_ORDER,
    )
}

#[cfg(test)]
pub(super) fn dispatch_session_cleanup_for_domains(
    router: &crate::runtime::Router,
    route_family: crate::runtime::routing::RouteFamily,
    session_id: u64,
    domains: &[DispatchDomain],
) -> Vec<DispatchDomain> {
    dispatch_session_cleanup_outcome(router, route_family, session_id, domains).0
}

pub(super) fn dispatch_session_cleanup_outcome(
    router: &crate::runtime::Router,
    route_family: crate::runtime::routing::RouteFamily,
    session_id: u64,
    domains: &[DispatchDomain],
) -> (Vec<DispatchDomain>, bool) {
    let cleanup = crate::runtime::SessionCleanup { session_id };
    let mut failed_domains = Vec::new();
    let mut permanent = false;

    for &domain in domains {
        let cleanup_addr =
            crate::runtime::routing::RouteAddress::new(route_family, domain.cleanup_route());
        let cleanup_envelope = crate::runtime::Envelope::new(cleanup_addr, cleanup.clone());

        // Cleanup rides the bounded control lane, ahead of normal work.
        if let Err(error) = router.route_high_priority(cleanup_envelope) {
            permanent |= matches!(
                error,
                crate::runtime::router::RouteError::RouteNotFound(_)
                    | crate::runtime::router::RouteError::DeliveryFailed(
                        _,
                        crate::runtime::DeliveryError::ActorStopped
                            | crate::runtime::DeliveryError::SinkPanicked
                            | crate::runtime::DeliveryError::InvalidPayload { .. }
                            | crate::runtime::DeliveryError::UnsupportedPayload
                    )
            );
            debug!(
                session_id = session_id,
                route_family = route_family.id(),
                domain = domain.as_str(),
                error = %error,
                "Ingress: session cleanup delivery failed"
            );
            failed_domains.push(domain);
        }
    }

    (failed_domains, permanent)
}

pub(super) fn extract_auth_route_for_domain(
    domain: DispatchDomain,
    msg_type: u16,
    payload: &[u8],
) -> Result<Option<Cow<'_, str>>, String> {
    let descriptor =
        crate::api::runtime_ingress::domain_registry::IngressDomainPolicy::descriptor_for_domain(
            domain,
        );
    let Some(route) = descriptor.extract_auth_route(msg_type, payload)? else {
        return Ok(None);
    };
    if is_pattern_authorization_target(domain, msg_type, route.as_ref()) {
        // Scheme, depth, and the exact-only rule all come from the domain
        // descriptor, so ingress authorization and the domain sink cannot
        // accept different pattern languages (routing-design.md §4).
        domain
            .descriptor()
            .compile_registration_pattern(route.as_ref())?;
    }
    Ok(Some(route))
}

pub(super) fn is_subscription_registration_message(domain: DispatchDomain, msg_type: u16) -> bool {
    is_subscription_registration(domain, msg_type)
}

pub(super) fn is_pattern_authorization_target(
    domain: DispatchDomain,
    msg_type: u16,
    target: &str,
) -> bool {
    is_subscription_registration_message(domain, msg_type)
        || (ingress_descriptor(domain).is_wildcard_selector(msg_type) && target.contains('*'))
}

fn is_subscription_registration(domain: DispatchDomain, msg_type: u16) -> bool {
    ingress_descriptor(domain).is_pattern_registration(msg_type)
}

pub(super) fn ingress_descriptor(
    domain: DispatchDomain,
) -> &'static crate::api::runtime_ingress::domain_registry::IngressDomainDescriptor {
    crate::api::runtime_ingress::domain_registry::IngressDomainPolicy::descriptor_for_domain(domain)
}

impl super::domain_frame_dispatcher::DomainFrameDispatcher {
    fn derive_auth_route_for_frame(
        domain: DispatchDomain,
        msg_type: crate::protocol::message::MessageType,
        payload: &[u8],
    ) -> Result<Option<Cow<'_, str>>, String> {
        extract_auth_route_for_domain(domain, msg_type.as_u16(), payload).and_then(|route| {
            route
                .map(|route| {
                    let manifest_entry = crate::protocol::manifest::client_entry(msg_type)
                        .map_err(str::to_string)?;
                    if let Some(required_scheme) = manifest_entry.route_scheme {
                        let required_prefix = format!("{required_scheme}://");
                        if !route.starts_with(&required_prefix) {
                            return Err(format!(
                                "message {} requires {required_scheme} route scheme",
                                msg_type.as_u16()
                            ));
                        }
                    }
                    Ok(route)
                })
                .transpose()
        })
    }

    pub(super) fn resolve_authorization_targets(
        domain: DispatchDomain,
        msg_type: crate::protocol::message::MessageType,
        payload: &[u8],
        policy: AuthorizationPolicy,
    ) -> Result<(AuthorizationTargets<'_>, crate::auth::Access), String> {
        match policy {
            AuthorizationPolicy::SessionOwned => Ok((
                AuthorizationTargets::SessionOwned,
                crate::auth::Access::Read,
            )),
            AuthorizationPolicy::WildcardScoped(access) => Ok((
                AuthorizationTargets::Single(Cow::Borrowed(domain.wildcard_route())),
                access,
            )),
            AuthorizationPolicy::KvBeginModeScoped => {
                let access = Self::kv_begin_access(payload)?;
                let route = Self::derive_auth_route_for_frame(domain, msg_type, payload)?
                    .ok_or_else(|| "KV BEGIN authorization route missing".to_string())?;
                Ok((AuthorizationTargets::Single(route), access))
            }
            AuthorizationPolicy::MultiRouteScoped(access) => {
                let routes = ingress_descriptor(domain)
                    .extract_multi_route_auth(msg_type.as_u16(), payload)?;
                Ok((AuthorizationTargets::Multiple(routes), access))
            }
            AuthorizationPolicy::RouteScoped(access) => {
                let target = Self::derive_auth_route_for_frame(domain, msg_type, payload)?
                    .ok_or_else(|| {
                        format!(
                            "{} route-scoped authorization route missing",
                            domain.as_str()
                        )
                    })?;
                let target = if is_pattern_authorization_target(
                    domain,
                    msg_type.as_u16(),
                    target.as_ref(),
                ) {
                    AuthorizationTargets::Registration(target)
                } else {
                    AuthorizationTargets::Single(target)
                };
                Ok((target, access))
            }
        }
    }

    /// Authorize BEGIN by the mode the KV codec itself decodes, so ingress can
    /// never admit a BEGIN the domain would reject as malformed.
    fn kv_begin_access(payload: &[u8]) -> Result<crate::auth::Access, String> {
        Ok(match crate::protocol::kv_codec::begin_mode(payload)? {
            crate::domains::kv::TxMode::ReadOnly => crate::auth::Access::Read,
            crate::domains::kv::TxMode::ReadWrite => crate::auth::Access::Write,
        })
    }
}

pub(super) enum AuthorizationTargets<'a> {
    SessionOwned,
    Single(Cow<'a, str>),
    Registration(Cow<'a, str>),
    Multiple(Vec<Cow<'a, str>>),
}

pub(super) enum DomainDispatchPayload<'a> {
    Owned(Bytes),
    Shared(&'a Bytes),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AuthorizationPolicy {
    RouteScoped(crate::auth::Access),
    WildcardScoped(crate::auth::Access),
    SessionOwned,
    KvBeginModeScoped,
    MultiRouteScoped(crate::auth::Access),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DomainAuthorizationSpec {
    pub(super) domain: DispatchDomain,
    pub(super) policy: AuthorizationPolicy,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum AuthorizationFailure {
    MissingSessionActor,
    PermissionDenied,
}

pub(super) struct DomainDispatchRequest<'a> {
    pub(super) router: &'a crate::runtime::Router,
    pub(super) session_id: u64,
    pub(super) channel_id: ChannelId,
    pub(super) route_family: crate::runtime::routing::RouteFamily,
    pub(super) domain: DispatchDomain,
    pub(super) policy: AuthorizationPolicy,
    pub(super) msg_type: crate::protocol::message::MessageType,
    pub(super) payload: DomainDispatchPayload<'a>,
    /// Correlation the client attached to this request, echoed onto every
    /// frame answering it - including ingress-synthesized errors.
    pub(super) correlation: Option<std::num::NonZeroU64>,
    /// Header flags the client set on this request.
    pub(super) flags: crate::protocol::wire2::header::HeaderFlags,
    pub(super) extensions: crate::protocol::wire3::extensions::KnownFields,
    pub(super) stream_gap_seq: bool,
    pub(super) received_at: std::time::Instant,
}

#[derive(Clone, Debug)]
pub(super) struct PendingSessionCleanup {
    pub(super) route_family: crate::runtime::routing::RouteFamily,
    pub(super) pending_domains: Vec<DispatchDomain>,
    pub(super) created_at: std::time::Instant,
    pub(super) attempts: u32,
}

impl AuthorizationTargets<'_> {
    /// Whether a request names nothing but a scheme. No grant is about such a
    /// route, so a permission denial would hide what is wrong with it.
    pub(super) fn include_an_empty_route(&self) -> bool {
        let is_empty = |route: &Cow<'_, str>| {
            route
                .split_once("://")
                .is_some_and(|(_, path)| path.is_empty())
        };
        match self {
            Self::SessionOwned => false,
            Self::Single(route) | Self::Registration(route) => is_empty(route),
            Self::Multiple(routes) => routes.iter().any(is_empty),
        }
    }

    pub(super) fn span_target(&self) -> (&str, usize) {
        match self {
            Self::SessionOwned => ("<session-owned>", 1),
            Self::Single(route) | Self::Registration(route) => (route.as_ref(), 1),
            Self::Multiple(routes) => (
                routes
                    .first()
                    .map_or("<session-owned>", |route| route.as_ref()),
                routes.len(),
            ),
        }
    }

    pub(super) fn authorize(
        &self,
        actor_ref: &crate::session::actor::SessionActor,
        access: crate::auth::Access,
        domain: DispatchDomain,
    ) -> (bool, &str, usize) {
        let wildcard_route = domain.wildcard_route();
        match self {
            Self::SessionOwned => (actor_ref.authorize_session_owned(), "<session-owned>", 1),
            Self::Single(route) => {
                let route = route.as_ref();
                (actor_ref.authorize_route(route, access), route, 1)
            }
            Self::Registration(route) => {
                let route = route.as_ref();
                let pattern = crate::runtime::matcher::Pattern::new(route);
                // A domain restricted to one concrete depth (Lease's
                // CanMatch(3), e.g.) must compare grant and requested
                // selector over that same fixed depth, not the unrestricted
                // `*`/`**` grammar — otherwise a bare `**` alias reads as a
                // strict superset of every literal-or-`*` grant at that
                // depth and a covering grant is wrongly denied
                // (routing-design.md §4).
                let authorized = match domain.descriptor().registration_depth {
                    crate::runtime::matcher::PatternDepth::CanMatch(depth) => {
                        actor_ref.authorize_registration_pattern_at_depth(&pattern, access, depth)
                    }
                    crate::runtime::matcher::PatternDepth::Flexible => {
                        actor_ref.authorize_registration_pattern(&pattern, access)
                    }
                };
                (authorized, route, 1)
            }
            Self::Multiple(routes) => {
                let authorized = routes
                    .iter()
                    .all(|route| actor_ref.authorize_route(route.as_ref(), access));
                (
                    authorized,
                    routes
                        .first()
                        .map_or(wildcard_route, |route| route.as_ref()),
                    routes.len(),
                )
            }
        }
    }
}

impl DomainDispatchPayload<'_> {
    pub(super) fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Owned(bytes) => bytes.as_ref(),
            Self::Shared(bytes) => bytes.as_ref(),
        }
    }

    pub(super) fn into_dispatch_bytes(self) -> Bytes {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Shared(bytes) => bytes.clone(),
        }
    }
}

/// Outcome from the runtime for a single protocol message
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngressDecision {
    Accept,
    Close(String),
    Backpressure,
}

/// Trait implemented by the session layer to consume transport frames
#[async_trait::async_trait]
pub trait Ingress: Send + Sync {
    /// Called when transport opens a new session
    async fn on_open(&self, session: SessionInfo) -> Result<u64, String>;

    /// Called for every demultiplexed channel message.
    ///
    /// `correlation` is the client-generated identifier from the message
    /// header, when the client labelled the request. Header flags reach an
    /// implementation only through [`Self::on_frame_received_at`].
    async fn on_frame(
        &self,
        session_id: u64,
        channel_id: ChannelId,
        msg_type: crate::protocol::message::MessageType,
        message_payload: Bytes,
        correlation: Option<std::num::NonZeroU64>,
    ) -> IngressDecision;

    /// Refuse a malformed `CONNECT` header: answer `CONNECT_REJECTED` with
    /// protocol `BAD_REQUEST`, then close. The default only closes.
    fn reject_connect(&self, _session_id: u64, reason: &str) -> IngressDecision {
        IngressDecision::Close(format!("connect rejected: {reason}"))
    }

    /// Called with the transport's monotonic receive time for this message.
    ///
    /// Existing implementations can keep implementing [`Self::on_frame`].
    /// Transports use this hook to preserve the stamp through session queueing,
    /// decoding, authentication, and retries.
    async fn on_frame_received_at(
        &self,
        session_id: u64,
        channel_id: ChannelId,
        msg_type: crate::protocol::message::MessageType,
        message_payload: Bytes,
        labels: crate::protocol::wire2::header::HeaderLabels,
        _received_at: std::time::Instant,
    ) -> IngressDecision {
        self.on_frame(
            session_id,
            channel_id,
            msg_type,
            message_payload,
            labels.correlation,
        )
        .await
    }

    /// Get current session info for transports that need to observe auth-driven updates.
    fn get_session_info(&self, session_id: u64) -> Option<SessionInfo>;

    /// Get the current route family for a session without cloning full session metadata.
    fn get_route_family(&self, session_id: u64) -> Option<crate::runtime::routing::RouteFamily> {
        self.get_session_info(session_id)
            .map(|session| session.route_family)
    }

    /// Record that the transport accepted a frame from the wire for this session.
    fn record_frame_received(&self, session_id: u64);

    /// Record that the transport wrote a frame to the wire for this session.
    fn record_frame_sent(&self, session_id: u64);

    /// Called when the transport closes the connection
    async fn on_close(&self, session_id: u64, reason: CloseReason);
}

/// Session frame message for dispatching to domain handlers
#[derive(Debug, Clone)]
pub struct SessionFrame {
    pub session_id: u64,
    pub channel_id: ChannelId,
    pub payload: Bytes,
}

/// Session lifecycle event
#[derive(Debug, Clone)]
pub enum SessionEvent {
    Open(u64, SessionInfo),
    Frame(SessionFrame),
    Close(u64, CloseReason),
}

/// Ingress implementation with session tracking
///
/// This reference implementation tracks active sessions and can route
/// frame events to event handlers. It's designed to be embedded in
/// a runtime dispatcher or session manager.
pub struct RuntimeIngress {
    pub(super) registry: super::session_registry::SessionRegistry,
    pub(super) authenticator: super::session_authenticator::SessionAuthenticator,
    pub(super) cleanup: super::session_cleanup_coordinator::SessionCleanupCoordinator,
    pub(super) dispatcher: super::domain_frame_dispatcher::DomainFrameDispatcher,
}
