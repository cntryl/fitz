use super::{RuntimeIngress, SessionEvent, SessionInfo};
use crate::domains::stream::StreamSubscriptionLimits;
use crate::protocol::wire3::extensions::RegistrationLimits;
use dashmap::DashMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

fn advertised_registration_limits(stream: StreamSubscriptionLimits) -> RegistrationLimits {
    use fitz_core::domains::subscription_state::{
        MAX_TOTAL_REGISTRATIONS_PER_SESSION, MAX_WILDCARD_REGISTRATIONS_PER_SESSION,
    };
    RegistrationLimits {
        non_stream_total_per_session: u32::try_from(MAX_TOTAL_REGISTRATIONS_PER_SESSION)
            .expect("fixed registration limit fits in u32"),
        non_stream_wildcards_per_session: u32::try_from(MAX_WILDCARD_REGISTRATIONS_PER_SESSION)
            .expect("fixed wildcard registration limit fits in u32"),
        stream_total_per_session: u64::try_from(stream.max_per_session()).unwrap_or(u64::MAX),
        stream_shared_budget_bytes: u64::try_from(stream.budget_bytes()).unwrap_or(u64::MAX),
    }
}

impl RuntimeIngress {
    /// Create a new ingress implementation
    #[must_use]
    pub fn new(auth_required: bool) -> Self {
        let registry = super::session_registry::SessionRegistry {
            accepting_sessions: Arc::new(AtomicBool::new(true)),
            sessions: Arc::new(DashMap::new()),
            session_actors: Arc::new(DashMap::new()),
            session_inbox_routes: Arc::new(DashMap::new()),
            closing_sessions: Arc::new(DashMap::new()),
            connecting_sessions: Arc::new(dashmap::DashSet::new()),
            event_handler: None,
            admin_read_model: None,
            auth_required,
        };
        let authenticator = super::session_authenticator::SessionAuthenticator {
            registry: registry.clone(),
            route_families: Arc::new(std::iter::once(1).collect()),
            auth_required,
            auth_config: None,
            workload_identity: None,
            auth_claims_config: crate::auth::AuthClaimsConfig::default(),
            route_family_resolver: crate::auth::RouteFamilyResolverConfig::default(),
            connect_diagnostics_budget: Arc::default(),
            router: None,
        };
        let cleanup = super::session_cleanup_coordinator::SessionCleanupCoordinator {
            pending_session_cleanups: Arc::new(DashMap::new()),
            inflight_session_cleanups: DashMap::new(),
            cleanup_wake: Arc::new(tokio::sync::Notify::new()),
            cleanup_worker_started: Arc::new(AtomicBool::new(false)),
            cleanup_shutdown: Arc::new(std::sync::atomic::AtomicU8::new(0)),
            reservations: Arc::new(DashMap::new()),
            reservation_capacity: Arc::new(tokio::sync::Semaphore::new(10_000)),
            permanently_failed: Arc::new(AtomicBool::new(false)),
            failure_reports: std::sync::atomic::AtomicU64::new(0),
            cleanup_permits: Arc::new(tokio::sync::Semaphore::new(
                super::session_cleanup_coordinator::SESSION_CLEANUP_CONCURRENCY,
            )),
            router: None,
        };
        let dispatcher = super::domain_frame_dispatcher::DomainFrameDispatcher {
            router: None,
            registry: registry.clone(),
            auth_required,
            stream_dispatch_permits: Arc::new(tokio::sync::Semaphore::new(
                super::domain_frame_dispatcher::BLOCKING_DOMAIN_DISPATCH_CONCURRENCY,
            )),
            queue_dispatch_permits: Arc::new(tokio::sync::Semaphore::new(
                super::domain_frame_dispatcher::BLOCKING_DOMAIN_DISPATCH_CONCURRENCY,
            )),
            rpc_dispatch_permits: Arc::new(tokio::sync::Semaphore::new(
                super::domain_frame_dispatcher::BLOCKING_DOMAIN_DISPATCH_CONCURRENCY,
            )),
            notice_dispatch_permits: Arc::new(tokio::sync::Semaphore::new(
                super::domain_frame_dispatcher::BLOCKING_DOMAIN_DISPATCH_CONCURRENCY,
            )),
            queue_family_dispatch: Arc::new(DashMap::new()),
            max_message_bytes: crate::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES,
            registration_limits: advertised_registration_limits(StreamSubscriptionLimits::default()),
            drain_announcements: Arc::new(parking_lot::Mutex::new(
                super::domain_frame_dispatcher::DrainAnnouncements::default(),
            )),
        };
        Self {
            registry,
            authenticator,
            cleanup,
            dispatcher,
        }
    }

    pub(crate) fn with_cleanup_capacity(mut self, capacity: usize) -> Self {
        self.cleanup.reservation_capacity = Arc::new(tokio::sync::Semaphore::new(capacity));
        self
    }

    pub(crate) fn cleanup_permanently_failed(&self) -> bool {
        self.cleanup
            .permanently_failed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Set the event handler for session events
    ///
    /// The handler is called for each session lifecycle event (open, frame, close).
    #[must_use]
    pub fn with_event_handler<F>(mut self, handler: F) -> Self
    where
        F: Fn(SessionEvent) + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        self.registry.event_handler = Some(handler.clone());
        self.authenticator.registry.event_handler = Some(handler.clone());
        self.dispatcher.registry.event_handler = Some(handler);
        self
    }

    /// Attach a router reference for dispatching frames directly from ingress
    #[must_use]
    pub fn with_router(mut self, router: Arc<crate::runtime::Router>) -> Self {
        self.cleanup.router = Some(router.clone());
        self.authenticator.router = Some(router.clone());
        self.dispatcher.router = Some(router);
        self
    }

    /// Advertise `max_message_bytes` in HELLO. Must match the transport's
    /// frame limit, or clients would be told a size the broker then refuses.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: u32) -> Self {
        self.dispatcher.max_message_bytes = max_message_bytes;
        self
    }

    pub(crate) fn with_stream_subscription_limits(
        mut self,
        limits: StreamSubscriptionLimits,
    ) -> Self {
        self.dispatcher.registration_limits = advertised_registration_limits(limits);
        self
    }

    #[must_use]
    pub fn with_admin_read_model(
        mut self,
        admin_read_model: Arc<crate::control::admin::read_model::AdminReadModel>,
    ) -> Self {
        self.registry.admin_read_model = Some(admin_read_model.clone());
        self.authenticator.registry.admin_read_model = Some(admin_read_model.clone());
        self.dispatcher.registry.admin_read_model = Some(admin_read_model);
        self
    }

    #[must_use]
    pub fn with_auth_config(mut self, auth_config: crate::auth::AuthConfig) -> Self {
        self.authenticator.auth_config = Some(auth_config);
        self
    }

    pub(crate) fn with_workload_identity(
        mut self,
        trust: Option<Arc<crate::api::workload_identity::WorkloadIdentityTrust>>,
    ) -> Self {
        self.authenticator.workload_identity = trust;
        self
    }

    #[must_use]
    pub fn with_auth_claims_config(
        mut self,
        auth_claims_config: crate::auth::AuthClaimsConfig,
    ) -> Self {
        self.authenticator.auth_claims_config = auth_claims_config;
        self
    }

    #[must_use]
    pub fn with_route_family_resolver(
        mut self,
        route_family_resolver: crate::auth::RouteFamilyResolverConfig,
    ) -> Self {
        self.authenticator.route_family_resolver = route_family_resolver;
        self
    }

    #[cfg(test)]
    pub(super) fn with_route_family_map(mut self, mappings: &[(&str, u32)]) -> Self {
        self.authenticator.route_family_resolver =
            crate::auth::RouteFamilyResolverConfig::from_mappings(
                crate::auth::DEFAULT_ROUTE_FAMILY_CLAIM,
                mappings
                    .iter()
                    .map(|(identity, family)| (*identity, *family)),
            );
        self
    }

    #[must_use]
    pub fn with_route_families(mut self, route_families: &[u32]) -> Self {
        self.authenticator.route_families = Arc::new(route_families.iter().copied().collect());
        self
    }

    /// Get a clone of the session actor for authorization checks
    #[must_use]
    pub fn get_session_actor(
        &self,
        session_id: u64,
    ) -> Option<crate::session::actor::SessionActor> {
        self.session_registry().session_actor(session_id)
    }

    /// Get a session by ID
    #[must_use]
    pub fn get_session(&self, session_id: u64) -> Option<SessionInfo> {
        self.session_registry().session(session_id)
    }

    /// Get all active sessions
    #[must_use]
    pub fn active_sessions(&self) -> Vec<SessionInfo> {
        self.session_registry().active_sessions()
    }

    pub(crate) fn active_sessions_bounded(&self, limit: usize) -> (Vec<SessionInfo>, bool) {
        self.session_registry().active_sessions_bounded(limit)
    }

    pub(crate) fn active_sessions_bounded_for_family(
        &self,
        family: u64,
        limit: usize,
        max_examined: usize,
    ) -> (Vec<SessionInfo>, bool) {
        self.session_registry().active_sessions_bounded_for_family(
            Some(family),
            limit,
            max_examined,
        )
    }

    /// Get session count
    /// Send GOAWAY to every live session: the planned drain, a forced close,
    /// or a changed limit, with the grace the client has to reconnect.
    pub fn announce_goaway(&self, code: u16, grace_ms: u32, reason: &str) {
        self.dispatcher.announce_goaway(code, grace_ms, reason);
    }

    #[must_use]
    pub fn session_count(&self) -> usize {
        self.session_registry().session_count()
    }

    /// Drain the dedicated cleanup worker before runtime teardown.
    pub async fn drain_session_cleanups(&self) {
        self.drain_cleanup_tickets().await;
    }
}
