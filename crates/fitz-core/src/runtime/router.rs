// LAYER: RUNTIME
//! Message routing and delivery infrastructure
//!
//! This module defines the routing layer that sits between message producers
//! and actor mailboxes. The router uses a trait-based sink interface to avoid
//! circular dependencies between the transport and runtime layers.
//!
//! # Architecture
//!
//! ```text
//! [Actor/Client]
//!       ↓
//!   Envelope
//!       ↓
//!    Router  ──→  MailboxSink (trait)
//!                      ↑
//!                      │ implements
//!                      │
//!                  Mailbox (runtime)
//! ```
//!
//! # Design Principles
//!
//! 1. **Narrow Interface**: Router depends only on `MailboxSink` trait, not concrete types
//! 2. **No Runtime Dependency**: Transport layer never imports runtime types
//! 3. **Best-Effort Delivery**: Router does not guarantee delivery or retry
//! 4. **In-Process Only**: No network transparency (future work)
//!
//! # Invariants
//!
//! - Routing is synchronous and fails fast
//! - Unknown destinations are dropped (logged at debug level)
//! - Sink implementations handle backpressure
//! - Router is thread-safe and cloneable
//! - Route families are strictly isolated (no cross-family routing)

use super::reply_wait::{DeliveryReceipt, DeliveryReply};
use crate::observability as obs;
use crate::runtime::envelope::Envelope;
use crate::runtime::routing::RouteAddress;
use dashmap::DashMap;
use rustc_hash::FxBuildHasher;
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, trace, warn};

fn usize_to_f64_saturating(value: usize) -> f64 {
    f64::from(u32::try_from(value).unwrap_or(u32::MAX))
}

fn u128_to_u64_saturating(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// Trait for delivering envelopes to actor mailboxes
///
/// This trait provides a narrow interface between the routing layer
/// and the execution layer (runtime). It must be object-safe to allow
/// dynamic dispatch and avoid circular dependencies.
///
/// # Implementation Notes
///
/// Implementers should:
/// - Handle backpressure appropriately (drop, block, or return error)
/// - Be thread-safe (Send + Sync)
/// - Fail fast rather than retry
///
/// Every implementation must explicitly decide how to handle priority delivery:
///
/// ```compile_fail
/// use fitz_core::runtime::{DeliveryError, Envelope, MailboxSink};
/// struct SingleLane;
/// impl MailboxSink for SingleLane {
///     fn deliver(&self, _: Envelope) -> Result<(), DeliveryError> { Ok(()) }
/// }
/// ```
pub trait MailboxSink: Send + Sync {
    /// Enqueue without waiting for an actor. Immediate sinks finish inline.
    ///
    /// # Errors
    /// A full lane means the envelope was refused before handoff.
    fn admit(
        &self,
        envelope: Envelope,
        _reply: DeliveryReply,
    ) -> Result<DeliveryReceipt, DeliveryError> {
        self.deliver(envelope).map(|()| DeliveryReceipt::Complete)
    }

    /// Attempt to deliver an envelope to this mailbox
    ///
    /// Returns `Ok(())` if the envelope was accepted, or an error describing
    /// why delivery failed (full, disconnected, etc.).
    /// Acceptance does not promise domain completion or durable application.
    /// A reply timeout or panic after handoff does not establish that the
    /// envelope was not applied; callers must preserve the failure rather
    /// than infer that retry is safe.
    ///
    /// # Errors
    ///
    /// Returns `DeliveryError` if:
    /// - Mailbox is at capacity (backpressure)
    /// - Mailbox receiver has been dropped (actor stopped)
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError>;

    /// Attempt delivery with a preference for the high-priority lane.
    ///
    /// Implementations must explicitly choose their priority behavior. Sinks
    /// with one lane may explicitly delegate to ordinary delivery. Managed
    /// actor mailboxes implement this method using their
    /// separate bounded control lane. Callers requiring control-lane isolation
    /// must use a sink that explicitly provides it; the trait alone does not
    /// promise priority scheduling or reserved capacity.
    ///
    /// **Runtime-internal use only**. This method is used for messages the
    /// runtime or a domain sink explicitly marks as control-plane work, such as
    /// cleanup, live-count reads, admin snapshot refreshes, and test-only panic
    /// probes. Timer callbacks and supervision decisions are handled inside the
    /// family actor worker unless a concrete domain routes a message here.
    ///
    /// # Errors
    ///
    /// Returns the underlying delivery failure. A separate control lane reports
    /// `DeliveryError::HighLaneFull` when full; single-lane sinks forward ordinary
    /// delivery errors, including `DeliveryError::MailboxFull`.
    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError>;

    /// Total time the owning session's frame loop has spent processing inbound
    /// frames up to `now`, including a frame still in progress.
    ///
    /// Only session-inbox sinks backed by a transport frame loop report this.
    /// Domains use it so a session is not charged for time it could not read
    /// frames, such as an RPC cancellation grace waiting for a cleanup ACK.
    fn frame_loop_busy_time(&self, _now: std::time::Instant) -> Option<std::time::Duration> {
        None
    }

    /// Arrival time of the oldest inbound frame that the owning session's frame
    /// loop has not finished, or `None` when the session has sent nothing more.
    ///
    /// No domain has seen the frames behind that one. A domain that ends state
    /// of quiet sessions must therefore not count the time since then as quiet.
    /// A finished frame is already in the mailbox of its domain.
    fn unfinished_frames_since(&self) -> Option<std::time::Instant> {
        None
    }
}

/// Errors that can occur during envelope delivery
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryError {
    /// Mailbox is at capacity (backpressure)
    /// Includes capacity and current length for adaptive backoff
    MailboxFull { capacity: usize, current_len: usize },
    /// High-priority lane is at capacity
    /// This should be rare and indicates the control plane is saturated
    HighLaneFull { capacity: usize, current_len: usize },
    /// Mailbox receiver has been dropped (actor stopped)
    ActorStopped,
    /// The destination remained alive but did not reply before its deadline.
    Timeout,
    /// A sink panicked while accepting an envelope.
    SinkPanicked,
    /// The response could not be framed for the wire.
    ///
    /// Permanent for this payload, and deliberately not saturation: the
    /// encoded payload exceeds the destination's limit. Waiting for more
    /// mailbox capacity cannot make that unchanged payload encodable.
    InvalidPayload { len: usize, max: usize },
    /// The destination sink does not support the envelope's payload type.
    UnsupportedPayload,
}

impl DeliveryError {
    /// Get occupancy ratio (0.0 to 1.0) for backpressure decisions
    #[must_use]
    pub fn occupancy(&self) -> f64 {
        match self {
            DeliveryError::MailboxFull {
                capacity,
                current_len,
            }
            | DeliveryError::HighLaneFull {
                capacity,
                current_len,
            } => usize_to_f64_saturating(*current_len) / usize_to_f64_saturating(*capacity),
            DeliveryError::ActorStopped | DeliveryError::Timeout | DeliveryError::SinkPanicked => {
                1.0
            }
            // Not a saturation signal - the destination has room; the payload
            // is simply unframable. Reporting 1.0 here would drive backoff
            // against a condition that waiting cannot fix.
            DeliveryError::InvalidPayload { .. } | DeliveryError::UnsupportedPayload => 0.0,
        }
    }
}

impl std::fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeliveryError::MailboxFull {
                capacity,
                current_len,
            } => {
                write!(f, "Mailbox is full ({current_len}/{capacity} messages)")
            }
            DeliveryError::HighLaneFull {
                capacity,
                current_len,
            } => {
                write!(
                    f,
                    "High-priority lane is full ({current_len}/{capacity} messages)"
                )
            }
            DeliveryError::ActorStopped => write!(f, "Actor has stopped"),
            DeliveryError::Timeout => write!(f, "Delivery timed out"),
            DeliveryError::SinkPanicked => write!(f, "Sink panicked during delivery"),
            DeliveryError::InvalidPayload { len, max } => {
                write!(f, "Response payload {len} bytes exceeds wire limit {max}")
            }
            DeliveryError::UnsupportedPayload => write!(f, "Unsupported envelope payload type"),
        }
    }
}

impl std::error::Error for DeliveryError {}

/// Errors that can occur during routing
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteError {
    /// Destination route not found in registry
    RouteNotFound(RouteAddress),
    /// Delivery failed (mailbox full or actor stopped)
    DeliveryFailed(RouteAddress, DeliveryError),
}

impl std::fmt::Display for RouteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RouteError::RouteNotFound(addr) => write!(f, "Route not found: {addr}"),
            RouteError::DeliveryFailed(addr, err) => {
                write!(f, "Delivery failed for route {addr}: {err}")
            }
        }
    }
}

impl std::error::Error for RouteError {}

/// Extract the domain-pattern key from a route string.
///
/// Domain sinks register under their scheme (`DomainDescriptor::register_sink`),
/// so the scheme is the lookup key for the domain-pattern fallback. Fitz keeps
/// scheme and domain 1:1 for the seven built-in domains; if that ever stops
/// holding, this lookup — not just the parse — has to change with it.
#[inline]
fn extract_domain(route_str: &str) -> Option<&str> {
    crate::runtime::routing::split_scheme(route_str).map(|(scheme, _)| scheme)
}

/// Route registry mapping `RouteAddress` to mailbox sinks
///
/// Uses `DashMap` for lock-free concurrent access with minimal contention.
/// Enforces route family isolation: routes in different families
/// never conflict even if they have the same path string.
struct RouteRegistry {
    sinks: DashMap<RouteAddress, Arc<dyn MailboxSink>, FxBuildHasher>,
    /// Domain pattern registry: Maps domain prefix (e.g., "kv", "queue") to sink
    /// Used as fallback when exact `RouteAddress` lookup fails
    domain_patterns: DashMap<String, Arc<dyn MailboxSink>, FxBuildHasher>,
}

impl RouteRegistry {
    fn new() -> Self {
        Self {
            // Use a non-cryptographic hasher and reserve initial registry capacity.
            sinks: DashMap::with_capacity_and_hasher(1024, FxBuildHasher),
            domain_patterns: DashMap::with_capacity_and_hasher(32, FxBuildHasher),
        }
    }

    fn register(&self, address: RouteAddress, sink: Arc<dyn MailboxSink>) {
        self.sinks.insert(address, sink);
    }

    fn register_domain_pattern(&self, domain: String, sink: Arc<dyn MailboxSink>) {
        self.domain_patterns.insert(domain, sink);
    }

    fn unregister(&self, address: &RouteAddress) {
        self.sinks.remove(address);
    }

    #[cfg(test)]
    fn unregister_sink(&self, address: &RouteAddress, sink: &Arc<dyn MailboxSink>) {
        self.sinks
            .remove_if(address, |_, current| Arc::ptr_eq(current, sink));
    }

    fn get(&self, address: &RouteAddress) -> Option<Arc<dyn MailboxSink>> {
        self.sinks.get(address).map(|entry| Arc::clone(&*entry))
    }

    fn get_by_domain(&self, domain: &str) -> Option<Arc<dyn MailboxSink>> {
        self.domain_patterns
            .get(domain)
            .map(|entry| Arc::clone(&*entry))
    }

    fn len(&self) -> usize {
        self.sinks.len()
    }

    fn clear(&self) {
        self.sinks.clear();
        self.domain_patterns.clear();
    }
}

/// Message router for in-process delivery
///
/// The router maintains a registry of route-to-mailbox mappings and delivers
/// envelopes to their destinations. It provides best-effort delivery
/// without guarantees or retries.
///
/// # Route Family Isolation
///
/// **CRITICAL**: The router enforces strict isolation between route families.
/// Routes with the same path in different families are completely independent.
///
/// # Thread Safety
///
/// Router is `Clone` and all clones share the same registry. This allows
/// multiple threads to route messages concurrently.
#[derive(Clone)]
pub struct Router {
    registry: Arc<RouteRegistry>,
    session_work: super::session_work::SessionWorkRegistry,
}

#[derive(Clone, Copy)]
enum MissingRouteKind {
    ExactOrDomainPattern,
    KnownDomainPattern,
}

impl Router {
    fn route_span(dest: &RouteAddress, domain: &str) -> Option<tracing::Span> {
        if should_sample_hot_path() {
            let span = tracing::debug_span!(
                obs::SPAN_ROUTE_MATCH,
                route = tracing::field::Empty,
                domain = domain,
            );
            if crate::observability::operation::record_routes() {
                span.record("route", tracing::field::display(dest));
            }
            Some(span)
        } else {
            None
        }
    }

    fn route_match_started_at() -> Option<Instant> {
        obs::hot_path_metrics_enabled().then(Instant::now)
    }

    fn record_route_match_latency(started_at: Option<Instant>) {
        if let Some(start) = started_at {
            crate::observability::histogram_observe_us(
                obs::METRIC_ROUTE_MATCH_LATENCY,
                u128_to_u64_saturating(start.elapsed().as_micros()),
            );
        }
    }

    fn record_delivery_failure(dest: &RouteAddress, error: &DeliveryError) {
        if let Ok(metrics) = std::panic::catch_unwind(crate::observability::metrics) {
            metrics.counter_inc(obs::METRIC_DELIVERY_FAILURES);
            match error {
                // A client that reads too slowly is no backpressure of the broker.
                DeliveryError::MailboxFull { .. } if dest.is_session_inbox() => {}
                DeliveryError::MailboxFull { .. } => {
                    metrics.counter_inc(obs::METRIC_ROUTER_BACKPRESSURE);
                }
                DeliveryError::HighLaneFull { .. } => {
                    metrics.counter_inc(obs::METRIC_ROUTER_HIGH_LANE_BACKPRESSURE);
                }
                DeliveryError::ActorStopped
                | DeliveryError::Timeout
                | DeliveryError::SinkPanicked
                | DeliveryError::InvalidPayload { .. }
                | DeliveryError::UnsupportedPayload => {}
            }
        }
    }

    fn catch_sink_panic<T>(
        delivery: impl FnOnce() -> Result<T, DeliveryError>,
    ) -> Result<T, DeliveryError> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(delivery))
            .unwrap_or(Err(DeliveryError::SinkPanicked))
    }

    fn record_route_mismatch() {
        if let Ok(metrics) = std::panic::catch_unwind(crate::observability::metrics) {
            metrics.counter_inc(obs::METRIC_ROUTE_MISMATCHES);
        }
    }

    fn route_not_found(
        dest: &RouteAddress,
        domain: &str,
        missing_route_kind: MissingRouteKind,
    ) -> RouteError {
        match missing_route_kind {
            MissingRouteKind::ExactOrDomainPattern => {
                warn!(destination = %dest, domain = domain, "Router: no route found (exact or domain pattern)");
            }
            MissingRouteKind::KnownDomainPattern => {
                warn!(destination = %dest, domain = domain, "Router: no domain sink found");
            }
        }

        Self::record_route_mismatch();
        RouteError::RouteNotFound(dest.clone())
    }

    fn deliver_with_sink(
        dest: RouteAddress,
        sink: &Arc<dyn MailboxSink>,
        envelope: Envelope,
        started_at: Option<Instant>,
    ) -> Result<(), RouteError> {
        match Self::catch_sink_panic(|| sink.deliver(envelope)) {
            Ok(()) => {
                debug!(destination = %dest, "Router: envelope delivered successfully");

                Self::record_route_match_latency(started_at);

                Ok(())
            }
            Err(e) => {
                if dest.is_session_inbox() && matches!(e, DeliveryError::MailboxFull { .. }) {
                    // The sender decides whether this is a loss, and counts it.
                    debug!(destination = %dest, error = %e, "Router: client queue is full");
                } else {
                    warn!(destination = %dest, error = %e, "Router: delivery failed");
                }

                Self::record_delivery_failure(&dest, &e);

                Err(RouteError::DeliveryFailed(dest, e))
            }
        }
    }

    fn route_with_resolved_sink(
        envelope: Envelope,
        domain: &str,
        missing_route_kind: MissingRouteKind,
        sink: Option<Arc<dyn MailboxSink>>,
    ) -> Result<(), RouteError> {
        let dest = envelope.destination().clone();
        let started_at = Self::route_match_started_at();

        trace!(destination = %dest, domain = domain, "Router: routing envelope");

        let route_span = Self::route_span(&dest, domain);
        let _route_guard = route_span.as_ref().map(|span| span.enter());

        let sink = sink.ok_or_else(|| Self::route_not_found(&dest, domain, missing_route_kind))?;

        Self::deliver_with_sink(dest, &sink, envelope, started_at)
    }

    fn resolve_sink_for_route(
        &self,
        dest: &RouteAddress,
        fallback_domain: &str,
    ) -> Option<Arc<dyn MailboxSink>> {
        if let Some(sink) = self.registry.get(dest) {
            trace!(destination = %dest, "Router: exact route match found");
            Some(sink)
        } else {
            trace!(destination = %dest, domain = fallback_domain, "Router: trying domain pattern fallback");
            self.registry.get_by_domain(fallback_domain)
        }
    }

    /// Attach the session's disconnect flag before admission. Domains also call
    /// this for direct mailbox delivery. Cleanup invalidates outstanding work
    /// even when its control-lane delivery must be retried.
    #[must_use]
    pub fn retain_session_work(&self, mut envelope: Envelope) -> Envelope {
        if let Some(cleanup) = envelope.payload::<super::SessionCleanup>() {
            self.session_work
                .close(*envelope.destination().family(), cleanup.session_id);
        } else if let Some(work) = envelope
            .source()
            .and_then(|source| self.session_work.admit(source))
        {
            envelope.retain_session_work(work);
        }
        envelope
    }

    /// Invalidate work already admitted for a disconnected session.
    pub fn invalidate_session_work(&self, family: super::routing::RouteFamily, session_id: u64) {
        self.session_work.close(family, session_id);
    }

    /// Create a new router with an empty registry
    #[must_use]
    pub fn new() -> Self {
        Self {
            registry: Arc::new(RouteRegistry::new()),
            session_work: super::session_work::SessionWorkRegistry::default(),
        }
    }

    /// Register a route's mailbox sink
    ///
    /// After registration, envelopes addressed to this route will be
    /// delivered to the provided sink.
    ///
    /// # Route Family Isolation
    ///
    /// Routes in different families are independent. Registering
    /// `(family=1, route="/user")` does not affect `(family=2, route="/user")`.
    ///
    /// # Note
    ///
    /// If a route is already registered, the old sink is replaced.
    pub fn register(&self, address: RouteAddress, sink: Arc<dyn MailboxSink>) {
        debug!(route = %address, "Router: registering exact route");
        self.registry.register(address, sink);
    }

    /// Resolve a sink for an exact route address.
    ///
    /// This is intended for domain-local fast paths that can safely bypass
    /// an extra registry lookup in `route()` while preserving delivery behavior.
    #[must_use]
    pub fn resolve_sink(&self, address: &RouteAddress) -> Option<Arc<dyn MailboxSink>> {
        self.registry.get(address)
    }

    /// Retain the real domain sink before testkit installs a forwarding gate.
    #[must_use]
    pub fn resolve_domain_sink_for_tests(&self, domain: &str) -> Option<Arc<dyn MailboxSink>> {
        self.registry.get_by_domain(domain)
    }

    /// Deliver through a previously resolved exact-route sink while preserving
    /// the router's panic containment and delivery-failure accounting.
    #[allow(clippy::unused_self)] // Keeps resolved delivery behind a Router-owned API.
    ///
    /// # Errors
    /// Returns the sink delivery failure.
    pub fn route_to_resolved_sink(
        &self,
        envelope: Envelope,
        sink: &Arc<dyn MailboxSink>,
    ) -> Result<(), RouteError> {
        let destination = envelope.destination().clone();
        Self::deliver_with_sink(destination, sink, envelope, Self::route_match_started_at())
    }

    /// Register a domain pattern (e.g., "kv", "queue", "notice")
    ///
    /// Domain patterns are used as a fallback when exact `RouteAddress` lookup fails.
    /// This allows domains to handle all routes matching a prefix across ALL route families.
    ///
    /// # Multi-Tenant Support
    ///
    /// Domain patterns enable multi-tenant routing:
    /// - Realm "acme" (family 1) sends `kv://acme/app/users` → `kv_domain_sink`
    /// - Realm "xyz" (family 2) sends `kv://xyz/app/users` → same `kv_domain_sink`
    ///
    /// The domain sink receives the full `RouteAddress` (family + route) and can
    /// enforce tenant isolation internally.
    pub fn register_domain_pattern(&self, domain: &str, sink: Arc<dyn MailboxSink>) {
        debug!(domain = domain, "Router: registering domain pattern");
        self.registry
            .register_domain_pattern(domain.to_string(), sink);
    }

    pub fn clear(&self) {
        self.registry.clear();
    }

    /// Unregister a route
    ///
    /// After unregistration, envelopes addressed to this route will
    /// fail with `RouteNotFound` error.
    pub fn unregister(&self, address: &RouteAddress) {
        self.registry.unregister(address);
    }

    #[cfg(test)]
    pub fn unregister_sink(&self, address: &RouteAddress, sink: &Arc<dyn MailboxSink>) {
        self.registry.unregister_sink(address, sink);
    }

    /// Route an envelope to its destination
    ///
    /// Extracts the destination from the envelope, looks up the registered
    /// sink, and attempts delivery.
    ///
    /// # Routing Strategy
    ///
    /// 1. **Exact Match**: First tries exact `RouteAddress` lookup
    /// 2. **Domain Pattern**: Falls back to domain prefix matching (e.g., "kv://" → kv domain)
    ///
    /// # Route Family Isolation
    ///
    /// **CRITICAL**: No cross-family routing. If an envelope is addressed to
    /// `(family=1, route="/user")`, the router will never attempt delivery to
    /// `(family=2, route="/user")`, even if family 1's route is not registered.
    ///
    /// # Errors
    ///
    /// Returns:
    /// - `RouteNotFound` if the destination is not registered
    /// - `DeliveryFailed` if the sink rejected the envelope
    ///
    /// # Invariants
    ///
    /// - Routing is synchronous and non-blocking (fails fast)
    /// - No retries or queuing on failure
    /// - Deadlines in envelope are not enforced (sink's responsibility)
    pub fn route(&self, envelope: Envelope) -> Result<(), RouteError> {
        let envelope = self.retain_session_work(envelope);
        let dest = envelope.destination().clone();
        let started_at = Self::route_match_started_at();

        trace!(destination = %dest, "Router: routing envelope");

        let (sink, route_span) = {
            let route_str = envelope.destination().route().as_str();
            let extracted_domain = extract_domain(route_str);
            let domain = extracted_domain.unwrap_or("unknown");
            let fallback_domain = extracted_domain.unwrap_or("");
            let route_span = Self::route_span(&dest, domain);
            let sink = self
                .resolve_sink_for_route(envelope.destination(), fallback_domain)
                .ok_or_else(|| {
                    Self::route_not_found(&dest, domain, MissingRouteKind::ExactOrDomainPattern)
                })?;
            (sink, route_span)
        };
        let _route_guard = route_span.as_ref().map(|span| span.enter());

        Self::deliver_with_sink(dest, &sink, envelope, started_at)
    }

    /// Route only to an explicitly registered address, without domain
    /// fallback. Internal family-owned publishers use this to avoid
    /// synchronously re-entering their own domain sink.
    ///
    /// # Errors
    /// Returns an error if the destination has no exact sink or delivery fails.
    pub fn route_exact(&self, envelope: Envelope) -> Result<(), RouteError> {
        let envelope = self.retain_session_work(envelope);
        let dest = envelope.destination().clone();
        let started_at = Self::route_match_started_at();
        let sink = self
            .registry
            .get(&dest)
            .ok_or_else(|| RouteError::RouteNotFound(dest.clone()))?;
        Self::deliver_with_sink(dest, &sink, envelope, started_at)
    }

    /// Offer a client frame to its domain without waiting for the actor.
    ///
    /// # Errors
    /// Returns the addressing or admission failure before the receipt is issued.
    pub fn admit_to_domain(
        &self,
        domain: &str,
        envelope: Envelope,
        reply: DeliveryReply,
    ) -> Result<DeliveryReceipt, RouteError> {
        let dest = envelope.destination().clone();
        let started = Self::route_match_started_at();
        let span = Self::route_span(&dest, domain);
        let _entered = span.as_ref().map(tracing::Span::enter);
        let sink = self.registry.get_by_domain(domain).ok_or_else(|| {
            Self::route_not_found(&dest, domain, MissingRouteKind::KnownDomainPattern)
        })?;
        Self::catch_sink_panic(|| sink.admit(self.retain_session_work(envelope), reply))
            .inspect(|_| Self::record_route_match_latency(started))
            .map_err(|error| {
                Self::record_delivery_failure(&dest, &error);
                RouteError::DeliveryFailed(dest, error)
            })
    }

    /// Route an envelope directly via a known domain pattern.
    ///
    /// This avoids an exact-route lookup miss when the caller already resolved
    /// the domain from another signal such as message type.
    ///
    /// # Errors
    ///
    /// Returns `RouteError` when no domain sink is registered or the sink
    /// rejects the envelope.
    pub fn route_to_domain(&self, domain: &str, envelope: Envelope) -> Result<(), RouteError> {
        let envelope = self.retain_session_work(envelope);
        let sink = self.registry.get_by_domain(domain);

        Self::route_with_resolved_sink(envelope, domain, MissingRouteKind::KnownDomainPattern, sink)
    }

    /// Route an envelope to the high-priority lane (runtime-internal use only)
    ///
    /// **CRITICAL**: This method is for runtime-internal use only and should
    /// never be exposed to user code. It is used for envelopes explicitly marked
    /// as runtime or domain control-plane messages. Timer callbacks and actor
    /// supervision are not router-routed unless a concrete domain sends an
    /// envelope through this path.
    ///
    /// # Errors
    ///
    /// Returns:
    /// - `RouteNotFound` if the destination is not registered
    /// - `DeliveryFailed(HighLaneFull)` if the high-priority lane is full
    ///
    /// # Invariants
    ///
    /// - High-priority lane has the SAME capacity as normal lane (no extra buffer)
    /// - Caller must handle `HighLaneFull` as a critical error (control plane saturated)
    /// - Managed actors read high-priority envelopes before normal data messages
    pub fn route_high_priority(&self, envelope: Envelope) -> Result<(), RouteError> {
        let envelope = self.retain_session_work(envelope);
        let is_cleanup = envelope.payload::<super::SessionCleanup>().is_some();
        let dest = envelope.destination().clone();

        // Mirror `route()`'s exact-then-domain-pattern fallback. Every
        // production domain sink registers via `register_domain_pattern`
        // (see `domain_manifest.rs`), never an exact address, so an
        // exact-only lookup here would make `route_high_priority` unusable
        // for reaching a real domain sink - which is exactly the class of
        // control-plane traffic (e.g. session cleanup dispatch) this method
        // exists for.
        let route_str = dest.route().as_str();
        let extracted_domain = extract_domain(route_str);
        let fallback_domain = extracted_domain.unwrap_or("");
        let domain = extracted_domain.unwrap_or("unknown");
        let sink = self
            .resolve_sink_for_route(&dest, fallback_domain)
            .ok_or_else(|| {
                if is_cleanup {
                    debug!(destination = %dest, "Router: cleanup route unavailable");
                    Self::record_route_mismatch();
                    RouteError::RouteNotFound(dest.clone())
                } else {
                    Self::route_not_found(&dest, domain, MissingRouteKind::ExactOrDomainPattern)
                }
            })?;

        match Self::catch_sink_panic(|| sink.deliver_high_priority(envelope)) {
            Ok(()) => Ok(()),
            Err(e) => {
                if is_cleanup {
                    debug!(destination = %dest, error = %e, "Router: cleanup delivery failed");
                } else {
                    warn!(destination = %dest, error = %e, "Router: high-priority delivery failed");
                }
                Self::record_delivery_failure(&dest, &e);
                Err(RouteError::DeliveryFailed(dest, e))
            }
        }
    }

    /// Check if a route is registered
    #[must_use]
    pub fn contains(&self, address: &RouteAddress) -> bool {
        self.registry.get(address).is_some()
    }

    /// Get the number of registered routes
    #[must_use]
    pub fn len(&self) -> usize {
        self.registry.len()
    }

    /// Check if the registry is empty
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for Router {
    fn default() -> Self {
        Self::new()
    }
}

/// Determine whether the selected instrumentation event should be sampled.
fn should_sample_hot_path() -> bool {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .is_ok_and(|d| u128_to_u64_saturating(d.as_nanos()).is_multiple_of(1000))
}

#[cfg(test)]
mod tests;
