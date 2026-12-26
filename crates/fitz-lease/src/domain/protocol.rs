//! Lease protocol message types and responses
//!
//! Defines the message types for ephemeral lease operations inside one broker
//! process:
//! - **`Acquire`**: Request exclusive ownership
//! - **`Extend`**: Extend lease expiration
//! - **`Release`**: Relinquish ownership
//! - **`Query`**: Inspect lease status (debugging)
//! - **`Subscribe / Unsubscribe`**: Watch concrete lease routes for change notifications
//! - **`Tick`**: Runtime-driven expiration (scheduler)

use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily, RouteTriplet};
use fitz_core::runtime::ClientFrameMeta;

/// Largest `owner_id` `ACQUIRE` accepts, in bytes.
///
/// `owner_id` is part of the ACQUIRE payload and also appears in LIST results.
/// This limit ensures a single lease can fit in a LIST response page together
/// with its route and other fields.
pub const LEASE_MAX_OWNER_ID_BYTES: usize = 512;
/// Default `LIST` page size when the caller does not request one.
pub const LEASE_LIST_DEFAULT_PAGE_SIZE: u32 = 100;
/// Largest page size a `LIST` caller may request.
pub const LEASE_LIST_MAX_PAGE_SIZE: u32 = 500;
/// Largest number of outstanding `LIST` snapshots retained across all
/// sessions and families at once; the least-recently-touched one is evicted
/// past this bound (issue #219 §8 bounded work).
pub(crate) const LEASE_LIST_MAX_SNAPSHOTS: usize = 256;
/// One session's share of [`LEASE_LIST_MAX_SNAPSHOTS`]. Past it, a session
/// evicts its own scans, so it cannot push out everyone else's.
pub(crate) const LEASE_LIST_MAX_SNAPSHOTS_PER_SESSION: usize = LEASE_LIST_MAX_SNAPSHOTS / 4;
/// Largest number of raw candidate leases a wildcard `LIST` scan examines
/// (matching or not) while materializing its snapshot. A scan is a true
/// point-in-time snapshot only if it is built from one atomic pass over the
/// requesting family's current state, so this cannot be spread across
/// multiple family-actor messages without letting concurrent
/// acquire/release/expiry/renew activity add, remove, or change items the
/// snapshot has already promised are fixed (issue #219 §2). Candidates are
/// the family's leases in the realm and area the selector names before its
/// first wildcard. A selector
/// whose candidate count exceeds this bound therefore fails the scan outright with
/// a typed error asking the caller to narrow the selector, rather than
/// silently doing unbounded work or silently weakening the snapshot
/// guarantee.
///
/// Tests use a smaller ceiling so the limit can be exercised with a compact
/// fixture.
#[cfg(not(test))]
pub(crate) const LEASE_LIST_MAX_CANDIDATES_PER_SCAN: usize = 50_000;
#[cfg(test)]
pub(crate) const LEASE_LIST_MAX_CANDIDATES_PER_SCAN: usize = 50;
/// Maximum encoded item bytes in one `LIST` page. Items beyond this page budget
/// are returned on a later page. `LEASE_MAX_OWNER_ID_BYTES` keeps one item
/// within the page budget.
pub(crate) const LEASE_LIST_PAGE_BYTE_BUDGET: usize = 60_000;
/// Largest total number of not-yet-served items retained across every
/// outstanding `LIST` snapshot at once (every session, every family). A
/// single broad scan, or many concurrent ones, cannot retain more than this
/// many duplicated inventory copies; the least-recently-touched snapshot is
/// evicted before this bound is exceeded (issue #219 §8).
#[cfg(not(test))]
pub(crate) const LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL: usize = 500_000;
#[cfg(test)]
pub(crate) const LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL: usize = 500;
/// Largest encoded item bytes one session may retain across unfinished
/// `LIST` snapshots. This prevents one authorized reader from consuming the
/// entire broker-wide snapshot budget with abandoned broad scans.
#[cfg(not(test))]
pub(crate) const LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION: usize = 16 * 1024 * 1024;
#[cfg(test)]
pub(crate) const LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION: usize = 32 * 1024;
/// Largest encoded item bytes retained by all unfinished `LIST` snapshots.
/// The cap is independent of item count because valid route and owner lengths
/// vary by orders of magnitude.
#[cfg(not(test))]
pub(crate) const LEASE_LIST_MAX_RETAINED_BYTES_TOTAL: usize = 64 * 1024 * 1024;
#[cfg(test)]
pub(crate) const LEASE_LIST_MAX_RETAINED_BYTES_TOTAL: usize = 128 * 1024;
/// A `LIST` snapshot a session never returns to page through — abandoned
/// mid-scan, or after receiving one page — is reclaimed after this long
/// idle, even without a disconnect (issue #219 §8).
pub(crate) const LEASE_LIST_SNAPSHOT_IDLE_TTL_SECS: u64 = 300;

/// Opaque continuation for one paginated `LIST` scan.
///
/// Bound to the broker-lifetime snapshot it was issued from: a cursor from a
/// different selector, `RouteFamily`, or broker lifetime fails explicitly
/// (`LeaseResponse::InvalidListCursor`) rather than silently restarting or
/// narrowing the read (issue #219 §2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseListCursor {
    pub snapshot_id: u64,
    pub offset: u32,
}

/// One current held lease reported by `LIST`.
///
/// Every field is read-only observation: an item can never be turned into an
/// owned Lease handle, and `holder_incarnation` is derived from the raw
/// broker session ID rather than being that ID (issue #219 §2, §6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseListItem {
    pub route: Route,
    /// The client-supplied logical `owner_id`, never the internal
    /// session-scoped disambiguation string.
    pub owner_id: String,
    /// Opaque per-live-session identifier; stable for one session, distinct
    /// across sessions, and never the raw session ID.
    pub holder_incarnation: u64,
    pub acquired_at: String,
    pub expires_in_secs: u64,
    pub renewals: u32,
}

const LEASE_SCHEME: &str = "lease://";

/// The path of a Lease route or selector, which must pass the shared route
/// bounds and start with exactly `lease://`.
///
/// # Errors
///
/// Returns an error naming the rule the route breaks.
pub(crate) fn lease_path(route: &str) -> Result<&str, String> {
    fitz_core::utils::route_shape::validate_route_shape(route)?;
    route
        .strip_prefix(LEASE_SCHEME)
        .ok_or_else(|| format!("lease route must start with {LEASE_SCHEME}"))
}

/// Split a concrete `lease://{realm}/{area}/{resource}` route.
///
/// Authorization and [`LeaseKey`] both read concrete routes here, so the route
/// that is authorized always names the lease that is used.
///
/// # Errors
///
/// Returns an error naming the rule the route breaks.
pub(crate) fn concrete_segments(route: &str) -> Result<RouteTriplet<'_>, String> {
    let mut segments = lease_path(route)?.split('/');
    let (Some(realm), Some(area), Some(resource), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return Err("lease route must be realm/area/resource".to_string());
    };
    if [realm, area, resource].contains(&"") {
        return Err("lease route must include non-empty realm/area/resource".to_string());
    }
    if route.contains('*') {
        return Err("lease route must not contain wildcards".to_string());
    }
    Ok(RouteTriplet {
        realm,
        area,
        resource,
    })
}

/// Parsed lease identity
///
/// Leases are uniquely identified by (`RouteFamily`, realm, area, resource):
/// - `RouteFamily`: Routing isolation boundary (opaque u64)
/// - realm/area/resource: Logical identity within the family
///
/// Clones share one canonical route string, so indexing a lease by key in
/// several places does not copy it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LeaseKey {
    pub family: RouteFamily,
    /// Canonical `lease://{realm}/{area}/{resource}`.
    route: Route,
    realm_end: usize,
    area_end: usize,
}

impl LeaseKey {
    /// Parse a concrete `lease://{realm}/{area}/{resource}` route.
    ///
    /// Returns `None` for any other form, including a route without the scheme.
    #[must_use]
    pub fn from_route(family: RouteFamily, route: &Route) -> Option<Self> {
        Self::parse(family, route.as_str(), || route.clone())
    }

    /// Like [`Self::from_route`], for a route that is not a `Route` yet.
    #[must_use]
    pub fn from_route_str(family: RouteFamily, route: &str) -> Option<Self> {
        Self::parse(family, route, || Route::from_ref(route))
    }

    /// An accepted route is already canonical, so `to_route` only has to copy it.
    fn parse(family: RouteFamily, route: &str, to_route: impl FnOnce() -> Route) -> Option<Self> {
        let parts = concrete_segments(route).ok()?;
        let realm_end = LEASE_SCHEME.len() + parts.realm.len();
        Some(Self {
            family,
            route: to_route(),
            realm_end,
            area_end: realm_end + 1 + parts.area.len(),
        })
    }

    /// Build a key from its segments. Empty segments sort before every lease,
    /// so they can bound a range.
    #[must_use]
    pub(crate) fn from_parts(family: RouteFamily, realm: &str, area: &str, resource: &str) -> Self {
        let realm_end = LEASE_SCHEME.len() + realm.len();
        Self {
            family,
            route: Route::new([LEASE_SCHEME, realm, "/", area, "/", resource].concat()),
            realm_end,
            area_end: realm_end + 1 + area.len(),
        }
    }

    #[must_use]
    pub fn realm(&self) -> &str {
        &self.route.as_str()[LEASE_SCHEME.len()..self.realm_end]
    }

    #[must_use]
    pub fn area(&self) -> &str {
        &self.route.as_str()[self.realm_end + 1..self.area_end]
    }

    #[must_use]
    pub fn resource(&self) -> &str {
        &self.route.as_str()[self.area_end + 1..]
    }

    /// The canonical lease route (no operation suffix).
    #[must_use]
    pub fn to_route(&self) -> Route {
        self.route.clone()
    }
}

/// Orders by `family`, then realm, area and resource, so a
/// `BTreeMap<LeaseKey, _>` keeps every family's leases in one contiguous,
/// route-ordered range. `LIST` uses that range to scan only the requesting
/// family's inventory (never another family's) and to resume a bounded scan
/// deterministically across calls, without a separate sort step. Comparing
/// whole routes would differ: `-` and `.` sort before the `/` separator.
impl Ord for LeaseKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.family.cmp(&other.family).then_with(|| {
            if (self.realm_end, self.area_end) == (other.realm_end, other.area_end) {
                // The separators line up, so whole routes order like their
                // segments and one comparison decides.
                return self.route.as_str().cmp(other.route.as_str());
            }
            self.realm()
                .cmp(other.realm())
                .then_with(|| self.area().cmp(other.area()))
                .then_with(|| self.resource().cmp(other.resource()))
        })
    }
}

impl PartialOrd for LeaseKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[must_use]
pub(crate) fn session_scoped_owner_id(session_id: u64, owner_id: &str) -> String {
    let session_prefix = session_id.to_string();
    if owner_id.is_empty() {
        let mut scoped = String::with_capacity("session:".len() + session_prefix.len());
        scoped.push_str("session:");
        scoped.push_str(&session_prefix);
        scoped
    } else {
        let mut scoped =
            String::with_capacity("session::".len() + session_prefix.len() + owner_id.len());
        scoped.push_str("session:");
        scoped.push_str(&session_prefix);
        scoped.push(':');
        scoped.push_str(owner_id);
        scoped
    }
}

/// Recover the client-supplied logical `owner_id` from a session-scoped
/// owner string built by [`session_scoped_owner_id`].
///
/// `SinkLeaseState` retains only the scoped form so `Acquire`/`Extend` can
/// tell two different live sessions using the same logical `owner_id` apart.
/// Lease `LIST` must report the logical `owner_id` a caller actually passed,
/// never the internal `session:{id}[:owner]` disambiguation string, so this
/// is the inverse of that scoping.
#[must_use]
pub(crate) fn logical_owner_id(scoped: &str) -> &str {
    session_scoped_parts(scoped).1
}

/// The session id and the logical `owner_id` of a session-scoped owner string.
/// A string without the session prefix names only a session.
pub(crate) fn session_scoped_parts(scoped: &str) -> (&str, &str) {
    scoped
        .strip_prefix("session:")
        .map_or((scoped, ""), |rest| {
            rest.split_once(':').unwrap_or((rest, ""))
        })
}

/// Derive an opaque, per-live-session identifier for Lease `LIST` from a raw
/// broker session ID using a process-local keyed hasher.
///
/// `holder_incarnation` groups every lease held by one live session without
/// exposing the raw session ID as the public holder identity (issue #219
/// §2). It is deterministic for one broker process and session, so it stays
/// stable for the life of that session and changes on reconnect (a new
/// session ID is always assigned). The process-local key makes the mapping
/// non-invertible to clients; a public bijection would merely obfuscate and
/// still disclose the raw session ID.
#[must_use]
pub(crate) fn holder_incarnation(
    hasher: &std::collections::hash_map::RandomState,
    session_id: u64,
) -> u64 {
    use std::hash::BuildHasher;

    hasher.hash_one(session_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fitz_core::runtime::routing::Route;

    #[test]
    fn should_compare_keys_exactly_like_their_segments() {
        // Arrange
        let parts = ["", "/", "a", "a/", "a/b", "a-", "a.b", "b", "é", "\0", "*"];
        let mut segments = Vec::new();
        for realm in parts {
            for area in parts {
                segments.extend(parts.map(|resource| (1, realm, area, resource)));
            }
        }
        segments.push((2, "a", "a", "a"));
        let hasher = std::hash::RandomState::new();
        let key = |(family, realm, area, resource): (u32, &str, &str, &str)| {
            LeaseKey::from_parts(RouteFamily::new(family), realm, area, resource)
        };

        // Act
        let mismatch = segments.iter().find_map(|&left| {
            let left_key = key(left);
            let same_parts = (left_key.realm(), left_key.area(), left_key.resource())
                == (left.1, left.2, left.3);
            let differs = segments.iter().find(|&&right| {
                let right_key = key(right);
                let same_hash = std::hash::BuildHasher::hash_one(&hasher, &left_key)
                    == std::hash::BuildHasher::hash_one(&hasher, &right_key);
                left_key.cmp(&right_key) != left.cmp(&right)
                    || (left_key == right_key) != (left == right)
                    || same_hash != (left == right)
            });
            (!same_parts || differs.is_some()).then_some((left, differs))
        });

        // Assert
        assert_eq!(mismatch, None);
    }

    #[test]
    fn should_round_trip_logical_owner_id_through_session_scoping() {
        // Arrange
        let owners = ["owner1", ""];

        // Act
        let round_tripped = owners.map(|owner| {
            let scoped = session_scoped_owner_id(7, owner);
            logical_owner_id(&scoped).to_owned()
        });

        // Assert
        assert_eq!(round_tripped, owners);
    }

    #[test]
    fn should_preserve_colons_in_logical_owner_id() {
        // Arrange
        let scoped = session_scoped_owner_id(42, "team:renderers");

        // Act
        let logical = logical_owner_id(&scoped);

        // Assert
        assert_eq!(logical, "team:renderers");
    }

    #[test]
    fn should_derive_stable_holder_incarnation_per_session() {
        // Arrange
        let first_process = std::collections::hash_map::RandomState::new();
        let second_process = std::collections::hash_map::RandomState::new();

        // Act
        let first = holder_incarnation(&first_process, 7);

        // Assert: stable within one broker process, distinct for another
        // session, and keyed differently after a broker restart.
        assert_eq!(first, holder_incarnation(&first_process, 7));
        assert_ne!(first, holder_incarnation(&first_process, 8));
        assert_ne!(first, holder_incarnation(&second_process, 7));
    }

    #[test]
    fn should_parse_lease_route_with_scheme() {
        // Arrange
        let route = Route::new("lease://acme/locks/db-migration");
        let family = RouteFamily::new(1);

        // Act
        let key = LeaseKey::from_route(family, &route);

        // Assert
        assert!(key.is_some());
        let key = key.unwrap();
        assert_eq!(key.realm(), "acme");
        assert_eq!(key.area(), "locks");
        assert_eq!(key.resource(), "db-migration");
    }

    #[test]
    fn should_reject_lease_route_without_exact_lease_scheme() {
        // Arrange
        let routes = [
            "acme/locks/db-migration",
            "/acme/locks/db-migration",
            "kv://acme/locks/db-migration",
            "LEASE://acme/locks/db-migration",
            "Lease://acme/locks/db-migration",
            "lease:/acme/locks/db-migration",
            " lease://acme/locks/db-migration",
        ];

        // Act
        let keys = routes.map(|route| LeaseKey::from_route_str(RouteFamily::new(1), route));

        // Assert
        assert_eq!(keys, routes.map(|_| None));
    }

    #[test]
    fn should_reject_lease_route_with_empty_segment() {
        // Arrange
        let routes = [
            "lease:///acme/locks/db-migration",
            "lease:////acme/locks/db-migration",
            "lease://acme//db-migration",
            "lease://acme/locks/",
        ];

        // Act
        let keys = routes.map(|route| LeaseKey::from_route_str(RouteFamily::new(1), route));

        // Assert
        assert_eq!(keys, routes.map(|_| None));
    }

    #[test]
    fn should_accept_lease_routes_up_to_the_shared_length_limit() {
        // Arrange
        let limit = fitz_core::utils::route_shape::MAX_ROUTE_BYTES;
        let route_of = |length: usize| format!("{:x<length$}", "lease://acme/locks/");
        let parse = |route: &str| LeaseKey::from_route_str(RouteFamily::new(1), route);

        // Act
        let longest = parse(&route_of(limit));
        let too_long = parse(&route_of(limit + 1));

        // Assert
        assert_eq!(
            longest.map(|key| key.to_route()),
            Some(Route::new(route_of(limit)))
        );
        assert_eq!(too_long, None);
    }

    #[test]
    fn should_reject_lease_route_with_too_few_segments() {
        // Arrange
        let route = Route::new("lease://acme/locks");
        let family = RouteFamily::new(1);

        // Act
        let key = LeaseKey::from_route(family, &route);

        // Assert
        assert!(key.is_none());
    }

    #[test]
    fn should_reject_lease_route_with_trailing_segment() {
        // Arrange
        let route = Route::new("lease://acme/locks/db-migration/trailing");
        let family = RouteFamily::new(1);

        // Act
        let key = LeaseKey::from_route(family, &route);

        // Assert
        assert!(key.is_none());
    }
}

/// Lease domain messages
///
/// All lease operations are handled synchronously by the owning family actor
/// and return responses through the domain command path.
#[derive(Debug, Clone)]
pub enum LeaseMessage {
    /// Acquire a lease
    ///
    /// Route format: `lease://{realm}/{area}/{resource}`
    /// Lease identity: (`family_id`, realm, area, resource)
    /// If the lease is unowned or expired, grants it to the owner.
    /// If already owned by this owner, returns the existing token (idempotent).
    /// If owned by another owner and `wait_seconds` > 0, queues the request.
    /// If owned by another owner and `wait_seconds` = 0, fails immediately.
    ///
    /// `wait_seconds`: Maximum time to wait for lease to become available.
    /// If 0, returns immediately with `HeldByOther` if unavailable.
    /// If > 0, client waits up to this duration for the lease.
    /// Must not exceed `max_wait_seconds` (default 30).
    Acquire {
        family_id: RouteFamily,
        route: Route,
        owner_id: String,
        ttl_secs: u64,
        wait_seconds: u32,
    },

    /// Extend a lease
    ///
    /// Route format: `lease://{realm}/{area}/{resource}`
    /// Lease identity: (`family_id`, realm, area, resource)
    /// Extends the lease expiration if the fencing token matches.
    /// Fails if the token is outdated or the lease is no longer held.
    Extend {
        family_id: RouteFamily,
        route: Route,
        owner_id: String,
        fencing_token: u64,
        ttl_secs: u64,
    },

    /// Release a lease
    ///
    /// Route format: `lease://{realm}/{area}/{resource}`
    /// Lease identity: (`family_id`, realm, area, resource)
    /// Releases the lease if the fencing token matches.
    /// Fails if the token is outdated or the lease is not held.
    Release {
        family_id: RouteFamily,
        route: Route,
        owner_id: String,
        fencing_token: u64,
    },

    /// Query lease status (for testing/debugging)
    ///
    /// Route format: `lease://{realm}/{area}/{resource}`
    /// Lease identity: (`family_id`, realm, area, resource)
    Query {
        family_id: RouteFamily,
        route: Route,
    },

    /// List the current held-lease inventory matching a selector.
    ///
    /// `pattern` may be exact or use the shared depth-three `*`/`**`
    /// grammar (see `DomainDescriptor::compile_registration_pattern`).
    /// `LIST` is read-only: it never grants, renews, or releases a lease,
    /// and never exposes a raw session ID as the holder identity (issue
    /// #219 §2).
    List {
        family_id: RouteFamily,
        pattern: Route,
        cursor: Option<LeaseListCursor>,
        limit: Option<u32>,
    },

    /// Periodic tick for runtime-driven expiration
    ///
    /// The Lease family actor responds by proactively expiring old leases
    /// and checking if any waiting acquisitions can now be granted.
    /// This is sent periodically by the scheduler to ensure leases
    /// are expired even when not being actively accessed.
    Tick,
}

/// Lease watch messages handled by `LeaseDomain` before family dispatch.
#[derive(Debug, Clone)]
pub enum LeaseSubscriptionMessage {
    /// Subscribe to lease change notifications for one exact route.
    Subscribe {
        family_id: RouteFamily,
        route: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },

    /// Remove an active lease watch for this session.
    Unsubscribe {
        family_id: RouteFamily,
        route: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
}

/// Parsed client request delivered to the Lease domain sink.
#[derive(Debug, Clone)]
pub struct LeaseClientRequest {
    pub meta: ClientFrameMeta,
    pub frame: Result<LeaseClientFrame, String>,
}

impl LeaseClientRequest {
    #[must_use]
    pub fn new(meta: ClientFrameMeta, frame: Result<LeaseClientFrame, String>) -> Self {
        Self { meta, frame }
    }
}

/// Crate-private lease request with hot-path fields resolved before family dispatch.
#[derive(Debug, Clone)]
pub struct PreparedLeaseClientRequest {
    pub meta: ClientFrameMeta,
    pub frame: Result<PreparedLeaseOperation, String>,
}

impl PreparedLeaseClientRequest {
    #[must_use]
    pub(crate) fn new(
        meta: ClientFrameMeta,
        frame: Result<PreparedLeaseOperation, String>,
    ) -> Self {
        Self { meta, frame }
    }
}

/// Lease operation classified after wire parsing and session owner scoping.
#[derive(Debug, Clone)]
pub enum PreparedLeaseOperation {
    Acquire {
        key: LeaseKey,
        owner_id: String,
        ttl_secs: u64,
        wait_seconds: u32,
    },
    Extend {
        key: LeaseKey,
        owner_id: String,
        fencing_token: u64,
        ttl_secs: u64,
    },
    Release {
        key: LeaseKey,
        owner_id: String,
        fencing_token: u64,
    },
    Query {
        key: LeaseKey,
    },
}

/// Lease request classified after wire parsing.
#[derive(Debug, Clone)]
pub enum LeaseClientFrame {
    Op(LeaseMessage),
    Sub(LeaseSubscriptionMessage),
}

/// Typed Lease response to be encoded at the transport edge.
#[derive(Debug, Clone)]
pub struct LeaseClientResponse {
    pub meta: ClientFrameMeta,
    pub response: LeaseResponse,
}

impl LeaseClientResponse {
    #[must_use]
    pub fn new(meta: ClientFrameMeta, response: LeaseResponse) -> Self {
        Self { meta, response }
    }
}

/// Typed Lease watch notification to be encoded at the transport edge.
#[derive(Debug, Clone)]
pub struct LeaseClientNotification {
    pub session_id: u64,
    pub route_family: RouteFamily,
    pub subscription_id: u64,
    pub route: Route,
    pub payload: Bytes,
}

impl LeaseClientNotification {
    pub fn new(
        session_id: u64,
        route_family: RouteFamily,
        subscription_id: u64,
        route: Route,
        payload: Bytes,
    ) -> Self {
        Self {
            session_id,
            route_family,
            subscription_id,
            route,
            payload,
        }
    }
}

/// Lease operation responses
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseResponse {
    /// Lease successfully acquired.
    ///
    /// Fencing tokens are monotonic across this broker process, not scoped to
    /// one lease key. Tokens from different lease identities are opaque and
    /// must never be ordered or compared with each other.
    Acquired { fencing_token: u64 },

    /// Lease already held by this owner (idempotent acquire)
    AlreadyHeld { fencing_token: u64 },

    /// Acquire request queued and waiting for lease to become available
    ///
    /// The client should wait for a response with either Acquired, Timeout, or error.
    /// The `fencing_token` is provisional and will be confirmed when the lease is granted.
    Queued { fencing_token: u64 },

    /// Already waiting for this lease with the same `owner_id`
    ///
    /// A second Acquire(wait) from the same owner while one is already pending.
    /// Returns the existing queued state rather than queuing twice.
    AlreadyQueued { fencing_token: u64 },

    /// Acquire request timed out before lease became available
    ///
    /// The client waited the full `wait_seconds` duration but the lease
    /// remained unavailable (held by another owner).
    Timeout,

    /// Too many waiters queued for this lease
    ///
    /// The pending queue depth has reached `max_queue_depth`.
    /// Reject this acquire to prevent unbounded memory growth.
    /// The client should back off and retry later.
    QueueFull { pending_count: usize },

    /// Broker-wide held-key or waiter capacity has been reached.
    ///
    /// The acquire was not applied. The client should back off and retry.
    Busy,

    /// Lease successfully extended. The returned token has the same
    /// per-process, cross-key non-comparability contract as `Acquired`.
    Extended { fencing_token: u64 },

    /// Lease successfully released
    Released,

    /// Lease is held by another owner
    HeldByOther { current_owner: String },

    /// The lease is free, or another owner holds it and the token is not older
    /// than theirs.
    NotHeld,

    /// The lease is live and the token is older than its current one, or the
    /// holder itself sent a wrong token. Only the holder is told the current
    /// token.
    Fenced { current_token: Option<u64> },

    /// Lease has expired
    Expired,

    /// Lease does not exist (query only)
    NotFound,

    /// Lease status (query only)
    Status {
        owner_id: String,
        fencing_token: u64,
        expires_in_secs: u64,
        pending_waiters: usize,
    },

    /// Request rejected before lease state was touched.
    Error(String),
    /// The family failed before the request could be answered.
    BackendError(String),

    /// Lease subscription route is not an exact three-segment `lease://` route.
    InvalidSubscriptionRoute(String),

    /// The session already has as many Lease subscriptions as it may have.
    SubscriptionLimit,

    /// `LIST` selector failed the shared depth-three pattern grammar.
    InvalidListPattern(String),

    /// `LIST` cursor did not match the selector, `RouteFamily`, or broker
    /// lifetime it was issued from, or the snapshot it names was evicted or
    /// already exhausted.
    InvalidListCursor,

    /// One page of the current held-lease inventory matching a `LIST`
    /// selector. `next_cursor` is `Some` when more matching items remain.
    ListPage {
        items: Vec<LeaseListItem>,
        next_cursor: Option<LeaseListCursor>,
    },

    /// Successfully subscribed to lease notifications
    SubscribeOk { subscription_id: u64 },

    /// Successfully unsubscribed from lease notifications
    UnsubscribeOk,
}
