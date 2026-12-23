//! Lease domain: ephemeral in-memory coordination
//!
//! Leases are a single-broker coordination primitive with TTL-based ownership
//! and fencing tokens for ordering inside one running process. They are not a
//! durable or distributed lease service, and state is expected to disappear on
//! broker restart or session disconnect.
//!
//! # Contract
//!
//! - **Exclusive ownership**: one owner per lease within the running broker
//! - **Fencing tokens**: process-local monotonic tokens used only while the
//!   broker instance is alive
//! - **TTL-based expiration**: leases expire when their local TTL elapses
//! - **Explicit lease watches**: clients can subscribe to `LEASE_NOTIFY (409)`
//!   for concrete lease routes without polling
//! - **Session cleanup**: disconnect removes session-owned lease state
//! - **No recovery**: restart-loss is expected and must remain visible in tests
//!
//! # Route Format
//!
//! Leases use hierarchical routes: `lease://{realm}/{area}/{resource}`
//!
//! Example: `lease://acme/locks/db-migration`
//!
//! Lease identity is `(family_id, realm, area, resource)` extracted from the route.
//!
//! # Fencing Token Scope
//!
//! Each acquisition returns a token that is only meaningful inside the current
//! broker process. A restart resets the token lineage, so clients must not treat
//! tokens as cluster-wide or durable identifiers.

pub mod metrics;
pub mod protocol;
pub(crate) mod sink;
pub use sink::LeaseDomain;

pub use metrics::LeaseMetrics;
pub use protocol::{
    LeaseClientFrame, LeaseClientNotification, LeaseClientRequest, LeaseClientResponse,
    LeaseMessage, LeaseResponse, LeaseSubscriptionMessage,
};

/// Check a Lease route for authorization and return it unchanged.
///
/// Every route must start with exactly `lease://`. No other form is rewritten
/// into a Lease route, so the authorized route is the one the sink reads.
///
/// - **Concrete routes** (`ACQUIRE`/`RENEW`/`RELEASE`/`QUERY`) are split by the
///   same function `LeaseKey` uses.
///
/// - **Selectors** (`SUBSCRIBE`/`UNSUBSCRIBE`/`LIST`) may contain `*` and `**`,
///   which let them have fewer or more than three segments. Ingress and the
///   sink both compile them with `compile_registration_pattern`, which checks
///   the grammar (routing-design.md §4). The codec refuses a wildcard in a
///   concrete operation before it gets here.
///
/// # Errors
/// Returns an error if the route is neither a Lease selector nor a concrete Lease route.
pub fn canonical_auth_route(route: &str) -> Result<std::borrow::Cow<'_, str>, String> {
    if route.contains('*') {
        protocol::lease_path(route)?;
    } else {
        protocol::concrete_segments(route)?;
    }
    Ok(std::borrow::Cow::Borrowed(route))
}
