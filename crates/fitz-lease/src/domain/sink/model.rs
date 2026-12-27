// Lease domain sink for ephemeral in-memory coordination on the current broker
// process.
//
// The boot path mirrors the current process lease state into the admin read
// model. Lease ownership, wait queues, and subscriptions are expected to
// vanish on broker restart, and disconnect cleanup removes any session-owned
// lease state immediately. Fencing tokens are process-local and must not be
// interpreted as durable or cross-node identifiers.

use super::held_leases::HeldLeases;
use super::waiter_queues::WaiterQueues;
use crate::control::admin::LeaseRecord;
use crate::domain::LeaseMetrics;
use fitz_core::domains::subscription_state::{RoutedSubscription, RoutedSubscriptionSet};
use fitz_core::runtime::{ClientChannel, GuardedRequest, LastAnswer, Router};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) const LEASE_MAX_WAIT_SECONDS: u32 = 30;
pub(super) const LEASE_MAX_QUEUE_DEPTH: usize = 100;
/// Broker-wide cap on held lease keys, including keys between FIFO holders.
#[cfg(not(test))]
pub(super) const LEASE_MAX_HELD_KEYS: usize = 50_000;
/// A compact ceiling keeps the capacity behavior tests fast. The Lease LIST
/// retention tests hold fewer than this many keys.
#[cfg(test)]
pub(super) const LEASE_MAX_HELD_KEYS: usize = 1_024;
/// Broker-wide cap on pending acquires, in addition to the per-key queue cap.
#[cfg(not(test))]
pub(super) const LEASE_MAX_PENDING_ACQUIRES: usize = 100_000;
/// Two 50-waiter queues exercise the aggregate cap in unit tests.
#[cfg(test)]
pub(super) const LEASE_MAX_PENDING_ACQUIRES: usize = 100;
pub(super) const LEASE_ACTOR_REPLY_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Default)]
struct LeaseFamilyBudgetUsage {
    held_keys: usize,
    pending_acquires: usize,
}

#[derive(Default)]
struct LeaseStateBudgetCounts {
    held_keys: usize,
    pending_acquires: usize,
    families: HashMap<u64, LeaseFamilyBudgetUsage>,
}

/// One broker-wide admission budget shared by every `RouteFamily` actor.
#[derive(Default)]
pub(super) struct LeaseStateBudget {
    counts: Mutex<LeaseStateBudgetCounts>,
}

impl LeaseStateBudget {
    pub(super) fn try_reserve_held_key(&self, family: u64) -> bool {
        let mut counts = self.counts.lock();
        if counts.held_keys >= LEASE_MAX_HELD_KEYS {
            return false;
        }
        counts.held_keys += 1;
        counts.families.entry(family).or_default().held_keys += 1;
        true
    }

    pub(super) fn release_held_key(&self, family: u64) {
        let mut counts = self.counts.lock();
        let remove_family = {
            let Some(usage) = counts.families.get_mut(&family) else {
                return;
            };
            if usage.held_keys == 0 {
                return;
            }
            usage.held_keys -= 1;
            usage.held_keys == 0 && usage.pending_acquires == 0
        };
        counts.held_keys -= 1;
        if remove_family {
            counts.families.remove(&family);
        }
    }

    pub(super) fn try_reserve_waiter(&self, family: u64) -> bool {
        let mut counts = self.counts.lock();
        if counts.pending_acquires >= LEASE_MAX_PENDING_ACQUIRES {
            return false;
        }
        counts.pending_acquires += 1;
        counts.families.entry(family).or_default().pending_acquires += 1;
        true
    }

    pub(super) fn release_waiter(&self, family: u64) {
        let mut counts = self.counts.lock();
        let remove_family = {
            let Some(usage) = counts.families.get_mut(&family) else {
                return;
            };
            if usage.pending_acquires == 0 {
                return;
            }
            usage.pending_acquires -= 1;
            usage.held_keys == 0 && usage.pending_acquires == 0
        };
        counts.pending_acquires -= 1;
        if remove_family {
            counts.families.remove(&family);
        }
    }

    /// Discard all reservations owned by a family that failed closed.
    pub(super) fn release_family(&self, family: u64) {
        let mut counts = self.counts.lock();
        if let Some(usage) = counts.families.remove(&family) {
            counts.held_keys -= usage.held_keys;
            counts.pending_acquires -= usage.pending_acquires;
        }
    }

    /// `with_metrics` restarts all family actors and drops their ephemeral state.
    pub(super) fn reset(&self) {
        *self.counts.lock() = LeaseStateBudgetCounts::default();
    }
}

pub(super) struct SinkLeaseState {
    pub(super) owner_session_id: u64,
    /// When the lease ends. The record's expiry is only for display.
    pub(super) expiry: Instant,
    /// Owner, token and history, shared with the admin read model.
    pub(super) record: Arc<LeaseRecord>,
}

impl SinkLeaseState {
    /// When the key of a lease removed at `now` became free. An expired lease
    /// was free from its expiry on, however late that was noticed.
    pub(super) fn freed_at(&self, now: Instant) -> Instant {
        self.expiry.min(now)
    }
}

pub(super) struct PendingAcquire {
    pub(super) request: Option<GuardedRequest>,
    /// Correlation from the ACQUIRE that queued this waiter. A grant can arrive
    /// long after the request, so without it the client cannot tell which of
    /// its outstanding acquires was satisfied - the reason every client keeps a
    /// global lease-acquire gate today.
    pub(super) correlation: Option<std::num::NonZeroU64>,
    pub(super) owner_session_id: u64,
    pub(super) owner_id: String,
    pub(super) reply_destination: fitz_core::runtime::routing::RouteAddress,
    pub(super) reply_source: fitz_core::runtime::routing::RouteAddress,
    pub(super) channel: ClientChannel,
    pub(super) route_family: fitz_core::runtime::routing::RouteFamily,
    pub(super) queued_token: u64,
    pub(super) ttl_secs: u64,
    pub(super) expires_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct PendingAcquireRef {
    pub(super) key: crate::domain::protocol::LeaseKey,
    pub(super) queued_token: u64,
}

/// A `LIST` scan in progress or completed, retained only long enough for its
/// owning session to page through it.
///
/// Materialized eagerly, in one atomic pass, before the first page is ever
/// returned: `core.leases` is ordered primarily by `family`, so
/// the pass is bounded to exactly the requesting family's contiguous key
/// range (never another family's) and needs no separate sort — key order is
/// already route order. Once stored, `items` is the complete, fixed match
/// set for this scan: concurrent acquire/release/expiry/renew activity
/// elsewhere cannot add, remove, or change items already captured, so
/// pagination over it has no duplicates or omissions (issue #219 §2
/// snapshot consistency) — there is no partially-filled state that a later
/// request could observe mid-mutation.
///
/// `items` holds only the not-yet-served remainder: `store_and_serve` drains
/// each page off the front, so retained memory shrinks as a scan is paged
/// through rather than holding the full match set for the scan's entire
/// lifetime (issue #219 §8).
pub(super) struct LeaseListSnapshot {
    /// The session that issued `LIST`; disconnect cleanup removes this
    /// snapshot with the rest of that session's state (issue #219 §8).
    pub(super) session_id: u64,
    pub(super) family_id: fitz_core::runtime::routing::RouteFamily,
    pub(super) pattern_route: String,
    /// Only the not-yet-served remainder; see struct docs.
    pub(super) items: Vec<crate::domain::protocol::LeaseListItem>,
    /// A continuation can still be restored until its reply is accepted.
    pub(super) items_in_delivery: usize,
    /// Encoded byte cost of the remaining items and any continuation in delivery, so
    /// admission can enforce global and per-session memory ceilings without
    /// repeatedly walking every retained item.
    pub(super) retained_bytes: usize,
    /// How many items have been served across every prior page of this
    /// scan. A continuation cursor's offset must equal this exactly — not
    /// merely be within bounds — so a client cannot skip or replay items by
    /// presenting a modified offset against an otherwise-valid cursor.
    pub(super) served_count: u32,
    /// Set on creation and refreshed on every page served from this
    /// snapshot; the idle-TTL sweep and eviction-under-pressure both key off
    /// this, so a scan a client is actively paging through is the last to be
    /// reclaimed.
    pub(super) last_touched_at: Instant,
}

/// Broker-wide capacity coordinator for otherwise family-affine LIST work.
///
/// Family actors are the only callers that create, continue, or remove their
/// snapshots. Keeping the bounded inventory here preserves the pre-existing
/// global memory ceiling and least-recently-used eviction contract without
/// sharing lease ownership, waiter, or subscription state between families.
pub(super) struct LeaseListSnapshotCoordinator {
    snapshots: Mutex<HashMap<u64, LeaseListSnapshot>>,
}

impl LeaseListSnapshotCoordinator {
    pub(super) fn new() -> Self {
        Self {
            snapshots: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn lock(&self) -> parking_lot::MutexGuard<'_, HashMap<u64, LeaseListSnapshot>> {
        self.snapshots.lock()
    }
}

pub(super) struct LeaseAcquireRequest {
    pub(super) key: crate::domain::protocol::LeaseKey,
    pub(super) owner_session_id: u64,
    pub(super) owner_id: String,
    pub(super) ttl_secs: u64,
    pub(super) wait_seconds: u32,
    pub(super) reply_source: fitz_core::runtime::routing::RouteAddress,
    pub(super) reply_destination: Option<fitz_core::runtime::routing::RouteAddress>,
    pub(super) channel: ClientChannel,
    pub(super) route_family: fitz_core::runtime::routing::RouteFamily,
    pub(super) correlation: Option<std::num::NonZeroU64>,
}

/// Live lease coordination state for the current broker process only.
///
/// The state is intentionally single-broker and non-durable: disconnect cleanup
/// releases session-owned state, restart clears ownership and waiters, and
/// fencing tokens reset with the process.
pub(super) struct LeaseFamilyState {
    pub(super) activity: fitz_core::observability::activity::Writer,
    pub(super) route_family: fitz_core::runtime::routing::RouteFamily,
    pub(super) leases: HeldLeases,
    /// Keys whose global lease slot survives the handoff from one holder to
    /// the next. Shares key route storage and makes slot release idempotent.
    pub(super) reserved_held_keys: HashSet<crate::domain::protocol::LeaseKey>,
    pub(super) session_leases: HashMap<u64, HashSet<crate::domain::protocol::LeaseKey>>,
    /// Waiters for held keys. Whatever frees a key also advances its queue, so
    /// a free key has none.
    pub(super) pending_acquires: WaiterQueues,
    pub(super) session_waiters: HashMap<u64, HashSet<PendingAcquireRef>>,
    /// Sessions disconnect cleanup has already run for; guards against a
    /// stale queued request recreating a lease/waiter/subscription. See
    /// `cleanup.rs`.
    pub(super) cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions,
    /// Process-local fencing token counter; resets on broker restart.
    pub(super) next_token: Arc<AtomicU64>,
    pub(super) state_budget: Arc<LeaseStateBudget>,
    pub(super) last_answer: Arc<LastAnswer>,
    pub(super) router: Arc<Router>,
    pub(super) families: HashMap<u64, RoutedSubscriptionSet<LeaseSubscription>>,
    pub(super) next_sub_id: Arc<AtomicU64>,
    /// Process-local keyed derivation for public holder incarnations. Keeping
    /// the key beside the ephemeral Lease universe makes incarnations stable
    /// within one broker lifetime without exposing invertible session IDs.
    pub(super) holder_incarnation_hasher: Arc<std::collections::hash_map::RandomState>,
    /// Outstanding `LIST` snapshots awaiting continuation, keyed by opaque
    /// snapshot ID. Bounded to
    /// `crate::domain::protocol::LEASE_LIST_MAX_SNAPSHOTS` entries.
    pub(super) list_snapshots: Arc<LeaseListSnapshotCoordinator>,
    pub(super) next_list_snapshot_id: Arc<AtomicU64>,
    pub(super) admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    pub(super) metrics: Option<LeaseMetrics>,
}

pub(super) struct LeaseFamilyRuntime<'a> {
    pub(super) core: &'a mut LeaseFamilyState,
    pub(super) active: &'a AtomicBool,
}

#[derive(Clone, Copy, Default)]
pub(super) struct LeaseLiveCounts {
    pub(super) leases: usize,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) subscriptions: usize,
    pub(super) waiters: usize,
}

pub(super) enum LeaseDomainCommand {
    Deliver(GuardedRequest),
    CleanupSession(u64, crossbeam_channel::Sender<()>),
    #[cfg(any(test, feature = "test-support"))]
    ReadLiveCounts(crossbeam_channel::Sender<LeaseLiveCounts>),
    ReadWaiters(fitz_core::runtime::AdminReply<Vec<crate::control::admin::LeaseWaiterInfo>>),
    /// Timer sweep. At most one per family is queued or running.
    SweepExpiredState(fitz_core::runtime::PeriodicPermit),
    #[cfg(any(test, feature = "benchkit"))]
    ApplyAcquireForBench(
        LeaseAcquireRequest,
        crossbeam_channel::Sender<crate::domain::protocol::LeaseResponse>,
    ),
    #[cfg(any(test, feature = "benchkit"))]
    ApplyReleaseForBench(
        crate::domain::protocol::LeaseKey,
        String,
        u64,
        crossbeam_channel::Sender<crate::domain::protocol::LeaseResponse>,
    ),
    #[cfg(test)]
    ApplyAcquireForTests(
        LeaseAcquireRequest,
        crossbeam_channel::Sender<crate::domain::protocol::LeaseResponse>,
    ),
    #[cfg(test)]
    ApplyExtendForTests(
        crate::domain::protocol::LeaseKey,
        String,
        u64,
        u64,
        crossbeam_channel::Sender<crate::domain::protocol::LeaseResponse>,
    ),
    #[cfg(test)]
    ExpireLeaseForTests(
        crate::domain::protocol::LeaseKey,
        crossbeam_channel::Sender<bool>,
    ),
    #[cfg(test)]
    ApplyListForTests(
        fitz_core::runtime::routing::RouteFamily,
        fitz_core::runtime::routing::Route,
        Option<crate::domain::protocol::LeaseListCursor>,
        Option<u32>,
        u64,
        crossbeam_channel::Sender<crate::domain::protocol::LeaseResponse>,
    ),
    #[cfg(test)]
    ReadPendingWaiterCountForTests(
        crate::domain::protocol::LeaseKey,
        crossbeam_channel::Sender<usize>,
    ),
    PanicForFailpoint,
    #[cfg(test)]
    BlockForTests(
        crossbeam_channel::Sender<()>,
        crossbeam_channel::Receiver<()>,
    ),
    #[cfg(test)]
    InspectForTests(
        Box<dyn FnOnce(&mut LeaseFamilyState) + Send>,
        crossbeam_channel::Sender<()>,
    ),
    #[cfg(test)]
    SweepListSnapshotsForTests(crossbeam_channel::Sender<()>),
}

/// Production mailbox adapter for Lease semantics.
pub struct LeaseDomain {
    pub(super) config: LeaseDomainConfig,
    pub(super) active: Arc<AtomicBool>,
    pub(super) family_runtime: fitz_core::runtime::FamilyActorPoolRuntime<LeaseDomainCommand>,
    pub(super) route_families: Vec<fitz_core::runtime::routing::RouteFamily>,
    /// Whether each of `route_families` has a sweep queued or running.
    pub(super) sweeps_taken: Vec<Arc<AtomicBool>>,
}

#[derive(Clone)]
pub(super) struct LeaseDomainConfig {
    pub(super) last_answer: Arc<LastAnswer>,
    pub(super) next_token: Arc<AtomicU64>,
    pub(super) state_budget: Arc<LeaseStateBudget>,
    pub(super) router: Arc<Router>,
    pub(super) next_sub_id: Arc<AtomicU64>,
    pub(super) holder_incarnation_hasher: Arc<std::collections::hash_map::RandomState>,
    pub(super) list_snapshots: Arc<LeaseListSnapshotCoordinator>,
    pub(super) next_list_snapshot_id: Arc<AtomicU64>,
    pub(super) admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    pub(super) metrics: Option<LeaseMetrics>,
}

pub(super) struct LeaseSubscription {
    pub(super) route: fitz_core::runtime::matcher::Pattern,
    pub(super) session_id: u64,
    pub(super) route_address: fitz_core::runtime::routing::RouteAddress,
    pub(super) subscription_id: u64,
}

impl RoutedSubscription for LeaseSubscription {
    fn metric_domain() -> &'static str {
        "lease"
    }

    fn pattern(&self) -> &fitz_core::runtime::matcher::Pattern {
        &self.route
    }

    fn session_id(&self) -> u64 {
        self.session_id
    }

    fn subscription_id(&self) -> u64 {
        self.subscription_id
    }
}
