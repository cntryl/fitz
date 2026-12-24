use crate::domain::cron::CronSchedule;
use crate::domain::protocol::{ScheduleCreateEntry, ScheduleDeliveryMode, ScheduleListEntry};
use crate::domain::store::{ScheduleInsert, ScheduleStore};
use bytes::Bytes;
use fitz_core::runtime::clock::Clock;
use fitz_core::runtime::routing::RouteFamily;
use rustc_hash::FxBuildHasher;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

pub(super) type FastMap<K, V> = HashMap<K, V, FxBuildHasher>;
pub(super) type FastSet<K> = HashSet<K, FxBuildHasher>;

/// One schedule. Every index of the actor shares the route text in `entry`, and
/// all schedules with the same cron expression share its text and parsed form.
#[derive(Debug, Clone)]
pub(super) struct ScheduleDef {
    /// The definition, as LIST returns it.
    pub(super) entry: Arc<ScheduleListEntry>,
    pub(super) cron: Arc<CronSchedule>,
    /// Next fire in UNIX epoch milliseconds, as stored in the definition row.
    pub(super) next_fire_ms: u64,
    /// Last acknowledged live handoff timestamp in UNIX epoch milliseconds.
    pub(super) last_fire_ms: Option<u64>,
    /// Total acknowledged live handoffs recorded for this definition.
    pub(super) executions_total: u64,
}

/// A checked definition that is not part of the actor's state yet.
pub(super) struct PendingDefinition {
    pub(super) entry: ScheduleCreateEntry,
    pub(super) cron: Arc<CronSchedule>,
    pub(super) next_fire_ms: u64,
    pub(super) last_fire_ms: Option<u64>,
    pub(super) executions_total: u64,
}

impl PendingDefinition {
    pub(super) fn as_insert(&self) -> ScheduleInsert<'_> {
        ScheduleInsert {
            route: &self.entry.route,
            cron: &self.entry.cron,
            delivery_mode: self.entry.delivery_mode,
            payload: &self.entry.payload,
            next_fire_ms: self.next_fire_ms,
            last_fire_ms: self.last_fire_ms,
            executions_total: self.executions_total,
        }
    }
}

pub(super) struct PendingScheduleFire {
    pub(super) route: Arc<str>,
    pub(super) next_fire_ms: u64,
    pub(super) previous_fire_ms: u64,
}

/// What a load does with stored fire times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StoredFireTimes {
    /// Process start: skip occurrences missed while the broker was down, and
    /// repair times that an older broker or a wrong clock left behind.
    Resume,
    /// Reload while running: a passed occurrence is still owed, so keep its
    /// fire time and let the next scan claim it.
    Keep,
}

pub(super) struct PendingClaim {
    pub(super) payload: Bytes,
    pub(super) delivery_mode: ScheduleDeliveryMode,
    pub(super) claimed_at_ms: u64,
}

/// Durable schedule coordinator for one route family.
///
/// Persisted schedule definitions and pending claimed occurrences survive broker
/// restart and downtime through Midge. Live subscriptions and live notify
/// routing stay session-scoped and ephemeral. The in-memory heap is only a
/// derived accelerator: authoritative state lives in the persisted definition
/// row, and the heap is rebuilt from those rows on every load.
pub struct ScheduleActor {
    /// `RouteFamily` for storage column family mapping.
    pub(super) family: RouteFamily,
    /// Durable schedule storage for current schedule definitions and claims.
    pub(super) store: ScheduleStore,
    /// Latest ambiguous-commit generation loaded into this actor's cache.
    pub(super) reconciled_commit_generation: u64,
    /// The last reload failed, so nothing fires. A successful one clears this.
    pub(super) reload_failing: bool,
    /// In-memory schedule cache: route -> `ScheduleDef`.
    pub(super) schedules: FastMap<Arc<str>, ScheduleDef>,
    /// Routes of `schedules` in order, to serve LIST pages without sorting.
    pub(super) routes: BTreeSet<Arc<str>>,
    /// Parsed cron expressions in use by `schedules`, by their text.
    pub(super) crons: FastMap<Arc<str>, Arc<CronSchedule>>,
    pub(super) admin_changed_routes: FastSet<Arc<str>>,
    pub(super) admin_projection_reset: bool,
    /// Write options for persistence.
    pub(super) write_policy: fitz_storage::domains::WritePolicy,
    /// Last scan time to deduplicate rapid scans.
    pub(super) last_scan_time: Instant,
    /// Minimum interval between scans (deduplication window).
    pub(super) scan_dedup_window: std::time::Duration,
    /// The last scan filled its batch, so more occurrences may be due. The next
    /// scan continues that burst and is exempt from the deduplication window.
    pub(super) due_backlog: bool,
    /// Splits the claims of a scan. Without effect until they exceed what storage
    /// accepts in one transaction. That limit follows from the memory budget, so
    /// later scans split right away.
    pub(super) max_bytes_per_claim_commit: usize,
    /// Reports when storage keeps refusing claims.
    pub(super) claim_outage: super::claim_outage::ClaimOutage,
    /// Derived min-heap of due timestamps keyed by route. Stale entries are
    /// tolerated and ignored by comparing each popped timestamp against the
    /// current definition's `next_fire_ms`.
    pub(super) ready_heap: BinaryHeap<(Reverse<u64>, Arc<str>)>,
    /// Durably claimed occurrences awaiting acknowledged handoff into the live
    /// publish path.
    pub(super) pending_claimed_occurrences: BTreeMap<(u64, Arc<str>), PendingClaim>,
    /// Route-local fire times for bounded cancellation without scanning every
    /// pending occurrence in the route family.
    pub(super) pending_fire_times_by_route: FastMap<Arc<str>, BTreeSet<u64>>,
    /// Injected wall-clock and monotonic time source. Fire times use only the
    /// wall clock, read once per operation. Converting them to `Instant` and
    /// back reads both clocks again and can move a time off its minute.
    pub(super) clock: Arc<dyn Clock>,
    /// Number of schedules normalized forward when this process started.
    pub(super) overdue_normalizations: u64,
}
