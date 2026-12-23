use crate::domain::cron::CronSchedule;
use crate::domain::protocol::{ScheduleDeliveryMode, ScheduleListEntry};
use crate::domain::route_grammar::ConcreteScheduleRoute;
use crate::domain::store::ScheduleStore;
use bytes::Bytes;
use fitz_core::runtime::clock::Clock;
use fitz_core::runtime::routing::RouteFamily;
use rustc_hash::FxBuildHasher;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

pub(super) type FastMap<K, V> = HashMap<K, V, FxBuildHasher>;
pub(super) type FastSet<K> = HashSet<K, FxBuildHasher>;

/// Schedule definition plus actor-local timing accelerators.
#[derive(Debug, Clone)]
pub(super) struct ScheduleDef {
    /// Route string (unique identity for this schedule)
    pub(super) route: String,
    /// Parsed concrete route parts reused by hot storage-key paths.
    pub(super) route_parts: ConcreteScheduleRoute,
    /// Cron expression (when to fire)
    pub(super) cron: String,
    pub(super) delivery_mode: ScheduleDeliveryMode,
    /// Parsed cron schedule (cached to avoid reparsing)
    pub(super) parsed_cron: CronSchedule,
    /// Payload bytes handed to the live publish path when an occurrence is claimed.
    pub(super) payload: Bytes,
    /// Next fire time calculated from cron + current time
    pub(super) next_fire_time: Instant,
    /// Exact next-fire timestamp stored in the durable definition row
    pub(super) next_fire_ms: u64,
    /// Last acknowledged live handoff timestamp in UNIX epoch milliseconds.
    pub(super) last_fire_ms: Option<u64>,
    /// Total acknowledged live handoffs recorded for this definition.
    pub(super) executions_total: u64,
    /// Internal index into the actor's mutable LIST backing store.
    pub(super) list_index: usize,
}

pub(super) struct PendingScheduleCreate {
    pub(super) route: String,
    pub(super) route_parts: ConcreteScheduleRoute,
    pub(super) cron: String,
    pub(super) delivery_mode: ScheduleDeliveryMode,
    pub(super) parsed_cron: CronSchedule,
    pub(super) payload: Bytes,
    pub(super) next_fire_time: Instant,
    pub(super) next_fire_ms: u64,
    pub(super) previous_fire_ms: Option<u64>,
    pub(super) last_fire_ms: Option<u64>,
    pub(super) executions_total: u64,
    pub(super) previous_list_index: Option<usize>,
}

pub(super) struct PendingScheduleFire {
    pub(super) route: String,
    pub(super) next_fire_time: Instant,
    pub(super) next_fire_ms: u64,
    pub(super) previous_fire_ms: u64,
}

/// What a load does with definitions whose fire time has already passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OverdueLoad {
    /// Process start: skip occurrences missed while the broker was down.
    SkipForward,
    /// Reload while running: the occurrence is still owed, so keep its fire
    /// time and let the next scan claim it.
    KeepDue,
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
    pub(super) schedules: FastMap<String, ScheduleDef>,
    /// Parsed cron expressions reused across repeated creates/upserts.
    pub(super) cron_cache: FastMap<String, CronSchedule>,
    pub(super) cron_cache_order: VecDeque<String>,
    /// Canonical mutable LIST backing store.
    pub(super) list_entries: Vec<Arc<ScheduleListEntry>>,
    /// Route-ordered index used to serve bounded LIST pages without sorting all definitions.
    pub(super) list_entries_by_route: BTreeMap<String, Arc<ScheduleListEntry>>,
    pub(super) admin_changed_routes: FastSet<String>,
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
    /// Derived min-heap of due timestamps keyed by route. Stale entries are
    /// tolerated and ignored by comparing each popped timestamp against the
    /// current definition's `next_fire_ms`.
    pub(super) ready_heap: BinaryHeap<(Reverse<u64>, String)>,
    /// Durably claimed occurrences awaiting acknowledged handoff into the live
    /// publish path.
    pub(super) pending_claimed_occurrences: BTreeMap<(u64, String), PendingClaim>,
    /// Route-local fire times for bounded cancellation without scanning every
    /// pending occurrence in the route family.
    pub(super) pending_fire_times_by_route: FastMap<String, BTreeSet<u64>>,
    /// Injected wall-clock and monotonic time source.
    pub(super) clock: Arc<dyn Clock>,
    /// Number of schedules normalized forward when this process started.
    pub(super) overdue_normalizations: u64,
}
