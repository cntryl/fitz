use super::delivery_strategy::RoundRobinCursor;
use crate::domain::ScheduleMetrics;
use fitz_core::runtime::matcher::Pattern;
use fitz_core::runtime::{FamilyActorIngress, GuardedRequest, LastAnswer, Router};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::time::Instant;

pub(super) const EXECUTIONS_WINDOW_MS: u64 = 60_000;

/// Scans in a row without a full recipient after which a due burst runs at full
/// speed again. The timer scans every 250 ms, so this is ten seconds.
pub(super) const FULL_RECIPIENT_PACED_SCANS: u32 = 40;

pub(super) fn duration_millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub(super) fn now_epoch_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

/// Drop entries from before the executions window. One from the future was
/// counted before the clock was set back, and would keep all others.
pub(super) fn drop_old_acknowledgements(acknowledged_ms: &mut VecDeque<u64>, now_ms: u64) {
    let window = now_ms.saturating_sub(EXECUTIONS_WINDOW_MS)..=now_ms;
    while acknowledged_ms
        .front()
        .is_some_and(|acknowledged| !window.contains(acknowledged))
    {
        acknowledged_ms.pop_front();
    }
}

pub(super) type PendingFireKey = (u64, Arc<str>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PendingFireState {
    Claimed,
    HandedOff,
    Acknowledged,
}

pub(super) type PendingFireStates = HashMap<PendingFireKey, PendingFireState>;

pub(super) struct ScheduleSubscription {
    pub(super) pattern: Pattern,
    pub(super) session_id: u64,
    pub(super) subscription_id: u64,
    pub(super) subscriber: fitz_core::runtime::routing::RouteAddress,
}

impl fitz_core::domains::subscription_state::RoutedSubscription for ScheduleSubscription {
    fn metric_domain() -> &'static str {
        "schedule"
    }

    fn pattern(&self) -> &Pattern {
        &self.pattern
    }
    fn session_id(&self) -> u64 {
        self.session_id
    }
    fn subscription_id(&self) -> u64 {
        self.subscription_id
    }
}

pub(super) struct ScheduleSubscriptionSet {
    pub(super) subscriptions:
        fitz_core::domains::subscription_state::RoutedSubscriptionSet<ScheduleSubscription>,
    pub(super) round_robin_cursors: HashMap<String, RoundRobinCursor>,
    /// Live registrations per pattern. While one remains, removing another with
    /// the same pattern cannot leave a cursor unmatched.
    pattern_counts: HashMap<String, usize>,
    /// How often all cursors were visited.
    #[cfg(test)]
    pub(super) cursor_passes: usize,
}

impl ScheduleSubscriptionSet {
    pub(super) fn new() -> Self {
        Self {
            subscriptions: fitz_core::domains::subscription_state::RoutedSubscriptionSet::new(),
            round_robin_cursors: HashMap::new(),
            pattern_counts: HashMap::new(),
            #[cfg(test)]
            cursor_passes: 0,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.subscriptions.is_empty()
    }

    pub(super) fn subscription_count(&self) -> usize {
        self.subscriptions.subscription_count()
    }

    pub(super) fn find_existing_id(&self, session_id: u64, route: &str) -> Option<u64> {
        self.subscriptions.find_existing_id(session_id, route)
    }

    pub(super) fn insert(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        subscription: ScheduleSubscription,
    ) {
        *self
            .pattern_counts
            .entry(subscription.pattern.route().to_string())
            .or_insert(0) += 1;
        self.subscriptions.insert(family, subscription);
    }

    pub(super) fn remove_session_route(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        session_id: u64,
        route: &str,
    ) -> usize {
        let removed = self
            .subscriptions
            .remove_session_pattern(family, session_id, route);
        if removed > 0 {
            self.release_patterns(family, &[Pattern::new(route)]);
        }
        removed
    }

    pub(super) fn remove_session(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        session_id: u64,
    ) -> usize {
        let patterns: Vec<Pattern> = self
            .subscriptions
            .values_for_session(session_id)
            .map(|subscription| subscription.pattern.clone())
            .collect();
        let removed = self.subscriptions.remove_session(family, session_id);
        self.release_patterns(family, &patterns);
        removed
    }

    pub(super) fn matching_ids(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        route: &str,
    ) -> Vec<u64> {
        self.subscriptions.matching_ids(family, route)
    }

    /// Drop the fairness cursor of a cancelled schedule.
    pub(super) fn forget_cursor(&mut self, route: &str) {
        self.round_robin_cursors.remove(route);
    }

    /// Account for one removed registration of each of `patterns`, and drop the
    /// cursors that no live registration matches any more. However many
    /// wildcards went, this visits every cursor once at most.
    fn release_patterns(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        patterns: &[Pattern],
    ) {
        let subscriptions = &self.subscriptions;
        let matched = |route: &str| !subscriptions.matching_ids(family, route).is_empty();
        let mut wildcard_gone = false;
        for pattern in patterns {
            if let Some(count) = self.pattern_counts.get_mut(pattern.route()) {
                *count -= 1;
                if *count > 0 {
                    continue;
                }
            }
            self.pattern_counts.remove(pattern.route());
            if pattern.is_wildcard() {
                wildcard_gone = true;
            } else if self.round_robin_cursors.contains_key(pattern.route())
                && !matched(pattern.route())
            {
                self.round_robin_cursors.remove(pattern.route());
            }
        }
        if wildcard_gone {
            #[cfg(test)]
            {
                self.cursor_passes += 1;
            }
            self.round_robin_cursors.retain(|route, _| matched(route));
        }
    }
}

pub(super) struct ScheduleFamilyState {
    pub(super) activity: fitz_core::observability::activity::Writer,
    pub(super) route_family: fitz_core::runtime::routing::RouteFamily,
    pub(super) store: crate::domain::ScheduleStore,
    pub(super) actor: Option<crate::domain::ScheduleActor>,
    pub(super) subscriptions: ScheduleSubscriptionSet,
    /// Sessions disconnect cleanup has already run for; guards against a
    /// stale queued request recreating a subscription. See `cleanup.rs`.
    pub(super) cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions,
    pub(super) next_sub_id: Arc<AtomicU64>,
    pub(super) router: Arc<Router>,
    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    pub(super) admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    /// Total number of live publish handoffs that failed to route.
    pub(super) live_publish_failures: u64,
    /// Total number of pending-fire acknowledgement persistence failures.
    pub(super) ack_failures: u64,
    /// Pending fire claims already handed off to the live publish path in this
    /// broker process but still waiting for durable acknowledgement retry.
    pub(super) pending_ack_retries: HashMap<u64, PendingFireStates>,
    /// Rolling window of acknowledged handoff timestamps for executions-per-minute.
    pub(super) recent_acknowledgement_ms: VecDeque<u64>,
    /// Write options for schedule persistence.
    pub(super) write_policy: fitz_storage::domains::WritePolicy,
    pub(super) metrics: Option<ScheduleMetrics>,
    /// Where this family publishes its live counts for admin reads.
    pub(super) published_counts: Arc<fitz_core::runtime::FamilySlot<ScheduleLiveCounts>>,
    /// Nothing was stored for this family when it started, so it has nothing
    /// to load.
    pub(super) nothing_stored: bool,
    /// The oldest pending claim and when it was last looked for.
    pub(super) oldest_claim: Option<(std::time::Instant, u64)>,
    /// This family's own mailbox, used to queue follow-up scans.
    pub(super) ingress: FamilyActorIngress<ScheduleDomainCommand>,
    /// A follow-up scan is waiting in the normal lane.
    pub(super) follow_up_scan_queued: bool,
    /// A recipient was full since the last scan began.
    pub(super) recipient_full: bool,
    /// How many more scans of the current due burst the timer paces, because a
    /// recipient was full. Speeding up again at once would fill the same
    /// recipient again and lose more of its notifications.
    pub(super) timer_paced_scans: u32,
}

/// Runtime body methods intentionally share names with their sink wrapper methods:
/// the wrapper crosses the mailbox, while the runtime body performs the work.
pub(super) struct ScheduleDomainRuntime<'a> {
    pub(super) core: &'a mut ScheduleFamilyState,
}

#[derive(Clone, Default)]
pub(super) struct ScheduleLiveCounts {
    /// Whether the stored schedules and claims are in these counts.
    pub(super) loaded: bool,
    pub(super) subscriptions: usize,
    pub(super) schedules: usize,
    pub(super) pending_fires: usize,
    pub(super) executions_per_minute: f64,
    pub(super) notify_failures: u64,
    pub(super) ack_failures: u64,
    pub(super) pending_ack_retries: usize,
    /// A time, not an age, so that the age grows while the family is busy.
    pub(super) oldest_pending_claimed_at_ms: Option<u64>,
    pub(super) overdue_normalizations: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleRunNowOutcome {
    HandoffAccepted,
    NoLiveSubscriptions,
    NoHandoffAccepted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleRunNowResult {
    pub delivery_mode: crate::domain::ScheduleDeliveryMode,
    pub matched_subscriptions: usize,
    pub attempted_handoffs: usize,
    pub accepted_handoffs: usize,
    pub outcome: ScheduleRunNowOutcome,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ScheduleRunNowError {
    /// The route is not a concrete `schedule://realm/area/resource/operation`.
    InvalidRoute(String),
    DomainUnavailable,
    /// The family cannot reload its definitions, so it cannot say whether the
    /// schedule exists.
    StorageUnavailable(String),
    Enqueue(fitz_core::runtime::FamilyActorEnqueueError),
    ReplyTimeout {
        timeout: std::time::Duration,
    },
    ReplyDisconnected,
    CommandExpired,
}

impl ScheduleRunNowError {
    pub(super) fn from_reply_wait(
        error: crossbeam_channel::RecvTimeoutError,
        timeout: std::time::Duration,
    ) -> Self {
        match error {
            crossbeam_channel::RecvTimeoutError::Timeout => Self::ReplyTimeout { timeout },
            crossbeam_channel::RecvTimeoutError::Disconnected => Self::ReplyDisconnected,
        }
    }
}

impl std::fmt::Display for ScheduleRunNowError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRoute(message) => formatter.write_str(message),
            Self::DomainUnavailable => formatter.write_str("Schedule domain is not initialized"),
            Self::StorageUnavailable(error) => write!(
                formatter,
                "schedule storage is unavailable; no handoff was attempted: {error}"
            ),
            Self::Enqueue(error) => write!(
                formatter,
                "schedule run-now enqueue failed; no handoff was attempted: {error}"
            ),
            Self::ReplyTimeout { timeout } => write!(
                formatter,
                "schedule run-now reply deadline exceeded after {}ms",
                timeout.as_millis()
            ),
            Self::ReplyDisconnected => {
                formatter.write_str("schedule run-now reply channel disconnected")
            }
            Self::CommandExpired => formatter.write_str(
                "schedule run-now command expired before execution; no handoff was attempted",
            ),
        }
    }
}

impl std::error::Error for ScheduleRunNowError {}

impl ScheduleLiveCounts {
    pub(super) fn merge(mut self, other: &Self) -> Self {
        self.subscriptions = self.subscriptions.saturating_add(other.subscriptions);
        self.schedules = self.schedules.saturating_add(other.schedules);
        self.pending_fires = self.pending_fires.saturating_add(other.pending_fires);
        self.executions_per_minute += other.executions_per_minute;
        self.notify_failures = self.notify_failures.saturating_add(other.notify_failures);
        self.ack_failures = self.ack_failures.saturating_add(other.ack_failures);
        self.pending_ack_retries = self
            .pending_ack_retries
            .saturating_add(other.pending_ack_retries);
        self.oldest_pending_claimed_at_ms = self
            .oldest_pending_claimed_at_ms
            .into_iter()
            .chain(other.oldest_pending_claimed_at_ms)
            .min();
        self.overdue_normalizations = self
            .overdue_normalizations
            .saturating_add(other.overdue_normalizations);
        self
    }
}

pub(super) enum ScheduleDomainCommand {
    Deliver(GuardedRequest),
    CleanupSession(u64, crossbeam_channel::Sender<()>),
    #[cfg(test)]
    ReadLiveCounts(crossbeam_channel::Sender<ScheduleLiveCounts>),
    ReadPendingClaims(
        fitz_core::runtime::routing::RouteFamily,
        fitz_core::runtime::AdminReply<Vec<crate::control::admin::SchedulePendingClaimInfo>>,
    ),
    RefreshAdminSnapshotIfDirty(crossbeam_channel::Sender<()>),
    /// Timer scan. At most one per family is queued or running.
    ScanDueSchedules(fitz_core::runtime::PeriodicPermit),
    /// Follow-up scan that continues a due burst.
    ContinueDueScan,
    PreloadPersistedFamilies(crossbeam_channel::Sender<Result<(), String>>),
    BenchPublishEvent(
        fitz_core::runtime::DomainPublishEvent,
        crossbeam_channel::Sender<()>,
    ),
    ForceDueScanForTests(usize, crossbeam_channel::Sender<()>),
    RunNow(
        String,
        Instant,
        fitz_core::runtime::AdminReply<Result<Option<ScheduleRunNowResult>, ScheduleRunNowError>>,
    ),
    PanicForFailpoint,
    #[cfg(any(test, feature = "test-support"))]
    BlockForTests(
        crossbeam_channel::Sender<()>,
        crossbeam_channel::Receiver<()>,
    ),
    #[cfg(test)]
    InspectForTests(
        Box<dyn FnOnce(&mut ScheduleFamilyState) + Send>,
        crossbeam_channel::Sender<()>,
    ),
}

pub struct ScheduleDomain {
    pub(super) family_runtime: fitz_core::runtime::FamilyActorPoolRuntime<ScheduleDomainCommand>,
    pub(super) route_families: Vec<fitz_core::runtime::routing::RouteFamily>,
    /// Whether each of `route_families` has a timer scan queued or running.
    pub(super) due_scans_taken: Vec<Arc<AtomicBool>>,
    pub(super) active: Arc<AtomicBool>,
    pub(super) config: ScheduleDomainConfig,
    /// How many families the totals left out when this was last logged.
    pub(super) reported_missing: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
pub(super) struct ScheduleDomainConfig {
    pub(super) last_answer: Arc<LastAnswer>,
    pub(super) store: crate::domain::ScheduleStore,
    pub(super) router: Arc<Router>,
    pub(super) admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    pub(super) next_sub_id: Arc<AtomicU64>,
    pub(super) write_policy: fitz_storage::domains::WritePolicy,
    pub(super) metrics: Option<ScheduleMetrics>,
    pub(super) published_counts: Arc<fitz_core::runtime::FamilyCounts<ScheduleLiveCounts>>,
}
