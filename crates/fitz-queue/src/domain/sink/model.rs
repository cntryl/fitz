use super::actor_registry::QueueActorRegistry;
use super::maintenance_clock::QueueMaintenanceClock;
use super::reservation_book::ReservationBook;
use crate::domain::{projection::QueueAdminProjection, MessageId, QueueKey, QueueMetrics};
use fitz_core::domains::subscription_state::{RoutedSubscription, RoutedSubscriptionSet};
use fitz_core::runtime::{DeliveryError, Envelope, GuardedRequest, LastAnswer, Router};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) struct WarmQueueActor {
    pub(super) key: Arc<QueueKey>,
    pub(super) actor: crate::domain::QueueActor,
    pub(super) last_used: Instant,
    /// Its place in the rotation of the idle sweep.
    pub(super) place: u64,
    /// Subscribers know that the queue has ready messages.
    pub(super) announced: bool,
    pub(super) listing: super::availability::Listing,
}

pub(super) struct QueueSubscription {
    pub(super) pattern: fitz_core::runtime::matcher::Pattern,
    pub(super) session_id: u64,
    pub(super) subscription_id: u64,
    pub(super) subscriber: fitz_core::runtime::routing::RouteAddress,
}

impl RoutedSubscription for QueueSubscription {
    fn metric_domain() -> &'static str {
        "queue"
    }

    fn pattern(&self) -> &fitz_core::runtime::matcher::Pattern {
        &self.pattern
    }

    fn session_id(&self) -> u64 {
        self.session_id
    }

    fn subscription_id(&self) -> u64 {
        self.subscription_id
    }
}

/// The queues that one RESERVE may take messages from. Compared by queue
/// identity, because one queue has several accepted route spellings.
#[derive(Clone)]
pub(super) enum ReserveSelector {
    Queue(QueueKey),
    Pattern(fitz_core::runtime::matcher::Pattern),
}

#[derive(Clone)]
pub(super) struct ReserveRequest {
    pub(super) selector: ReserveSelector,
    pub(super) session_id: u64,
    pub(super) inflight_seconds: u64,
    pub(super) batch_size: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReserveRetry {
    Ready,
    /// A refused write stopped this request for the rest of the sweep.
    Paused,
    /// The request can try again, but an empty answer is still unsafe.
    Refused,
}

pub(super) struct PendingQueueReserve {
    /// In the order of arrival.
    pub(super) number: u64,
    pub(super) envelope: GuardedRequest,
    pub(super) meta: fitz_core::runtime::ClientFrameMeta,
    pub(super) request_started: Option<Instant>,
    pub(super) request: ReserveRequest,
    pub(super) deadline: Instant,
    /// It has not looked at all of its queues. The wildcard scan stopped at its
    /// limit or at a queue that storage refused, or the family was closed.
    pub(super) scan_unfinished: bool,
    pub(super) retry: ReserveRetry,
    /// The client asked to wait. Without a wait, the request is only kept
    /// until its scan ends.
    pub(super) waits: bool,
}

pub(super) const QUEUE_ACTOR_IDLE_TTL: Duration = Duration::from_mins(5);
/// Empty queues that a family keeps in memory, 2 to 5 KB each. Clients can use
/// a new name for each message, and those queues would pile up otherwise.
pub(super) const QUEUE_MAX_EMPTY_ACTORS: usize = 16_384;
pub(super) const QUEUE_IDLE_SWEEP_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const QUEUE_IDLE_SWEEP_BATCH_SIZE: usize = 64;
/// Queues with due work that one sweep or wildcard RESERVE visits.
pub(super) const QUEUE_DUE_BATCH_SIZE: usize = 64;
pub(super) const QUEUE_LOAD_RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// A sweep starts to read no further queue after this time, so that requests
/// are served in between.
pub(super) const QUEUE_LOAD_STEP_TIME: Duration = Duration::from_millis(250);
pub(super) const QUEUE_DEDUP_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// Queue domain runtime core with per-queue `QueueActor` instances.
///
/// This core:
/// - Maintains per-queue `QueueActor` instances keyed by `QueueKey`
/// - Parses Queue message payloads into `QueueMessage`
/// - Dispatches to the correct actor based on route
/// - Returns responses
/// - Tracks queue-local watch subscriptions for the current broker process
/// - Exposes only warm in-memory queue/admin state for the current broker process
pub(super) struct QueueFamilyState {
    pub(super) response_payload_limit: usize,
    pub(super) route_family: fitz_core::runtime::routing::RouteFamily,
    /// Measured delivery service time in microseconds, written by the actor
    /// and read by admission to size its window.
    pub(super) delivery_service_us: ServiceEstimateUs,
    /// Fitz storage facade over the current Midge engine.
    pub(super) store: crate::domain::actor::recovery_store::QueueStore,
    /// Deduplication store shared by warm actors created through this sink.
    pub(super) dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    pub(super) actor_registry: QueueActorRegistry,
    pub(super) max_empty_actors: usize,
    pub(super) reservation_book: ReservationBook,
    /// Queue-local watch subscriptions scoped to this broker process.
    pub(super) families: HashMap<u64, RoutedSubscriptionSet<QueueSubscription>>,
    /// Sessions disconnect cleanup has already run for; guards against a
    /// stale queued request recreating a subscription or pending reserve.
    /// See `cleanup.rs`.
    pub(super) cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions,
    pub(super) next_sub_id: AtomicU64,
    /// Subscriptions that still have to hear about queues that were ready
    /// before they were made.
    pub(super) initial_notifications: VecDeque<super::wakeups::InitialNotifications>,
    /// Router for routing response envelopes back
    pub(super) last_answer: Arc<LastAnswer>,
    pub(super) router: Arc<Router>,
    pub(super) projection: Arc<QueueAdminProjection>,
    pub(super) dead_letter_view: super::observability::DeadLetterView,
    pub(super) metrics: Option<QueueMetrics>,
    /// Where this family publishes its live counts for admin reads.
    pub(super) published_counts: Arc<fitz_core::runtime::FamilySlot<QueueLiveCounts>>,
    pub(super) active: Arc<AtomicBool>,
    pub(super) runtime_sweep_pending: Arc<AtomicBool>,
    #[cfg(test)]
    pub(super) panic_next_runtime_sweep: AtomicBool,
    pub(super) maintenance_clock: QueueMaintenanceClock,
    pub(super) dirty_fast_flush_families: HashSet<u32>,
    pub(super) fast_flush_client: Option<super::fast_flush::FastFlushClient>,
    pub(super) in_flight_fast_flushes:
        HashMap<u32, crossbeam_channel::Receiver<super::fast_flush::FlushResult>>,
}

pub(super) enum QueueDomainCommand {
    Deliver(
        Envelope,
        crossbeam_channel::Sender<Result<(), DeliveryError>>,
        // Released when this command is finished with, not when the caller
        // stops waiting for it.
        Option<QueueAdmissionSlot>,
    ),
    RefreshAdminSnapshotIfDirty(fitz_core::runtime::RefreshTicket),
    SweepRuntimeStateAt(Instant, Option<crossbeam_channel::Sender<()>>),
    ReplayDeadLetter(
        QueueKey,
        MessageId,
        fitz_core::runtime::AdminReply<Result<bool, super::QueueDeadLetterError>>,
    ),
    InspectDeadLetter(
        QueueKey,
        MessageId,
        fitz_core::runtime::AdminReply<
            Result<Option<crate::domain::projection::QueueDeadLetterSnapshot>, String>,
        >,
    ),
    PurgeDeadLetter(
        QueueKey,
        MessageId,
        fitz_core::runtime::AdminReply<Result<bool, super::QueueDeadLetterError>>,
    ),
    PanicForFailpoint,
    #[cfg(any(test, feature = "test-support"))]
    BlockForTests(
        crossbeam_channel::Sender<()>,
        crossbeam_channel::Receiver<()>,
    ),
    #[cfg(test)]
    InspectForTests(
        Box<dyn FnOnce(&mut QueueFamilyState) + Send>,
        crossbeam_channel::Sender<()>,
    ),
}

#[derive(Clone, Default)]
pub(super) struct QueueLiveCounts {
    pub(super) pending: usize,
    pub(super) ready: usize,
    pub(super) delayed: usize,
    pub(super) inflight: usize,
    pub(super) dead_letters: usize,
    pub(super) oldest_stored_ready_at_ms: Option<u64>,
    pub(super) oldest_stored_waiting_at_ms: Option<u64>,
}

/// Running estimate of how long one delivery takes the actor to serve,
/// in microseconds. Written by the actor, read by admission.
pub(super) type ServiceEstimateUs = Arc<std::sync::atomic::AtomicU64>;

pub(super) struct QueueFamilyRuntime {
    pub(super) core: QueueFamilyState,
}

/// Queue domain sink with bounded family-affine mailboxes in front of runtime state.
pub struct QueueDomain {
    pub(super) config: QueueDomainConfig,
    pub(super) active: Arc<AtomicBool>,
    pub(super) family_runtime: fitz_core::runtime::FamilyActorPoolRuntime<QueueDomainCommand>,
    pub(super) route_families: Vec<fitz_core::runtime::routing::RouteFamily>,
    /// Client requests of each family that wait for its actor's reply. The
    /// limit follows the family's own service time, so it must not count the
    /// requests of other families.
    pub(super) inflight_client_deliveries:
        std::collections::BTreeMap<u32, Arc<std::sync::atomic::AtomicUsize>>,
    /// Joins after the family runtime drops its flush worker senders.
    pub(super) fast_flush_worker: Option<super::fast_flush::FastFlushWorker>,
}

/// Queues that had stored messages when the domain was built.
pub(super) type StoredQueues =
    HashMap<QueueKey, crate::domain::actor::stored_summary::StoredQueueSummary>;

#[derive(Clone)]
pub(super) struct QueueDomainConfig {
    pub(super) response_payload_limit: usize,
    pub(super) max_attempts: Option<std::num::NonZeroU32>,
    pub(super) retention: crate::domain::retention::QueueRetention,
    pub(super) store: crate::domain::actor::recovery_store::QueueStore,
    /// The store of each family's thread, which the maintenance thread shares.
    pub(super) family_stores:
        Arc<std::collections::BTreeMap<u32, crate::domain::actor::recovery_store::QueueStore>>,

    pub(super) dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    pub(super) router: Arc<Router>,
    pub(super) projection: Arc<QueueAdminProjection>,
    pub(super) metrics: Option<QueueMetrics>,
    pub(super) active: Arc<AtomicBool>,
    pub(super) fast_flush_interval: Option<Duration>,
    pub(super) fast_flush_client: Option<super::fast_flush::FastFlushClient>,
    pub(super) published_counts: Arc<fitz_core::runtime::FamilyCounts<QueueLiveCounts>>,
    /// `None` once the families have taken it over.
    pub(super) stored_queues: Option<Arc<StoredQueues>>,
    pub(super) inventory_error: Option<String>,
    pub(super) delivery_service_us: Arc<std::collections::BTreeMap<u32, ServiceEstimateUs>>,
    pub(super) runtime_sweep_pending: Arc<std::collections::BTreeMap<u32, Arc<AtomicBool>>>,
}

/// Hard ceiling on concurrent client requests, whatever the measured service
/// time suggests.
pub(super) const QUEUE_ADMISSION_MAX_WINDOW: usize = 64;
pub(super) const QUEUE_ADMISSION_LATENCY_TARGET: Duration = Duration::from_secs(1);

/// Fraction of the latency target the admitted backlog may consume, leaving
/// headroom for enqueue, scheduling, and a slower-than-average commit.
const QUEUE_ADMISSION_BUDGET_NUMERATOR: u32 = 4;
const QUEUE_ADMISSION_BUDGET_DENOMINATOR: u32 = 5;

/// Assumed per-delivery service time until the actor has measured one.
const QUEUE_ADMISSION_ASSUMED_SERVICE_US: u64 = 5_000;

/// How many client requests may be in flight against the queue actor.
///
/// Queued concurrency adds no throughput: the actor serves deliveries one at a
/// time, so admitting `n` requests commits the tail caller to `n x
/// service_time`. At 20ms per delivery, a fixed 64-deep window needs
/// 1.28s and exceeds the one-second admission latency target.
///
/// The window is derived from observed service time instead, so the admitted
/// backlog targets short latency independently of the client reply budget. It never
/// drops below 1: the active operation is always admitted, or nothing would
/// ever run to produce a new measurement.
pub(super) fn queue_admission_window(service_us: u64) -> usize {
    let deadline_us = u64::try_from(QUEUE_ADMISSION_LATENCY_TARGET.as_micros()).unwrap_or(u64::MAX);
    let budget_us = deadline_us.saturating_mul(u64::from(QUEUE_ADMISSION_BUDGET_NUMERATOR))
        / u64::from(QUEUE_ADMISSION_BUDGET_DENOMINATOR);
    let service_us = service_us.max(1);
    let window = usize::try_from(budget_us / service_us).unwrap_or(QUEUE_ADMISSION_MAX_WINDOW);
    window.clamp(1, QUEUE_ADMISSION_MAX_WINDOW)
}

/// Blend a fresh delivery duration into the running service estimate.
///
/// A simple exponential average: fast enough to react to a backend slowdown
/// within a few deliveries, damped enough that one outlier does not slam the
/// window shut.
pub(super) fn blend_service_estimate(previous_us: u64, observed_us: u64) -> u64 {
    if previous_us == 0 {
        return observed_us.max(1);
    }
    ((previous_us * 3) + observed_us.max(1)) / 4
}

/// Admit one client delivery, sizing the window from measured service time and
/// preferring terminal actor failure over a retryable rejection.
///
/// # Errors
///
/// `MailboxFull` when the live actor already has as much work as its deadline
/// can serve, or `ActorStopped` when the actor has terminated.
pub(super) fn admit_client_delivery(
    inflight: &Arc<std::sync::atomic::AtomicUsize>,
    service: &ServiceEstimateUs,
    actor_running: bool,
) -> Result<QueueAdmissionSlot, fitz_core::runtime::DeliveryError> {
    let window = queue_admission_window(service.load(std::sync::atomic::Ordering::Relaxed));
    try_admit_queue_delivery(inflight, window)
        .map_err(|error| classify_admission_failure(error, actor_running))
}

/// Fold one observed delivery duration into the shared estimate.
pub(super) fn record_service_sample(estimate: &ServiceEstimateUs, started_at: Instant) {
    use std::sync::atomic::Ordering;

    let observed_us = u64::try_from(started_at.elapsed().as_micros()).unwrap_or(u64::MAX);
    let previous = estimate.load(Ordering::Relaxed);
    estimate.store(
        blend_service_estimate(previous, observed_us),
        Ordering::Relaxed,
    );
}

/// A full window means "retry later" only while the actor is alive.
///
/// A worker that fails closed leaves its mailbox - and every admitted slot -
/// alive for the sink's lifetime, so admission would keep answering
/// `MailboxFull` and clients would retry a dead domain forever.
pub(super) fn classify_admission_failure(
    error: fitz_core::runtime::DeliveryError,
    actor_running: bool,
) -> fitz_core::runtime::DeliveryError {
    if actor_running {
        error
    } else {
        fitz_core::runtime::DeliveryError::ActorStopped
    }
}

/// Starting value for the service estimate before anything is measured.
pub(super) const fn assumed_service_us() -> u64 {
    QUEUE_ADMISSION_ASSUMED_SERVICE_US
}

/// Holds an admission slot until the queued command is finished with.
///
/// The slot travels with the command rather than with the blocked caller.
/// A caller that gives up on `recv_timeout` has NOT cancelled anything: the
/// `Deliver` command is still queued and the actor will still run
/// `deliver_envelope`, only to find the reply channel gone. Releasing on
/// caller timeout would therefore recycle slots while the work they admitted
/// is still pending, letting a sustained burst pile accepted - and
/// indeterminate - mutations up to the full mailbox depth.
///
/// Dropping with the command covers completion, actor death, and mailbox
/// teardown alike, so a slot can never leak.
#[derive(Debug)]
pub(super) struct QueueAdmissionSlot {
    inflight: Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for QueueAdmissionSlot {
    fn drop(&mut self) {
        self.inflight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Reserve an in-flight slot, or refuse the request.
///
/// The reservation is a single atomic compare-and-update, so the limit holds
/// under concurrency: callers cannot collectively exceed it by all observing
/// room before any of them commits.
///
/// # Errors
///
/// Returns `MailboxFull` when the actor already has as many blocked callers as
/// its deadline can serve. That is deliberately the same error an actually-full
/// mailbox produces: nothing was enqueued, so ingress answers with a retryable
/// code and the client may safely re-send.
pub(super) fn try_admit_queue_delivery(
    inflight: &Arc<std::sync::atomic::AtomicUsize>,
    window: usize,
) -> Result<QueueAdmissionSlot, fitz_core::runtime::DeliveryError> {
    use std::sync::atomic::Ordering;

    inflight
        .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            (current < window).then_some(current + 1)
        })
        .map(|_| QueueAdmissionSlot {
            inflight: Arc::clone(inflight),
        })
        .map_err(|current| fitz_core::runtime::DeliveryError::MailboxFull {
            capacity: window,
            current_len: current,
        })
}
