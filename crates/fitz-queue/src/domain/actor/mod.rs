//! `QueueActor`: manages a single message queue with best-effort persistence
//!
//! Each queue has:
//! - Identity: (realm, area, resource) from route
//! - Durable storage: Message headers and bodies persisted separately in Midge
//! - Ephemeral inflight tracking: In-memory visibility tracking
//!
//! # Invariants
//!
//! 1. **Persisted ID reservation**: recovery resumes from reservations that reached storage
//! 2. **Redelivery**: Persisted messages may be delivered multiple times
//! 3. **Inflight isolation**: Reserved messages invisible to other consumers
//! 4. **Automatic redelivery**: Expired inflight entries or crashes return messages to ready queue
//! 5. **Persisted-state recovery**: State that reached storage is restored on restart
//! 6. **Correct time semantics**: Delays use absolute `SystemTime` epochs (V-002 Fix)
//! 7. **Fair distribution**: Competing consumers get best-effort ready-queue order
//!
//! # Intent vs Events
//!
//! Queues represent **intent** (work to be done), not events of record.
//! Persistence is always best effort; producers must be able to regenerate lost work.
//! Messages commit together with any required ID-reservation extension.
//! Crashes may lose reservations and permit ID reuse; IDs are not durable deduplication keys.
//!
//! # State Model
//!
//! ```text
//! ENQUEUE -> [READY QUEUE]
//!             | reserve
//!           [INFLIGHT] --complete-> DELETED
//!             | expire
//!           [READY QUEUE] (next reserve increments attempts)
//! ```
//!
//! # Performance Model
//!
//! - ready shards: `VecDeque` of compressed ranges - O(1) `push_back`, O(1) `pop_front`
//! - inflight: `HashMap` - O(1) lookup, O(1) insert, O(1) remove
//! - timers: `BinaryHeap` - O(log n) push, O(1) peek, O(log n) pop
//!
//! # Storage Model
//!
//! Midge keys:
//! - `queue:{realm}:{area}:{resource}:msg:{id}` -> `QueueRecord` (body, attempts)
//! - `queue:{realm}:{area}:{resource}:meta` -> `[next_id:8]`

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

const QUEUE_IDLE_HORIZON: Duration = Duration::from_hours(1);
const QUEUE_STORAGE_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const MAX_DUE_ITEMS_PER_PASS: usize = 32;
pub(super) const QUEUE_ACTOR_REPLY_TIMEOUT: Duration = Duration::from_secs(1);
// Client storage operations use Midge's default runtime response budget.
// Admission and control-plane waits retain the short latency budget above.
pub(super) use super::QUEUE_CLIENT_REPLY_TIMEOUT as QUEUE_CLIENT_ACTOR_REPLY_TIMEOUT;

use bytes::Bytes;
use lexkey::LexKey;
use rustc_hash::FxBuildHasher;

use crate::observability as obs;
use fitz_core::runtime::clock::{Clock, SystemClock};
use fitz_core::runtime::routing::RouteFamily;
use fitz_storage::utils::storage_key::{self, DomainKeyspace};

use super::{
    MessageId, QueueAdminSnapshot, QueueDeadLetterSnapshot, QueueInflightSnapshot, QueueKey,
    QueueResponse, ReservedMessage,
};

#[cfg(test)]
std::thread_local! {
    static FAIL_NEXT_ACK_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_REDELIVERY_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_RECORD_LOAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_QUEUE_LOAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) mod recovery;
pub(crate) mod recovery_store;
pub(crate) mod state;
pub(crate) mod storage;
pub(crate) mod timers;

type FastMap<K, V> = HashMap<K, V, FxBuildHasher>;

const CACHED_RESPONSE_VERSION: u8 = 1;
const CACHED_RESPONSE_ACKED: u8 = 0;
const CACHED_RESPONSE_NOT_FOUND: u8 = 1;
const CACHED_RESPONSE_NACKED: u8 = 2;
const QUEUE_KEY_FAMILY_META: u8 = 0x01;
const QUEUE_KEY_FAMILY_INDEX_META: u8 = 0x02;
const QUEUE_KEY_FAMILY_HEADER: u8 = 0x03;
const QUEUE_KEY_FAMILY_BODY: u8 = 0x04;
/// Optional row of a message. Brokers through 0.5.4 ignore it.
const QUEUE_KEY_FAMILY_TRACE_CONTEXT: u8 = 0x05;
const QUEUE_KEY_FAMILY_READY_INDEX: u8 = 0x10;
const QUEUE_KEY_FAMILY_DELAYED_INDEX: u8 = 0x11;
const QUEUE_KEY_FAMILY_INFLIGHT_INDEX: u8 = 0x12;
const QUEUE_KEY_FAMILY_DLQ_INDEX: u8 = 0x13;

fn encode_cached_response(response: &QueueResponse) -> Option<Vec<u8>> {
    match response {
        QueueResponse::Acked => Some(vec![CACHED_RESPONSE_VERSION, CACHED_RESPONSE_ACKED]),
        QueueResponse::Nacked => Some(vec![CACHED_RESPONSE_VERSION, CACHED_RESPONSE_NACKED]),
        QueueResponse::NotFound => Some(vec![CACHED_RESPONSE_VERSION, CACHED_RESPONSE_NOT_FOUND]),
        _ => None,
    }
}

fn decode_cached_response(bytes: &[u8]) -> Result<QueueResponse, String> {
    match bytes {
        [version, tag] if *version == CACHED_RESPONSE_VERSION => match *tag {
            CACHED_RESPONSE_ACKED => Ok(QueueResponse::Acked),
            CACHED_RESPONSE_NACKED => Ok(QueueResponse::Nacked),
            CACHED_RESPONSE_NOT_FOUND => Ok(QueueResponse::NotFound),
            other => Err(format!("Unknown cached response tag {other}")),
        },
        [version, ..] => Err(format!("Unknown cached response version {version}")),
        _ => Err("Cached response payload too short".to_string()),
    }
}

/// Durable queue record (persisted to Midge)
///
/// All time values use `SystemTime::UNIX_EPOCH` (milliseconds).
/// This ensures delays survive process restarts correctly.
#[derive(Debug, Clone)]
struct QueueRecord {
    /// Message body, hydrated lazily for recovered records.
    body: Option<Bytes>,
    /// Durable queue state for this message.
    state: QueueState,
    /// Monotonic enqueue order for the original message create.
    enqueue_seq: u64,
    /// Current ready ordering sequence when the message is in the ready state.
    ready_seq: Option<u64>,
    /// Successful reservation assignments, incremented only by RESERVE.
    attempts: u32,
    /// Visibility timestamp (milliseconds since UNIX epoch).
    ///
    /// For delayed rows this is the time the message becomes ready. For inflight
    /// rows this is the inflight expiry. For ready rows it is 0.
    visible_at_ms: u64,
    /// When the message was first committed to the queue.
    first_enqueued_at_ms: u64,
    /// Last successful inflight assignment timestamp.
    last_inflight_at_ms: Option<u64>,
    /// Monotonic inflight epoch; increments on every successful inflight assignment.
    inflight_epoch: u64,
    /// Current durable inflight token, if any.
    inflight_token: Option<u64>,
    /// Durable inflight expiry in UNIX epoch milliseconds, if inflight.
    inflight_expires_at_ms: Option<u64>,
    /// Durable DLQ timestamp.
    dead_lettered_at_ms: Option<u64>,
    /// Durable DLQ reason code.
    dlq_reason: Option<DlqReason>,
    /// Original publish deadline; never refreshed by delivery or replay.
    expires_at_ms: Option<u64>,
    /// Current retention deadline, additionally capped while in the DLQ.
    retention_expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueState {
    Ready = 0,
    Delayed = 1,
    Inflight = 2,
    Dlq = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DlqReason {
    MaxAttemptsExceeded = 1,
    HydrationFailed = 2,
    DeliveryAttemptsExhausted = 3,
    InflightEpochExhausted = 4,
    ReserveResponseTooLarge = 5,
}

#[derive(Clone, Copy)]
enum QueueCommit {
    Ack,
    Enqueue,
    Reserve,
    Redelivery,
}

impl DlqReason {
    const fn wire_code(self) -> u8 {
        self as u8
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::MaxAttemptsExceeded => "max_attempts_exceeded",
            Self::HydrationFailed => "hydration_failed",
            Self::DeliveryAttemptsExhausted => "delivery_attempts_exhausted",
            Self::InflightEpochExhausted => "inflight_epoch_exhausted",
            Self::ReserveResponseTooLarge => "reserve_response_too_large",
        }
    }

    fn from_wire_code(code: u8) -> Result<Option<Self>, String> {
        match code {
            0 => Ok(None),
            1 => Ok(Some(Self::MaxAttemptsExceeded)),
            2 => Ok(Some(Self::HydrationFailed)),
            3 => Ok(Some(Self::DeliveryAttemptsExhausted)),
            4 => Ok(Some(Self::InflightEpochExhausted)),
            5 => Ok(Some(Self::ReserveResponseTooLarge)),
            other => Err(format!("Unknown DLQ reason {other}")),
        }
    }
}

impl QueueRecord {
    /// Build a ready-state record. Production enqueues build records inline;
    /// this exists so storage tests can seed ready rows directly.
    #[cfg(test)]
    #[inline]
    fn ready(body: Bytes, enqueue_seq: u64, ready_seq: u64, now_epoch_ms: u64) -> Self {
        Self {
            body: Some(body),
            state: QueueState::Ready,
            enqueue_seq,
            ready_seq: Some(ready_seq),
            attempts: 0,
            visible_at_ms: 0,
            first_enqueued_at_ms: now_epoch_ms,
            last_inflight_at_ms: None,
            inflight_epoch: 0,
            inflight_token: None,
            inflight_expires_at_ms: None,
            dead_lettered_at_ms: None,
            dlq_reason: None,
            expires_at_ms: None,
            retention_expires_at_ms: None,
        }
    }

    /// Build the metadata for a freshly enqueued message.
    ///
    /// `enqueue_seq` seeds from the message id so recovery keeps delayed
    /// ordering stable, and the state reflects whether the message is
    /// immediately visible. `ready_seq` stays `None` because ready ordering is
    /// owned by the ready index, not the record header.
    #[inline]
    fn enqueued(id: MessageId, visible_at_ms: u64, is_ready: bool, now_epoch_ms: u64) -> Self {
        Self {
            body: None,
            state: if is_ready {
                QueueState::Ready
            } else {
                QueueState::Delayed
            },
            enqueue_seq: id.as_u64(),
            ready_seq: None,
            attempts: 0,
            visible_at_ms,
            first_enqueued_at_ms: now_epoch_ms,
            last_inflight_at_ms: None,
            inflight_epoch: 0,
            inflight_token: None,
            inflight_expires_at_ms: None,
            dead_lettered_at_ms: None,
            dlq_reason: None,
            expires_at_ms: None,
            retention_expires_at_ms: None,
        }
    }

    #[inline]
    fn metadata_only_from(&self) -> Self {
        Self {
            body: None,
            state: self.state,
            enqueue_seq: self.enqueue_seq,
            ready_seq: self.ready_seq,
            attempts: self.attempts,
            visible_at_ms: self.visible_at_ms,
            first_enqueued_at_ms: self.first_enqueued_at_ms,
            last_inflight_at_ms: self.last_inflight_at_ms,
            inflight_epoch: self.inflight_epoch,
            inflight_token: self.inflight_token,
            inflight_expires_at_ms: self.inflight_expires_at_ms,
            dead_lettered_at_ms: self.dead_lettered_at_ms,
            dlq_reason: self.dlq_reason,
            expires_at_ms: self.expires_at_ms,
            retention_expires_at_ms: self.retention_expires_at_ms,
        }
    }
}

/// In-flight message state (ephemeral, actor-owned)
#[derive(Debug, Clone)]
#[allow(clippy::struct_field_names)]
pub struct Inflight {
    /// Random token for operation validation
    token: u64,
    /// Absolute expiration time
    expires_at: Instant,
    /// Durable inflight expiry in UNIX epoch milliseconds.
    expires_at_epoch_ms: u64,
    /// Owning live session, if the inflight entry was created through the broker session layer.
    owner_session_id: Option<u64>,
    /// Delivery attempt count presented with the current inflight assignment.
    attempts: u32,
    /// Durable inflight epoch for stale-event suppression.
    inflight_epoch: u64,
}

/// Timer event for inflight expiration
#[derive(Debug, Clone, PartialEq, Eq)]
struct InflightExpiry {
    /// Message ID to re-enqueue
    id: MessageId,
    /// Inflight epoch to detect stale expiry events after extend/reassign.
    inflight_epoch: u64,
    /// Expiration time (for ordering in heap)
    expires_at: Instant,
    /// Expiration time in UNIX epoch milliseconds.
    expires_at_ms: u64,
}

impl Ord for InflightExpiry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Earlier expiration = higher priority (min-heap via Reverse wrapper)
        self.expires_at
            .cmp(&other.expires_at)
            .then_with(|| self.id.as_u64().cmp(&other.id.as_u64()))
            .then_with(|| self.inflight_epoch.cmp(&other.inflight_epoch))
            .then_with(|| self.expires_at_ms.cmp(&other.expires_at_ms))
    }
}

impl PartialOrd for InflightExpiry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Delayed message visibility event
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DelayedMessage {
    /// Message ID to make visible
    id: MessageId,
    /// Original enqueue sequence for deterministic promotion ordering.
    enqueue_seq: u64,
    /// Visibility time (for ordering in heap)
    visible_at: Instant,
    /// Visibility time in UNIX epoch milliseconds.
    visible_at_ms: u64,
}

impl Ord for DelayedMessage {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Earlier visibility = higher priority (min-heap via Reverse wrapper)
        self.visible_at
            .cmp(&other.visible_at)
            .then_with(|| self.enqueue_seq.cmp(&other.enqueue_seq))
            .then_with(|| self.id.as_u64().cmp(&other.id.as_u64()))
            .then_with(|| self.visible_at_ms.cmp(&other.visible_at_ms))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadyEntry {
    ready_seq: u64,
    id: MessageId,
    /// Unknown for a recovered message until its header has been read.
    enqueued_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueueActorLiveCounts {
    pub(super) ready: usize,
    pub(super) delayed: usize,
    pub(super) inflight: usize,
    pub(super) dead_letters: usize,
}

impl QueueActorLiveCounts {
    #[must_use]
    pub(crate) fn total(self) -> usize {
        self.ready
            .saturating_add(self.delayed)
            .saturating_add(self.inflight)
            .saturating_add(self.dead_letters)
    }
}

impl PartialOrd for DelayedMessage {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Compressed ready-queue segment for one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadyRange {
    next: u64,
    end: u64,
}

#[derive(Debug, Clone)]
struct RollingRateWindow {
    events_epoch_ms: VecDeque<u64>,
    total: u64,
}

impl RollingRateWindow {
    const WINDOW_MS: u64 = 60_000;

    fn new() -> Self {
        Self {
            events_epoch_ms: VecDeque::new(),
            total: 0,
        }
    }

    fn record(&mut self, now_epoch_ms: u64, count: u64) {
        self.total = self.total.saturating_add(count);
        for _ in 0..count {
            self.events_epoch_ms.push_back(now_epoch_ms);
        }
        self.prune(now_epoch_ms);
    }

    fn total(&self) -> u64 {
        self.total
    }

    fn rate_per_second(&self, now_epoch_ms: u64) -> f64 {
        let cutoff = now_epoch_ms.saturating_sub(Self::WINDOW_MS);
        let current_window_count = self
            .events_epoch_ms
            .iter()
            .filter(|&&event_epoch_ms| event_epoch_ms >= cutoff)
            .count();
        QueueActor::usize_to_f64(current_window_count)
            / (QueueActor::u64_to_f64(Self::WINDOW_MS) / 1_000.0)
    }

    fn prune(&mut self, now_epoch_ms: u64) {
        let cutoff = now_epoch_ms.saturating_sub(Self::WINDOW_MS);
        while self
            .events_epoch_ms
            .front()
            .is_some_and(|event_epoch_ms| *event_epoch_ms < cutoff)
        {
            self.events_epoch_ms.pop_front();
        }
    }
}

impl QueueActor {
    /// Storage may still apply a write that it did not confirm. This actor can
    /// then differ from storage for good. It writes nothing more, and only its
    /// leases are still used, until another actor takes its place.
    pub(crate) fn storage_outcome_is_unknown(&self) -> bool {
        self.unsettled_write().is_some()
    }

    /// The number of the unconfirmed write among those of the family.
    pub(crate) fn unsettled_write(&self) -> Option<u64> {
        self.persistence.store.unsettled_write()
    }

    fn ready_shards_u64() -> u64 {
        u64::try_from(Self::READY_SHARDS).unwrap_or(u64::MAX)
    }

    fn ready_shard_index(id: u64) -> usize {
        let shard_mask = u64::try_from(Self::READY_SHARDS - 1).unwrap_or(u64::MAX);
        usize::try_from(id & shard_mask).unwrap_or(0)
    }

    fn usize_to_u64(value: usize) -> u64 {
        u64::try_from(value).unwrap_or(u64::MAX)
    }

    fn usize_to_f64(value: usize) -> f64 {
        f64::from(u32::try_from(value).unwrap_or(u32::MAX))
    }

    fn u64_to_f64(value: u64) -> f64 {
        f64::from(u32::try_from(value).unwrap_or(u32::MAX))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PersistedReadyMutation {
    Delete {
        removed: ReadyRange,
    },
    Replace {
        removed: ReadyRange,
        inserted: ReadyRange,
    },
    Split {
        removed: ReadyRange,
        left: ReadyRange,
        right: ReadyRange,
    },
}

#[derive(Debug, Clone, Copy)]
struct PersistedIndexMutationPlan {
    ready_mutation: Option<(usize, PersistedReadyMutation)>,
    delayed_index_delete: Option<u64>,
    staged_ready_count: usize,
    staged_delayed_count: usize,
    staged_next_delayed_visibility: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryPath {
    Empty,
    IndexHit,
    IndexMissingFallback,
    IndexInvalidFallback,
    IndexErrorFallback,
}

enum IndexRecoveryAttempt {
    Hit {
        indexed_next_id: u64,
        max_id: Option<u64>,
    },
    Missing,
    Invalid {
        reason: String,
    },
    Error {
        reason: String,
    },
}

#[derive(Debug, Clone, Copy)]
struct IndexMetaSnapshot {
    next_id: u64,
    ready_count: u64,
    delayed_count: u64,
    next_delayed_visibility_ms: Option<u64>,
}

/// Queue actor managing a single message queue
///
/// # State
///
/// - `queue_key`: Queue identity (realm/area/resource)
/// - `store`: Midge storage handle (for persistence)
/// - `next_id`: Message ID counter (monotonic)
/// - `ready`: Sharded FIFO queues of ready message IDs
/// - `inflight`: Map of inflight messages (id -> Inflight)
/// - `timers`: Min-heap of expiration events (earliest first)
/// - `clock`: Time source for expiration checks
///
/// # Actor Responsibilities
///
/// - Maintain best-effort ordering via sharded ready queues
/// - Track inflight entries with expiration
/// - Re-enqueue expired messages
/// - Increment attempts on reservation
/// - Persist deletes on successful completion
/// - Never persist inflight state
pub struct QueueActor {
    pub(crate) response_payload_limit: usize,
    /// Queue identity
    queue_key: QueueKey,

    /// Queue persistence adapter; every write is best effort.
    persistence: recovery_store::QueuePersistence,

    /// `false` while certainly no stored message has a trace context.
    may_have_trace_contexts: bool,

    /// Next message ID to allocate (monotonic counter)
    next_id: u64,

    /// Next durable ready ordering sequence.
    next_ready_seq: u64,

    /// Upper bound of the currently reserved message-id block. Ids are handed
    /// out below this limit without a durable write; crossing it forces a new
    /// reservation to be persisted.
    next_id_limit: u64,

    /// Ready queue ordered by durable ready sequence.
    ready: VecDeque<ReadyEntry>,
    /// Expired entries removed from storage but awaiting FIFO compaction.
    expired_ready: HashSet<MessageId, FxBuildHasher>,

    /// In-memory ready ranges, sharded to keep append and pop O(1).
    ready_shards: Vec<VecDeque<ReadyRange>>,

    /// Mirror of `ready_shards` reflecting what is durably in the ready index.
    persisted_ready_shards: Vec<VecDeque<ReadyRange>>,

    /// Durable ready-message count, kept in step with `persisted_ready_shards`.
    persisted_ready_count: usize,

    /// Cached total number of ready messages across all shards.
    ready_count: usize,

    /// Durable dead-letter count.
    dlq_count: usize,

    /// Oldest ready-message enqueue timestamp.
    oldest_ready_enqueued_at_ms: Option<u64>,

    /// When to look at the head of the ready queue again. See `ready_head.rs`.
    ready_check_at: Option<Instant>,

    /// Round-robin cursor giving competing consumers fair shard coverage.
    next_ready_shard: usize,

    /// Bounded in-memory message metadata cache (durable backing is Midge).
    records: FastMap<MessageId, QueueRecord>,

    /// Storage layout cache aligned with `records`.

    /// Ready messages whose stored attempts can include one that no worker
    /// got, with that count. See `undelivered_attempts.rs`.
    undelivered_attempts: FastMap<MessageId, u32>,

    /// FIFO eviction order for the bounded metadata cache.
    record_cache_fifo: VecDeque<MessageId>,

    /// Small hot-body cache to keep recent enqueue/receive paths fast without
    /// pinning the full queue payload set in memory.
    body_cache: FastMap<MessageId, Bytes>,

    /// FIFO eviction order for the bounded hot-body cache.
    body_cache_fifo: VecDeque<MessageId>,

    /// Approximate total bytes pinned by the hot-body cache.
    body_cache_bytes: usize,

    /// Inflight map: inflight messages (id -> Inflight)
    pub inflight: FastMap<MessageId, Inflight>,

    /// Timer heap: inflight expiration events (earliest first, min-heap)
    timers: BinaryHeap<Reverse<InflightExpiry>>,

    /// Delayed visibility heap: messages not yet visible (earliest first, min-heap)
    delayed: BinaryHeap<Reverse<DelayedMessage>>,

    /// Authoritative delayed index entries keyed by message ID.
    persisted_delayed: FastMap<MessageId, u64>,
    persisted_delayed_visibilities: std::collections::BTreeMap<u64, usize>,
    /// Entries of `persisted_delayed` that came due before recovery. They are
    /// ready, but their delayed index row still has to be deleted with them.
    matured_delayed: HashSet<MessageId, FxBuildHasher>,

    /// Authoritative dead-letter index entries keyed by message ID.
    persisted_dlq: FastMap<MessageId, u64>,
    dead_letter_details: dead_letter_details::DeadLetterDetails,

    /// Cached minimum delayed visibility across `persisted_delayed`.
    persisted_next_delayed_visibility_ms: Option<u64>,

    /// Whether the durable index-meta row has been written this lifetime.
    index_meta_written: bool,

    /// Which recovery path this actor took at startup, surfaced to admin stats.
    recovery_path: RecoveryPath,

    /// A message became available since `take_ready_arrival` was last called.
    ready_arrived: bool,

    /// The first ready message, if it was too large for the answer to a
    /// wildcard. The messages behind it become available when it is gone.
    refused_head: Option<MessageId>,

    /// Clock for time-based operations
    clock: Box<dyn Clock>,

    /// Maximum delivery attempts before DLQ (None = unlimited retries)
    max_attempts: Option<u32>,
    retention: super::retention::QueueRetention,
    retention_schedule: retention_cleanup::RetentionSchedule,

    /// Deduplication store for context-dependent operations (e.g., COMPLETE)
    dedup_store: Arc<crate::utils::idempotency::DedupStore>,

    pub(in crate::domain) activity: Option<fitz_core::observability::activity::Writer>,
    /// Current-process successful enqueue accounting for admin visibility.
    enqueue_success_window: RollingRateWindow,

    /// Current-process successful COMPLETE accounting for admin visibility.
    complete_success_window: RollingRateWindow,

    /// Cached next expiration deadline (deferred timer processing)
    /// Only process timers if current time >= this deadline
    next_expiration_deadline: Instant,

    /// Cached next delayed message deadline (deferred delayed processing)
    /// Only process delayed messages if current time >= this deadline
    next_delayed_deadline: Instant,
}

pub(in crate::domain) mod ack_timing;
mod admin_snapshot;
mod constructors_validation;
mod dead_letter_admin;
mod dead_letter_details;
mod dlq;
mod enqueue;
mod inflight_release;
mod leases;
mod mutation_storage;
mod nack;
#[cfg(test)]
pub(crate) mod read_faults;
mod ready_head;
mod recovery_state;
mod release_room;
mod reservation_batch;
mod reserve_and_ack;
mod retention;
mod retention_cleanup;
mod startup_reconciliation;
mod storage_keys;
pub(crate) mod stored_summary;
mod trace_context;
mod undelivered_attempts;

#[cfg(test)]
mod tests;
