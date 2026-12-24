//! Queue actor construction and dependency initialization.

use super::{
    Arc, BinaryHeap, Clock, FxBuildHasher, HashMap, HashSet, Instant, QueueActor, QueueKey,
    RecoveryPath, RollingRateWindow, RouteFamily, SystemClock, VecDeque,
};

#[allow(private_bounds)]
impl QueueActor {
    pub(in crate::domain::actor) const READY_SHARDS: usize = 8;
    pub(in crate::domain::actor) const ID_RESERVATION_BLOCK: u64 = 256;
    pub(in crate::domain::actor) const HEADER_VERSION_V2: u8 = 2;
    pub(in crate::domain::actor) const HEADER_VERSION_V3: u8 = 3;
    pub(in crate::domain::actor) const INDEX_VERSION_V2: u8 = 2;
    pub(in crate::domain::actor) const INDEX_META_VALID_MARKER: u8 = 1;
    pub(in crate::domain::actor) const INDEX_META_NEXT_DELAY_NONE: u64 = u64::MAX;
    pub(in crate::domain::actor) const RECORD_CACHE_LIMIT: usize = 16 * 1024;
    pub(in crate::domain::actor) const RECORD_CACHE_FIFO_SLACK_MULTIPLIER: usize = 2;
    pub(in crate::domain::actor) const BODY_CACHE_LIMIT: usize = 1024;
    pub(in crate::domain::actor) const BODY_CACHE_LIMIT_BYTES: usize = 16 * 1024 * 1024;
    pub(in crate::domain::actor) const BODY_CACHE_FIFO_SLACK_MULTIPLIER: usize = 2;

    /// Construct a Queue actor with best-effort persistence.
    ///
    /// # Panics
    /// Panics when persisted queue state cannot be recovered.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn new(
        family: RouteFamily,
        queue_key: QueueKey,
        store: impl Into<super::recovery_store::QueueStore>,
        max_attempts: Option<u32>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Self {
        Self::try_new(family, queue_key, store, max_attempts, dedup_store)
            .expect("recover queue actor from store")
    }

    /// Construct a Queue actor with best-effort persistence.
    ///
    /// # Errors
    /// Returns an error when persisted queue state cannot be recovered.
    pub fn try_new(
        family: RouteFamily,
        queue_key: QueueKey,
        store: impl Into<super::recovery_store::QueueStore>,
        max_attempts: Option<u32>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Result<Self, String> {
        #[cfg(test)]
        super::read_faults::on_load(&queue_key)?;
        #[cfg(test)]
        if super::FAIL_NEXT_QUEUE_LOAD.with(|cell| cell.replace(false)) {
            return Err("Injected queue load failure".to_string());
        }
        Self::try_with_clock(
            family,
            queue_key,
            store,
            Box::new(SystemClock),
            max_attempts,
            dedup_store,
        )
    }

    #[cfg(test)]
    pub(crate) fn fail_next_queue_load_for_tests() {
        super::FAIL_NEXT_QUEUE_LOAD.with(|cell| cell.set(true));
    }

    /// Construct a Queue actor with best-effort persistence.
    ///
    /// # Panics
    /// Panics when persisted queue state cannot be recovered.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn with_clock(
        family: RouteFamily,
        queue_key: QueueKey,
        store: impl Into<super::recovery_store::QueueStore>,
        clock: Box<dyn Clock>,
        max_attempts: Option<u32>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Self {
        Self::try_with_clock(family, queue_key, store, clock, max_attempts, dedup_store)
            .expect("recover queue actor from store")
    }

    /// Construct a Queue actor with best-effort persistence.
    ///
    /// # Errors
    /// Returns an error when persisted queue state cannot be recovered.
    pub fn try_with_clock(
        family: RouteFamily,
        queue_key: QueueKey,
        store: impl Into<super::recovery_store::QueueStore>,
        clock: Box<dyn Clock>,
        max_attempts: Option<u32>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Result<Self, String> {
        if family != queue_key.family {
            return Err(format!(
                "queue actor family mismatch: actor={}, queue={}",
                family.as_u64(),
                queue_key.family.as_u64()
            ));
        }

        let now = Instant::now();

        let mut actor = Self {
            response_payload_limit: crate::domain::protocol::MAX_QUEUE_RESPONSE_PAYLOAD_BYTES,
            persistence: super::recovery_store::QueuePersistence::new(store, &queue_key),
            may_have_trace_contexts: true,
            queue_key,
            next_id: 1,
            next_ready_seq: 1,
            next_id_limit: 1,
            ready: VecDeque::new(),
            expired_ready: HashSet::with_hasher(FxBuildHasher),
            ready_shards: (0..Self::READY_SHARDS).map(|_| VecDeque::new()).collect(),
            persisted_ready_shards: (0..Self::READY_SHARDS).map(|_| VecDeque::new()).collect(),
            persisted_ready_count: 0,
            ready_count: 0,
            dlq_count: 0,
            oldest_ready_enqueued_at_ms: None,
            ready_check_at: None,
            next_ready_shard: 0,
            records: HashMap::with_capacity_and_hasher(128, FxBuildHasher),
            undelivered_attempts: HashMap::default(),
            record_cache_fifo: VecDeque::with_capacity(128),
            body_cache: HashMap::with_capacity_and_hasher(128, FxBuildHasher),
            body_cache_fifo: VecDeque::with_capacity(Self::BODY_CACHE_LIMIT),
            body_cache_bytes: 0,
            inflight: HashMap::with_capacity_and_hasher(64, FxBuildHasher),
            timers: BinaryHeap::new(),
            delayed: BinaryHeap::new(),
            persisted_delayed: HashMap::with_capacity_and_hasher(64, FxBuildHasher),
            persisted_delayed_visibilities: std::collections::BTreeMap::new(),
            matured_delayed: HashSet::with_hasher(FxBuildHasher),
            persisted_dlq: HashMap::with_capacity_and_hasher(32, FxBuildHasher),
            dead_letter_details: super::dead_letter_details::DeadLetterDetails::default(),
            persisted_next_delayed_visibility_ms: None,
            index_meta_written: false,
            recovery_path: RecoveryPath::Empty,
            ready_arrived: false,
            refused_head: None,
            clock,
            max_attempts,
            retention: super::super::retention::QueueRetention::default(),
            retention_schedule: super::retention_cleanup::RetentionSchedule::default(),
            dedup_store,
            enqueue_success_window: RollingRateWindow::new(),
            complete_success_window: RollingRateWindow::new(),
            // Initialize deadlines to now (will process on first receive if queues are not empty)
            next_expiration_deadline: now,
            next_delayed_deadline: now,
        };

        actor.recover_from_store()?;
        actor.learn_oldest_times();
        actor.learn_trace_contexts();
        Ok(actor)
    }
}
