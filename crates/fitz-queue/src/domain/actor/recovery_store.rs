//! Queue recovery persistence with cached keys and a single read snapshot.

use super::{
    FastMap, IndexMetaSnapshot, IndexRecoveryAttempt, MessageId, QueueActor, QueueKey, QueueRecord,
    ReadyRange,
};
use bytes::Bytes;
use cntryl_midge::Query;
use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Longest wait of one write for storage that refuses writes.
pub(super) const STORAGE_WAIT: Duration = Duration::from_secs(30);
/// Wait of due work while storage is known to be stalled: long enough to see
/// that it recovered, short enough not to hold up the family.
const STALLED_STORAGE_PROBE: Duration = Duration::from_millis(1);
const STALLED_STORAGE_PAUSE: Duration = Duration::from_secs(1);

/// Set while storage refuses writes: when due work may try again.
type StorageStall = Arc<parking_lot::Mutex<Option<Instant>>>;

#[derive(Clone)]
pub struct QueueStore {
    engine: fitz_storage::storage::FitzStorageEngine,
    writes: unsettled_writes::WriteTracker,
    stall: StorageStall,
}

pub(crate) struct QueueTransaction {
    inner: cntryl_midge::Transaction,
    engine: fitz_storage::storage::FitzStorageEngine,
    family: u32,
    read_only: bool,
    leaves_out_trace_contexts: bool,
    writes: unsettled_writes::WriteTracker,
    stall: StorageStall,
}

#[derive(Clone, Copy)]
pub(crate) enum QueueTransactionMode {
    ReadOnly,
    ReadWrite,
}

#[derive(Debug)]
pub struct QueueStoreError {
    message: String,
    midge_error: Option<cntryl_midge::MidgeError>,
    /// The pre-commit wait for Midge to clear its write stall timed out.
    admission_stalled: bool,
    /// Storage may still apply an earlier write, so this one was not started.
    unsettled: bool,
}

#[cfg(test)]
std::thread_local! {
    static FAIL_NEXT_FLUSH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static NEXT_COMMIT_ERRORS: std::cell::RefCell<VecDeque<cntryl_midge::MidgeError>> = const { std::cell::RefCell::new(VecDeque::new()) };
    static DURING_NEXT_COMMIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static UNREADABLE_KEY: std::cell::RefCell<Option<Vec<u8>>> = const { std::cell::RefCell::new(None) };
    static NEXT_COMMIT_ERROR_AFTER_APPLY: std::cell::RefCell<Option<cntryl_midge::MidgeError>> = const { std::cell::RefCell::new(None) };
}

impl std::fmt::Display for QueueStoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl QueueStoreError {
    #[allow(clippy::needless_pass_by_value)]
    pub(super) fn from_midge(error: cntryl_midge::MidgeError) -> Self {
        Self {
            message: error.to_string(),
            midge_error: Some(error),
            admission_stalled: false,
            unsettled: false,
        }
    }

    fn unsettled() -> Self {
        Self {
            message: crate::domain::protocol::UNSETTLED_WRITE.to_string(),
            midge_error: None,
            admission_stalled: false,
            unsettled: true,
        }
    }

    pub(super) fn is_unsettled(&self) -> bool {
        self.unsettled
    }

    /// Matches Midge's pre-WAL `WriteStall` rejection for a missing L0 slot.
    ///
    /// Midge exposes no structured variant or constant for this rejection, so
    /// this matches its message. `should_classify_real_midge_l0_rejection_as_retryable_admission`
    /// produces the real rejection, so a Midge rewording fails CI.
    pub(super) fn is_l0_admission_rejection(&self, family: u32) -> bool {
        self.midge_error.as_ref().is_some_and(|error| {
            fitz_storage::storage::write_admission::is_l0_admission_rejection(error, family)
        })
    }

    /// True when the commit failed because storage admission stayed closed.
    pub(super) fn is_admission_pressure(&self, family: u32) -> bool {
        self.admission_stalled || self.is_l0_admission_rejection(family)
    }

    /// Whether storage had no room for the write just now. It applied nothing.
    pub(super) fn is_out_of_room(&self, family: u32) -> bool {
        use fitz_storage::storage::write_admission::is_memory_admission_rejection;

        self.is_l0_admission_rejection(family)
            || self
                .midge_error
                .as_ref()
                .is_some_and(|error| is_memory_admission_rejection(error, family))
    }

    /// Whether storage never accepts a transaction of this size. It applied
    /// nothing.
    pub(super) fn is_too_large(&self) -> bool {
        self.midge_error
            .as_ref()
            .is_some_and(fitz_storage::storage::write_admission::is_transaction_size_rejection)
    }

    pub(super) fn is_timeout(&self) -> bool {
        matches!(
            self.midge_error.as_ref(),
            Some(cntryl_midge::MidgeError::Timeout(_))
        )
    }
}

impl QueueStore {
    pub(crate) fn new(engine: Arc<cntryl_midge::Engine>) -> Self {
        fitz_storage::storage::FitzStorageEngine::new(engine).into()
    }

    /// The store of one route family. Its queues share what they learn about
    /// stalled storage, because storage refuses writes per family.
    pub(crate) fn for_family(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            writes: self.writes.for_family(),
            stall: StorageStall::default(),
        }
    }

    fn for_actor(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            writes: self.writes.for_queue(),
            stall: self.stall.clone(),
        }
    }

    /// How long due work has to stay away from stalled storage.
    pub(crate) fn due_work_pause(&self) -> Duration {
        self.stall.lock().map_or(Duration::ZERO, |retry_at| {
            retry_at.saturating_duration_since(Instant::now())
        })
    }

    pub(crate) fn due_work_is_paused(&self) -> bool {
        !self.due_work_pause().is_zero()
    }

    /// # Errors
    /// Returns the storage error, or refuses a write while storage may still
    /// apply an earlier one of this queue.
    pub(crate) fn begin(
        &self,
        family: u32,
        mode: QueueTransactionMode,
    ) -> Result<QueueTransaction, QueueStoreError> {
        let read_only = matches!(mode, QueueTransactionMode::ReadOnly);
        if !read_only && self.unsettled_write().is_some() {
            return Err(QueueStoreError::unsettled());
        }
        let mode = match mode {
            QueueTransactionMode::ReadOnly => cntryl_midge::TransactionMode::ReadOnly,
            QueueTransactionMode::ReadWrite => cntryl_midge::TransactionMode::ReadWrite,
        };
        self.engine
            .begin_tx(family, mode)
            .map(|inner| QueueTransaction {
                inner,
                engine: self.engine.clone(),
                family,
                read_only,
                leaves_out_trace_contexts: false,
                writes: self.writes.clone(),
                stall: self.stall.clone(),
            })
            .map_err(QueueStoreError::from_midge)
    }

    pub(crate) fn family_ids(&self) -> Result<Vec<u32>, QueueStoreError> {
        self.engine
            .list_column_families()
            .map(|families| families.into_iter().map(|family| family.id()).collect())
            .map_err(QueueStoreError::from_midge)
    }

    ///
    /// # Errors
    /// Returns the storage engine error if the family cannot be flushed.
    pub fn flush_family(&self, family_id: u32) -> Result<bool, QueueStoreError> {
        #[cfg(test)]
        if FAIL_NEXT_FLUSH.with(|cell| cell.replace(false)) {
            return Err(QueueStoreError {
                message: "Injected queue fast flush failure".to_string(),
                midge_error: None,
                admission_stalled: false,
                unsettled: false,
            });
        }
        let families = self
            .engine
            .list_column_families()
            .map_err(QueueStoreError::from_midge)?;
        let Some(family) = families.iter().find(|family| family.id() == family_id) else {
            return Ok(false);
        };
        self.engine
            .flush_cf(family)
            .map(|()| true)
            .map_err(QueueStoreError::from_midge)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_flush_for_tests() {
        FAIL_NEXT_FLUSH.with(|cell| cell.set(true));
    }

    /// Called twice, it fails the next two commits in this order.
    #[cfg(test)]
    pub(crate) fn fail_next_commit_for_tests(error: cntryl_midge::MidgeError) {
        NEXT_COMMIT_ERRORS.with_borrow_mut(|errors| errors.push_back(error));
    }

    /// Run `action` while storage holds the next commit. The action can ask for
    /// another one, which belongs to the commit after that.
    #[cfg(test)]
    pub(crate) fn during_next_commit_for_tests(action: impl FnOnce() + 'static) {
        DURING_NEXT_COMMIT.set(Some(Box::new(action)));
    }

    #[cfg(test)]
    pub(crate) fn clear_commit_error_for_tests() {
        NEXT_COMMIT_ERRORS.with_borrow_mut(VecDeque::clear);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_commit_after_apply_for_tests(error: cntryl_midge::MidgeError) {
        NEXT_COMMIT_ERROR_AFTER_APPLY.with(|cell| *cell.borrow_mut() = Some(error));
    }

    #[cfg(test)]
    pub(crate) fn fail_reads_of_for_tests(key: Vec<u8>) {
        UNREADABLE_KEY.set(Some(key));
    }

    /// This queue cannot be loaded any more.
    #[cfg(test)]
    pub(crate) fn remove_id_reservation_for_tests(&self, key: &QueueKey) {
        let mut transaction = self
            .begin(key.family.id(), QueueTransactionMode::ReadWrite)
            .expect("begin removal of the ID reservation");
        transaction
            .delete(QueueActor::meta_key(key))
            .expect("delete the ID reservation");
        transaction
            .commit()
            .expect("commit removal of the ID reservation");
    }

    /// The next load of this queue has to write its index again.
    #[cfg(test)]
    pub(crate) fn remove_index_for_tests(&self, key: &QueueKey) {
        let mut transaction = self
            .begin(key.family.id(), QueueTransactionMode::ReadWrite)
            .expect("begin removal of the index");
        transaction
            .delete(QueueActor::index_meta_key(key))
            .expect("delete the index");
        transaction.commit().expect("commit removal of the index");
    }
}

impl From<Arc<cntryl_midge::Engine>> for QueueStore {
    fn from(engine: Arc<cntryl_midge::Engine>) -> Self {
        Self::new(engine)
    }
}

impl From<fitz_storage::storage::FitzStorageEngine> for QueueStore {
    fn from(engine: fitz_storage::storage::FitzStorageEngine) -> Self {
        Self {
            engine,
            writes: unsettled_writes::WriteTracker::default(),
            stall: StorageStall::default(),
        }
    }
}

impl QueueTransaction {
    /// Write no trace contexts, because storage found them too large.
    pub(super) fn leave_out_trace_contexts(&mut self) {
        self.leaves_out_trace_contexts = true;
    }

    pub(super) fn leaves_out_trace_contexts(&self) -> bool {
        self.leaves_out_trace_contexts
    }

    pub(super) fn get(&self, key: &[u8]) -> Result<Option<Bytes>, QueueStoreError> {
        #[cfg(test)]
        if UNREADABLE_KEY.with_borrow(|unreadable| unreadable.as_deref() == Some(key)) {
            let error = cntryl_midge::MidgeError::Internal("Injected read failure".to_string());
            return Err(QueueStoreError::from_midge(error));
        }
        self.inner.get(key).map_err(QueueStoreError::from_midge)
    }

    pub(super) fn put(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl: Option<u64>,
    ) -> Result<(), QueueStoreError> {
        self.inner
            .put(key, value, ttl)
            .map_err(QueueStoreError::from_midge)
    }

    pub(super) fn delete(&mut self, key: Vec<u8>) -> Result<(), QueueStoreError> {
        self.inner.delete(key).map_err(QueueStoreError::from_midge)
    }

    pub(super) fn commit(self) -> Result<(), QueueStoreError> {
        self.commit_with_pressure_wait(STORAGE_WAIT)
    }

    /// Commit work that no client waits for.
    pub(super) fn commit_due_work(self) -> Result<(), QueueStoreError> {
        let timeout = self.due_work_wait();
        self.commit_with_pressure_wait(timeout)
    }

    /// The first write that meets a stall waits for it. Later ones only probe,
    /// or a list of expired leases would hold up the family for minutes.
    pub(super) fn due_work_wait(&self) -> Duration {
        if self.stall.lock().is_some() {
            STALLED_STORAGE_PROBE
        } else {
            STORAGE_WAIT
        }
    }

    pub(super) fn commit_with_pressure_wait(
        self,
        timeout: Duration,
    ) -> Result<(), QueueStoreError> {
        self.commit_with_pressure_wait_timed(timeout, false)
    }

    pub(super) fn commit_with_pressure_wait_timed(
        self,
        timeout: Duration,
        ack: bool,
    ) -> Result<(), QueueStoreError> {
        // Wait before mutation submission; never retry an unknown commit outcome.
        if !self.read_only {
            let allowed =
                super::ack_timing::measure(ack, super::ack_timing::Phase::Admission, || {
                    self.engine
                        .wait_for_write_stall_clear(self.family, timeout)
                        .map_err(QueueStoreError::from_midge)
                });
            let allowed = allowed?;
            *self.stall.lock() = (!allowed).then(|| Instant::now() + STALLED_STORAGE_PAUSE);
            if !allowed {
                return Err(QueueStoreError {
                    message: format!("Queue storage admission remained stalled for {timeout:?}"),
                    midge_error: None,
                    admission_stalled: true,
                    unsettled: false,
                });
            }
        }
        super::ack_timing::measure(ack, super::ack_timing::Phase::Commit, || {
            self.writes
                .commit(self.inner)
                .map_err(QueueStoreError::from_midge)
        })
    }

    // Queue row kinds follow the queue identity, so every owned marker is relevant.
    pub(crate) fn visit_rows(
        &self,
        context: &str,
        visit: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        fitz_storage::storage::domain_scan::visit_domain_marker_rows(
            &self.inner,
            fitz_storage::utils::storage_key::DomainKeyspace::Queue,
            |_| true,
            context,
            visit,
        )
    }

    #[cfg(test)]
    pub(crate) fn scan_all(
        &self,
    ) -> Result<impl Iterator<Item = Result<(Bytes, Bytes), QueueStoreError>> + '_, QueueStoreError>
    {
        fitz_storage::storage::domain_scan::scan_domain_rows(
            &self.inner,
            fitz_storage::utils::storage_key::DomainKeyspace::Queue,
        )
        .map(|rows| rows.map(|row| row.map_err(QueueStoreError::from_midge)))
        .map_err(QueueStoreError::from_midge)
    }

    fn scan_prefix<'a, T>(
        &'a self,
        prefix: &'a Bytes,
        label: &'static str,
        decode: impl Fn(&[u8], &[u8], &[u8]) -> Result<T, String> + 'a,
    ) -> Result<impl Iterator<Item = Result<T, String>> + 'a, String> {
        let scan_error = move |error| {
            format!(
                "Failed to scan queue {label}: {:?}",
                QueueStoreError::from_midge(error)
            )
        };
        let rows = self
            .inner
            .scan(&Query::new().prefix(prefix.clone()))
            .map_err(scan_error)?;
        Ok(rows.map(move |row| {
            let (key, value) = row.map_err(scan_error)?;
            decode(&key, &value, prefix)
        }))
    }

    pub(super) fn has_rows(&self, prefix: &[u8]) -> Result<bool, QueueStoreError> {
        let first = Query::new().prefix(Bytes::copy_from_slice(prefix)).limit(1);
        self.inner
            .count_scan(&first)
            .map(|count| count != 0)
            .map_err(QueueStoreError::from_midge)
    }

    fn collect_prefix_keys(
        &self,
        prefix: Bytes,
        keys: &mut Vec<Vec<u8>>,
    ) -> Result<(), QueueStoreError> {
        self.inner
            .try_fold_scan(&Query::new().prefix(prefix), (), |(), key, _| {
                keys.push(key.to_vec());
                Ok(ControlFlow::Continue(()))
            })
            .map_err(QueueStoreError::from_midge)
    }
}

pub(super) struct QueuePersistence {
    pub store: QueueStore,
    pub recovery: Arc<QueueRecoveryStore>,
    pub body_key_prefix: Vec<u8>,
    pub trace_context_key_prefix: Vec<u8>,
}

impl QueuePersistence {
    pub(super) fn new(engine: impl Into<QueueStore>, key: &QueueKey) -> Self {
        let store = engine.into().for_actor();
        Self {
            recovery: Arc::new(QueueRecoveryStore::new(store.clone(), key.clone())),
            body_key_prefix: QueueActor::body_key_prefix(key),
            trace_context_key_prefix: QueueActor::trace_context_key_prefix(key),
            store,
        }
    }
}

pub(super) struct QueueRecoveryStore {
    store: QueueStore,
    key: QueueKey,
    pub meta_key: Vec<u8>,
    pub index_meta_key: Vec<u8>,
    pub header_key_prefix: Bytes,
    pub ready_index_prefix: Bytes,
    pub delayed_index_prefix: Bytes,
    pub dlq_index_prefix: Bytes,
}

pub(super) struct QueueRecoverySnapshot(QueueTransaction);

pub(super) struct QueueIndexRebuild<'a> {
    pub meta: IndexMetaSnapshot,
    pub ready: &'a [VecDeque<ReadyRange>],
    pub delayed: &'a FastMap<MessageId, u64>,
    pub dlq: &'a FastMap<MessageId, u64>,
    pub retention_deadlines: &'a FastMap<u64, u64>,
    pub now_epoch_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TimedIndexEntry {
    pub timestamp: u64,
    pub id: MessageId,
    pub expires_at_ms: Option<u64>,
}

impl QueueRecoveryStore {
    pub(super) fn new(store: QueueStore, key: QueueKey) -> Self {
        Self {
            meta_key: QueueActor::meta_key(&key),
            index_meta_key: QueueActor::index_meta_key(&key),
            header_key_prefix: QueueActor::header_key_prefix(&key).into(),
            ready_index_prefix: QueueActor::ready_index_prefix(&key).into(),
            delayed_index_prefix: QueueActor::delayed_index_prefix(&key).into(),
            dlq_index_prefix: QueueActor::dlq_index_prefix(&key).into(),
            store,
            key,
        }
    }

    pub(super) fn snapshot(&self) -> Result<QueueRecoverySnapshot, String> {
        self.store
            .begin(self.key.family.id(), QueueTransactionMode::ReadOnly)
            .map(QueueRecoverySnapshot)
            .map_err(|error| format!("Failed to begin queue recovery snapshot: {error:?}"))
    }

    pub(super) fn read_index(
        &self,
        snapshot: &QueueRecoverySnapshot,
    ) -> Result<IndexMetaSnapshot, IndexRecoveryAttempt> {
        let index_meta = match snapshot.0.get(&self.index_meta_key) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Err(IndexRecoveryAttempt::Missing),
            Err(error) => {
                return Err(IndexRecoveryAttempt::Error {
                    reason: format!("Failed to read queue index meta: {error:?}"),
                })
            }
        };
        QueueActor::decode_index_meta(&index_meta)
            .map_err(|reason| IndexRecoveryAttempt::Invalid { reason })
    }

    pub(super) fn ready_ranges<'a>(
        &'a self,
        snapshot: &'a QueueRecoverySnapshot,
    ) -> Result<impl Iterator<Item = Result<ReadyRange, String>> + 'a, String> {
        snapshot
            .0
            .scan_prefix(&self.ready_index_prefix, "ready index", decode_ready)
    }

    pub(super) fn delayed_entries<'a>(
        &'a self,
        snapshot: &'a QueueRecoverySnapshot,
    ) -> Result<impl Iterator<Item = Result<TimedIndexEntry, String>> + 'a, String> {
        snapshot
            .0
            .scan_prefix(&self.delayed_index_prefix, "delayed index", decode_delayed)
    }

    pub(super) fn dead_letters<'a>(
        &'a self,
        snapshot: &'a QueueRecoverySnapshot,
    ) -> Result<impl Iterator<Item = Result<TimedIndexEntry, String>> + 'a, String> {
        snapshot
            .0
            .scan_prefix(&self.dlq_index_prefix, "DLQ index", decode_dlq)
    }

    pub(super) fn headers<'a>(
        &'a self,
        snapshot: &'a QueueRecoverySnapshot,
    ) -> Result<impl Iterator<Item = Result<(MessageId, QueueRecord), String>> + 'a, String> {
        snapshot.0.scan_prefix(
            &self.header_key_prefix,
            "headers for recovery",
            decode_header,
        )
    }

    pub(super) fn replace_index(&self, state: &QueueIndexRebuild<'_>) -> Result<(), String> {
        let mut transaction = self
            .store
            .begin(self.key.family.id(), QueueTransactionMode::ReadWrite)
            .map_err(|error| format!("Failed to begin queue index rebuild tx: {error:?}"))?;
        let ready_prefix = &self.ready_index_prefix;
        let delayed_prefix = &self.delayed_index_prefix;
        let dlq_prefix = &self.dlq_index_prefix;
        // Read every old key before mutation; the replacement is one atomic commit.
        let mut stale_keys = Vec::new();
        for (prefix, label) in [
            (ready_prefix, "ready"),
            (delayed_prefix, "delayed"),
            (dlq_prefix, "DLQ"),
        ] {
            transaction
                .collect_prefix_keys(prefix.clone(), &mut stale_keys)
                .map_err(|error| format!("Failed to scan {label} index for rebuild: {error:?}"))?;
        }
        for key in stale_keys {
            transaction
                .delete(key)
                .map_err(|error| format!("Failed to delete stale queue index key: {error:?}"))?;
        }
        for (shard, ranges) in state.ready.iter().enumerate() {
            for range in ranges {
                transaction
                    .put(
                        QueueActor::ready_range_key_with_prefix(ready_prefix, shard, range.next),
                        QueueActor::encode_ready_range_value(*range),
                        None,
                    )
                    .map_err(|error| format!("Failed to write queue ready index: {error:?}"))?;
            }
        }
        for (rows, prefix, label) in [
            (state.delayed, delayed_prefix, "delayed"),
            (state.dlq, dlq_prefix, "DLQ"),
        ] {
            for (&id, &timestamp) in rows {
                let deadline = state.retention_deadlines.get(&id.as_u64()).copied();
                transaction
                    .put(
                        QueueActor::delayed_index_key_with_prefix(prefix, timestamp, id),
                        QueueActor::index_expiry_value(deadline),
                        QueueActor::ttl_seconds_until(deadline, state.now_epoch_ms),
                    )
                    .map_err(|error| format!("Failed to write queue {label} index: {error:?}"))?;
            }
        }
        transaction
            .put(
                self.index_meta_key.clone(),
                QueueActor::encode_index_meta(
                    state.meta.next_id,
                    state.meta.ready_count,
                    state.meta.delayed_count,
                    state.meta.next_delayed_visibility_ms,
                ),
                None,
            )
            .map_err(|error| format!("Failed to write queue index meta: {error:?}"))?;
        transaction
            .commit()
            .map_err(|error| format!("Failed to commit queue index rebuild: {error:?}"))
    }

    pub(super) fn next_id(&self, snapshot: &QueueRecoverySnapshot) -> Result<Option<u64>, String> {
        // The reservation row, not potentially corrupt index metadata, owns the
        // fallback ID floor. Read it from the same snapshot as the index/headers.
        Self::decode_reservation_id(snapshot.0.get(&self.meta_key))
    }

    fn decode_reservation_id(
        reservation: Result<Option<Bytes>, QueueStoreError>,
    ) -> Result<Option<u64>, String> {
        match reservation {
            Ok(None) => Ok(None),
            Ok(Some(bytes)) => QueueActor::decode_meta(&bytes)
                .map(Some)
                .ok_or_else(|| "Queue ID reservation has invalid encoding".to_string()),
            Err(error) => Err(format!("Failed to read queue ID reservation: {error:?}")),
        }
    }
}

fn decode_ready(key: &[u8], value: &[u8], prefix: &[u8]) -> Result<ReadyRange, String> {
    let (shard, start) =
        QueueActor::parse_ready_range_key(key, prefix).ok_or("Malformed queue ready index key")?;
    let range =
        QueueActor::decode_ready_range(start, value).ok_or("Malformed queue ready index value")?;
    if shard != QueueActor::ready_shard_index(range.next) {
        return Err("Queue ready index shard does not match message ID".to_string());
    }
    Ok(range)
}

fn decode_delayed(key: &[u8], value: &[u8], prefix: &[u8]) -> Result<TimedIndexEntry, String> {
    let (timestamp, id) = QueueActor::parse_delayed_index_key(key, prefix)
        .ok_or_else(|| "Malformed queue delayed index key".to_string())?;
    decode_timed_index(timestamp, id, value)
}

fn decode_dlq(key: &[u8], value: &[u8], prefix: &[u8]) -> Result<TimedIndexEntry, String> {
    let (timestamp, id) = QueueActor::parse_dlq_index_key(key, prefix)
        .ok_or_else(|| "Malformed queue DLQ index key".to_string())?;
    decode_timed_index(timestamp, id, value)
}

fn decode_timed_index(
    timestamp: u64,
    id: MessageId,
    value: &[u8],
) -> Result<TimedIndexEntry, String> {
    let expires_at_ms = if value.is_empty() {
        None
    } else {
        let bytes: [u8; 8] = value
            .try_into()
            .map_err(|_| "Malformed queue index expiry".to_string())?;
        let deadline = u64::from_le_bytes(bytes);
        (deadline != 0).then_some(deadline)
    };
    Ok(TimedIndexEntry {
        timestamp,
        id,
        expires_at_ms,
    })
}

fn decode_header(
    key: &[u8],
    value: &[u8],
    prefix: &[u8],
) -> Result<(MessageId, QueueRecord), String> {
    let id = QueueActor::parse_message_id_from_key(key, prefix)
        .ok_or("Malformed authoritative queue header key")?;
    let record = QueueActor::decode_record_header(value)
        .map_err(|_| format!("Malformed authoritative queue header record for message {id}"))?;
    Ok((id, record))
}

#[cfg(test)]
pub(crate) mod late_writes;
#[cfg(test)]
mod tests;
mod unsettled_writes;
