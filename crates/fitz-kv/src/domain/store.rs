//! Sole Midge boundary for KV data transactions.

use bytes::Bytes;
use std::ops::ControlFlow;
use std::sync::Arc;

use super::{KvError, TxMode};
use fitz_storage::storage::domain_scan;
use fitz_storage::utils::storage_key::DomainKeyspace;

mod drop_scope;
mod inventory_coordination;
#[cfg(test)]
mod late_writes;
mod write_admission;

pub(crate) use write_admission::{SubmittedCommit, ADMISSION_PROBE};

#[cfg(test)]
pub(crate) use late_writes::LateWrites;
#[cfg(test)]
pub(crate) use write_admission::inject_admission;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) type CommitObserver = Arc<parking_lot::Mutex<Vec<cntryl_midge::WriteOptions>>>;

#[derive(Clone)]
pub(crate) struct KvStore {
    engine: fitz_storage::storage::FitzStorageEngine,
    inventory_gates: Arc<inventory_coordination::InventoryGates>,
    /// Longest storage may take to answer a commit that it had room for.
    answer_limit: std::time::Duration,
    #[cfg(test)]
    commit_observer: Option<CommitObserver>,
    #[cfg(test)]
    get_observer: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    commit_gate: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    late_writes: LateWrites,
}

pub(crate) struct KvTransaction {
    inner: cntryl_midge::Transaction,
    store: KvStore,
    family: u32,
    /// Whether storage has accepted a write.
    #[cfg(test)]
    has_writes: bool,
}

impl KvStore {
    pub(crate) fn new(engine: Arc<cntryl_midge::Engine>) -> Self {
        Self {
            engine: fitz_storage::storage::FitzStorageEngine::new(engine),
            inventory_gates: Arc::default(),
            answer_limit: write_admission::ANSWER_LIMIT,
            #[cfg(test)]
            commit_observer: None,
            #[cfg(test)]
            get_observer: None,
            #[cfg(test)]
            commit_gate: None,
            #[cfg(test)]
            late_writes: LateWrites::default(),
        }
    }

    /// A way back to this store that does not keep the engine from shutting
    /// down meanwhile. It fails once the engine is gone.
    pub(crate) fn downgrade(&self) -> impl FnOnce() -> Option<Self> + Send + 'static {
        let engine = self.engine.downgrade();
        let inventory_gates = self.inventory_gates.clone();
        let answer_limit = self.answer_limit;
        move || {
            let engine = engine.upgrade()?;
            Some(Self {
                inventory_gates,
                answer_limit,
                ..Self::new(engine)
            })
        }
    }

    #[cfg(test)]
    pub(crate) fn with_commit_observer(mut self, observer: CommitObserver) -> Self {
        self.commit_observer = Some(observer);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_get_observer(mut self, observer: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.get_observer = Some(observer);
        self
    }

    /// Call `gate` on the thread that waits for a commit, before it does.
    #[cfg(test)]
    pub(crate) fn with_commit_gate(mut self, gate: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.commit_gate = Some(gate);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_answer_limit(mut self, limit: std::time::Duration) -> Self {
        self.answer_limit = limit;
        self
    }

    #[cfg(test)]
    pub(crate) fn late_writes(&self) -> LateWrites {
        self.late_writes.clone()
    }

    pub(crate) fn begin(&self, column_family: u32, mode: TxMode) -> Result<KvTransaction, KvError> {
        let mode = match mode {
            TxMode::ReadOnly => cntryl_midge::TransactionMode::ReadOnly,
            TxMode::ReadWrite => cntryl_midge::TransactionMode::ReadWrite,
        };
        self.engine
            .begin_tx(column_family, mode)
            .map(|inner| KvTransaction {
                inner,
                store: self.clone(),
                family: column_family,
                #[cfg(test)]
                has_writes: false,
            })
            .map_err(|error| Self::map_error(&error))
    }

    pub(crate) fn column_families(&self) -> Result<Vec<u32>, KvError> {
        self.engine
            .list_column_families()
            .map(|families| families.into_iter().map(|family| family.id()).collect())
            .map_err(|error| Self::map_error(&error))
    }

    /// Return once every write already submitted for `column_family` has
    /// applied or can no longer apply. Blocks as long as storage is stuck.
    ///
    /// # Errors
    ///
    /// Returns a storage error. Earlier writes may then still be waiting.
    pub(crate) fn settle_writes(&self, column_family: u32) -> Result<(), KvError> {
        #[cfg(test)]
        self.late_writes
            .settle()
            .map_err(|error| Self::map_error(&error))?;
        self.engine
            .settle_commits(column_family)
            .map_err(|error| Self::map_error(&error))
    }

    pub(crate) fn map_error(error: &cntryl_midge::MidgeError) -> KvError {
        match error {
            cntryl_midge::MidgeError::WriteConflict(_) | cntryl_midge::MidgeError::Aborted(_) => {
                KvError::Conflict(error.to_string())
            }
            cntryl_midge::MidgeError::Io(_)
            | cntryl_midge::MidgeError::NoSpace(_)
            | cntryl_midge::MidgeError::WriteStall(_)
            | cntryl_midge::MidgeError::LeaseHeld(_)
            | cntryl_midge::MidgeError::LeaseUnavailable(_)
            | cntryl_midge::MidgeError::Busy(_) => KvError::BackendUnavailable(error.to_string()),
            cntryl_midge::MidgeError::Timeout(_) => KvError::Timeout(error.to_string()),
            cntryl_midge::MidgeError::NotFound
            | cntryl_midge::MidgeError::InvalidArgument(_)
            | cntryl_midge::MidgeError::Corruption(_)
            | cntryl_midge::MidgeError::NotSupported(_)
            | cntryl_midge::MidgeError::Internal(_)
            | cntryl_midge::MidgeError::InvalidPath
            | cntryl_midge::MidgeError::RecoveryFailed(_)
            | cntryl_midge::MidgeError::CompatibilityError(_)
            | cntryl_midge::MidgeError::MemoryModeViolation(_)
            | cntryl_midge::MidgeError::Fenced(_)
            | cntryl_midge::MidgeError::Closed(_)
            | cntryl_midge::MidgeError::LeaseIndeterminate(_)
            | cntryl_midge::MidgeError::OutcomeUnknown(_)
            | cntryl_midge::MidgeError::LeaseEpochExhausted
            | cntryl_midge::MidgeError::ResourceLimit(_)
            | cntryl_midge::MidgeError::UnflushedDataPresent { .. } => {
                KvError::BackendError(error.to_string())
            }
        }
    }
}

impl From<Arc<cntryl_midge::Engine>> for KvStore {
    fn from(engine: Arc<cntryl_midge::Engine>) -> Self {
        Self::new(engine)
    }
}

impl KvTransaction {
    /// Fence a write against point mutations and covering range deletions
    /// newer than this transaction's frozen snapshot.
    pub(crate) fn assert_value(
        &mut self,
        key: Vec<u8>,
        expected: Option<&[u8]>,
    ) -> Result<(), KvError> {
        self.inner
            .assert_value(key, expected.map(<[u8]>::to_vec))
            .map_err(|error| KvStore::map_error(&error))
    }

    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        #[cfg(test)]
        if let Some(observer) = &self.store.get_observer {
            observer();
        }
        self.inner
            .get(key)
            .map_err(|error| KvStore::map_error(&error))
    }

    /// Read `keys` from this transaction's snapshot, in order. Keys that share
    /// stored data share the reads for it. All values are in memory at once, so
    /// the caller bounds how many it asks for.
    pub(crate) fn batch_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>, KvError> {
        #[cfg(test)]
        if let Some(observer) = &self.store.get_observer {
            for _ in keys {
                observer();
            }
        }
        self.inner
            .batch_get(keys)
            .map_err(|error| KvStore::map_error(&error))
    }

    #[cfg(test)]
    fn note_write(&mut self, staged: &cntryl_midge::MidgeResult<()>) {
        self.has_writes |= staged.is_ok();
    }

    // Midge stages each write below entirely or not at all, even when moving
    // earlier ones to disk fails. A commit never contains a refused one.

    pub(crate) fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), KvError> {
        let staged = self.inner.put(key, value, None);
        #[cfg(test)]
        self.note_write(&staged);
        staged.map_err(|error| KvStore::map_error(&error))
    }

    pub(crate) fn delete(&mut self, key: Vec<u8>) -> Result<(), KvError> {
        let staged = self.inner.delete(key);
        #[cfg(test)]
        self.note_write(&staged);
        staged.map_err(|error| KvStore::map_error(&error))
    }

    pub(crate) fn delete_range(&mut self, start: Vec<u8>, end: Vec<u8>) -> Result<(), KvError> {
        let staged = self.inner.delete_range(start, end);
        #[cfg(test)]
        self.note_write(&staged);
        staged.map_err(|error| KvStore::map_error(&error))
    }

    pub(crate) fn scan(
        &self,
        prefix: &[u8],
        start: Vec<u8>,
        end: Vec<u8>,
        limit: usize,
        reverse: bool,
    ) -> Result<impl Iterator<Item = Result<(Bytes, Bytes), KvError>> + '_, KvError> {
        let mut query = cntryl_midge::Query::new()
            .prefix(Bytes::copy_from_slice(prefix))
            .start_key(Bytes::from(start))
            .end_key(Bytes::from(end))
            .limit(limit);
        if reverse {
            query = query.reverse();
        }
        self.inner
            .scan(&query)
            .map(|rows| rows.map(|row| row.map_err(|error| KvStore::map_error(&error))))
            .map_err(|error| KvStore::map_error(&error))
    }

    /// Reduce borrowed rows without retaining storage buffers for the whole scan.
    pub(super) fn try_fold_prefix<A>(
        &self,
        prefix: Vec<u8>,
        start: Option<Vec<u8>>,
        limit: Option<usize>,
        init: A,
        mut step: impl FnMut(A, &[u8], &[u8]) -> Result<A, String>,
    ) -> Result<A, String> {
        let mut query = cntryl_midge::Query::new().prefix(Bytes::from(prefix));
        if let Some(start) = start {
            query = query.start_key(Bytes::from(start));
        }
        if let Some(limit) = limit {
            query = query.limit(limit);
        }
        domain_scan::try_fold_scan(
            &self.inner,
            &query,
            "scan KV prefix",
            init,
            |state, key, value| step(state, key, value).map(ControlFlow::Continue),
        )
    }

    pub(super) fn first_inventory_key(
        &self,
        query: cntryl_midge::Query,
    ) -> Result<Option<Bytes>, KvError> {
        self.inner
            .scan(&query.cache_fill(cntryl_midge::CacheFill::Bypass).limit(1))
            .map_err(|error| KvStore::map_error(&error))?
            .next()
            .transpose()
            .map(|row| row.map(|(key, _)| key))
            .map_err(|error| KvStore::map_error(&error))
    }

    pub(super) fn has_inventory_row(&self, query: cntryl_midge::Query) -> Result<bool, KvError> {
        self.inner
            .count_scan(&query.cache_fill(cntryl_midge::CacheFill::Bypass).limit(1))
            .map(|count| count != 0)
            .map_err(|error| KvStore::map_error(&error))
    }

    /// Use a single range for a known prefix or skip unrelated markers across realms.
    pub(super) fn visit_scope(
        &self,
        marker: u8,
        prefix: Option<Vec<u8>>,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        if let Some(prefix) = prefix {
            return self
                .try_fold_prefix(prefix, None, None, (), |(), key, value| visit(key, value));
        }
        domain_scan::visit_domain_marker_rows(
            &self.inner,
            DomainKeyspace::Kv,
            |candidate| candidate == marker,
            "scan KV rows",
            visit,
        )
    }
}
