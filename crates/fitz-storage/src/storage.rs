//! Fitz-owned storage facade over the current Midge engine.
//!
//! This is intentionally not a backend abstraction. Midge remains the storage
//! engine; the facade localizes Midge terminology at Fitz construction and
//! store boundaries.

use std::sync::Arc;

pub mod cf_validation;
pub mod cloud_memory_budget;
pub mod domain_scan;
pub mod name_scan;
mod settle_commits;
pub mod write_admission;
mod write_policy;

#[derive(Clone)]
pub struct FitzStorageEngine {
    inner: Arc<cntryl_midge::Engine>,
}

impl FitzStorageEngine {
    /// Read the engine counters bracketing one diagnostic benchmark sample.
    ///
    /// # Errors
    /// Returns the engine error if the runtime cannot provide a snapshot.
    #[cfg(feature = "benchkit")]
    pub fn benchmark_metrics(
        &self,
    ) -> cntryl_midge::MidgeResult<cntryl_midge::RuntimeMetricsSnapshot> {
        self.inner.metrics().get_runtime_metrics()
    }

    pub fn new(inner: Arc<cntryl_midge::Engine>) -> Self {
        Self { inner }
    }

    /// The engine, for a holder that must not keep it from shutting down.
    #[must_use]
    pub fn downgrade(&self) -> std::sync::Weak<cntryl_midge::Engine> {
        Arc::downgrade(&self.inner)
    }

    /// Whether this handle uses the given engine.
    #[must_use]
    pub fn uses(&self, engine: &std::sync::Weak<cntryl_midge::Engine>) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.inner), engine.as_ptr())
    }

    ///
    /// # Errors
    /// Returns an error if Midge cannot enumerate the provisioned families.
    pub fn list_column_families(
        &self,
    ) -> cntryl_midge::MidgeResult<Vec<cntryl_midge::ColumnFamilyHandle>> {
        self.inner.list_column_families()
    }

    ///
    /// # Errors
    /// Returns an error if the transaction cannot be opened for the supplied family.
    pub fn begin_tx(
        &self,
        family: cntryl_midge::ColumnFamilyId,
        mode: cntryl_midge::TransactionMode,
    ) -> cntryl_midge::MidgeResult<cntryl_midge::Transaction> {
        self.inner.begin_tx(family, mode)
    }

    ///
    /// # Errors
    /// Returns an error if Midge cannot flush the supplied family.
    pub fn flush_cf(
        &self,
        family: &cntryl_midge::ColumnFamilyHandle,
    ) -> cntryl_midge::MidgeResult<()> {
        self.inner.flush_cf(family)
    }

    ///
    /// # Errors
    /// Returns an error if Midge cannot report the family write-pressure state.
    pub fn wait_for_write_stall_clear(
        &self,
        family: cntryl_midge::ColumnFamilyId,
        timeout: std::time::Duration,
    ) -> cntryl_midge::MidgeResult<bool> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Ok(false);
            }
            // Recheck in bounded slices: pressure relief does not always emit
            // a flush/compaction completion to wake an existing waiter.
            if self.inner.wait_for_write_stall_clear(
                family,
                remaining.min(std::time::Duration::from_secs(1)),
            )? {
                return Ok(true);
            }
        }
    }
}

impl From<Arc<cntryl_midge::Engine>> for FitzStorageEngine {
    fn from(inner: Arc<cntryl_midge::Engine>) -> Self {
        Self::new(inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{TransactionMode, WriteOptions};

    fn make_storage() -> FitzStorageEngine {
        let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
        FitzStorageEngine::new(engine)
    }

    #[test]
    fn should_read_identical_keys_from_the_requested_route_family() {
        // Arrange
        let engine = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
        for (family, value) in [(1, b"first".as_slice()), (2, b"second".as_slice())] {
            let mut transaction = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
            transaction
                .put(b"shared-key".to_vec(), value.to_vec(), None)
                .unwrap();
            transaction.commit(WriteOptions::strict()).unwrap();
        }
        let storage = FitzStorageEngine::new(engine);

        // Act
        let values = [1, 2].map(|family| {
            let transaction = storage.begin_tx(family, TransactionMode::ReadOnly).unwrap();
            transaction.get(b"shared-key").unwrap().unwrap().to_vec()
        });

        // Assert
        assert_eq!(values, [b"first".to_vec(), b"second".to_vec()]);
    }

    #[test]
    fn should_list_route_family_column_families() {
        // Arrange
        let storage = make_storage();

        // Act
        let families = storage
            .list_column_families()
            .expect("list route-family column families");

        // Assert
        assert!(families.iter().any(|family| family.id() == 1));
    }
}
