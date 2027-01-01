//! Startup deletes many leftover rows within the limits of storage.

use super::*;
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::actor::startup_reconciliation::MAX_CLEANUP_ROWS;
use cntryl_midge::{Engine, MemoryBudget, OpenOptions, Query, TransactionMode, WriteOptions};
use fitz_storage::domains::WritePolicy;

const FAMILY: u32 = 1;
/// More than one transaction can delete with [`CLOUD_MEMORY_BYTES`].
const MANY_ROWS: u64 = 5_000;
const CLOUD_MEMORY_BYTES: usize = 16 * 1024 * 1024;
const ROWS_PER_SEED: usize = 250;

struct CloudStore {
    engine: Arc<Engine>,
    shutdown_budget: Duration,
    _directory: tempfile::TempDir,
}

impl CloudStore {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("create cloud simulation directory");
        let options = OpenOptions::cloud_simulated(directory.path(), "queue", "startup-cleanup")
            .memory_budget(MemoryBudget::Bytes(CLOUD_MEMORY_BYTES))
            .build()
            .expect("build cloud options");
        let shutdown_budget = options.runtime_response_timeout();
        let engine = Arc::new(Engine::open(options).expect("open cloud engine"));
        engine
            .create_column_family("cf_1")
            .expect("create column family");
        Self {
            engine,
            shutdown_budget,
            _directory: directory,
        }
    }

    fn queue_store(&self) -> QueueStore {
        QueueStore::new(self.engine.clone()).with_write_policy(WritePolicy::CloudBuffered)
    }

    fn shut_down(self) {
        crate::testkit::midge::shutdown_test_engine_with_timeout(self.engine, self.shutdown_budget);
    }
}

fn key(marker: u8, id: Option<u64>) -> Vec<u8> {
    storage_key::prefixed_key(
        "test",
        DomainKeyspace::Queue,
        &authoritative_queue_validation_suffix(marker, id),
    )
}

/// Write one row with each ID in small transactions. Storage may have to flush
/// before it accepts the next one.
fn seed(engine: &Engine, marker: u8, ids: std::ops::RangeInclusive<u64>, value: &[u8]) {
    let ids: Vec<u64> = ids.collect();
    let deadline = Instant::now() + Duration::from_mins(1);
    for ids in ids.chunks(ROWS_PER_SEED) {
        loop {
            let mut txn = engine
                .begin_tx(FAMILY, TransactionMode::ReadWrite)
                .expect("begin seed");
            for id in ids {
                txn.put(key(marker, Some(*id)), value.to_vec(), None)
                    .expect("stage seed row");
            }
            let Err(error) = txn.commit(WriteOptions::best_effort()) else {
                break;
            };
            assert!(Instant::now() < deadline, "{error}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn count(engine: &Engine, marker: u8) -> u64 {
    engine
        .begin_tx(FAMILY, TransactionMode::ReadOnly)
        .expect("begin read")
        .count_scan(&Query::new().prefix(Bytes::from(key(marker, None))))
        .expect("count rows")
}

#[test]
fn should_discard_more_trace_contexts_than_one_transaction_can_delete() {
    // Arrange
    let store = CloudStore::new();
    let marker = QUEUE_KEY_FAMILY_TRACE_CONTEXT;
    seed(&store.engine, marker, 1..=MANY_ROWS, b"leftover");
    let seeded = count(&store.engine, marker);

    // Act
    let result = QueueActor::prepare_persisted_state_for_existing_families(store.queue_store());

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(seeded, MANY_ROWS);
    assert_eq!(count(&store.engine, marker), 0);
    store.shut_down();
}

#[test]
fn should_discard_more_incomplete_records_than_one_transaction_can_delete() {
    // Arrange
    let store = CloudStore::new();
    let marker = QUEUE_KEY_FAMILY_BODY;
    seed(&store.engine, marker, 1..=MANY_ROWS, b"body");
    let seeded = count(&store.engine, marker);

    // Act
    let result = QueueActor::prepare_persisted_state_for_existing_families(store.queue_store());

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(seeded, MANY_ROWS);
    assert_eq!(count(&store.engine, marker), 0);
    store.shut_down();
}

/// The next start finds the queue by the incomplete record that is left.
#[test]
fn should_finish_an_interrupted_cleanup_of_an_index() {
    // Arrange
    let store = create_test_engine_with_cfs(vec![FAMILY]);
    let index_rows = 2 * MAX_CLEANUP_ROWS as u64;
    seed(&store, QUEUE_KEY_FAMILY_READY_INDEX, 1..=index_rows, &[1]);
    seed(&store, QUEUE_KEY_FAMILY_BODY, 1..=1, b"body");
    let failure = cntryl_midge::MidgeError::Internal("interrupted".to_string());
    QueueStore::fail_next_commit_after_apply_for_tests(failure);
    let interrupted = QueueActor::prepare_persisted_state_for_existing_families(store.clone());
    let left = count(&store, QUEUE_KEY_FAMILY_READY_INDEX);

    // Act
    let result = QueueActor::prepare_persisted_state_for_existing_families(store.clone());

    // Assert
    assert!(interrupted.is_err());
    assert_eq!(left, index_rows - MAX_CLEANUP_ROWS as u64);
    assert_eq!(result, Ok(()));
    assert_eq!(count(&store, QUEUE_KEY_FAMILY_READY_INDEX), 0);
    assert_eq!(count(&store, QUEUE_KEY_FAMILY_BODY), 0);
}

#[test]
fn should_start_when_storage_does_not_delete_leftover_trace_contexts() {
    // Arrange
    let engine = create_test_engine_with_cfs(vec![FAMILY]);
    let marker = QUEUE_KEY_FAMILY_TRACE_CONTEXT;
    seed(&engine, marker, 1..=1, b"leftover");
    let store = QueueStore::new(engine.clone());
    let failure = cntryl_midge::MidgeError::Internal("no answer".to_string());
    QueueStore::fail_next_commit_for_tests(failure);

    // Act
    let result = QueueActor::prepare_persisted_state_for_existing_families(store.clone());

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(count(&engine, marker), 1);
    // The required cleanup of the next family is still possible.
    assert_eq!(store.unsettled_write(), None);
}
