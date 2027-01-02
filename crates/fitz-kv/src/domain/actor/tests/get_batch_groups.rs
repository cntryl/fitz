//! How `GET_BATCH` groups its storage reads.

use super::*;
use cntryl_midge::__internal::simulation::{Operation, Schedule, SimulatedObjectStore};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn scope(family: u32) -> KvResourceScope {
    KvResourceScope::new(RouteFamily::new(family), "realm", "area", "rows")
}

fn row_key(index: usize) -> Bytes {
    Bytes::from(format!("{index:08}"))
}

/// Bytes that do not compress, different for each row.
fn row_value(index: usize, len: usize) -> Bytes {
    let mut state = u64::try_from(index).unwrap() + 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn put_rows(actor: &mut KvActor, family: u32, rows: usize, value_len: usize) {
    let scope = scope(family);
    let tx_id = begin_with_scope(actor, scope.clone());
    for index in 0..rows {
        let response = actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: row_key(index),
            value: row_value(index, value_len),
        });
        assert!(matches!(response, KvResponse::PutOk));
    }
    let response = actor.handle(KvMessage::Commit {
        tx_id,
        scope,
        persistence: fitz_storage::domains::CommitPersistence::Buffered,
    });
    assert!(matches!(response, KvResponse::CommitOk), "{response:?}");
}

fn read_rows(actor: &mut KvActor, family: u32, rows: &[usize]) -> Vec<Option<Bytes>> {
    let response = actor.handle(KvMessage::GetBatch {
        route_family: RouteFamily::new(family),
        items: rows
            .iter()
            .map(|index| crate::domain::KvGetBatchRequestItem {
                scope: scope(family),
                key: row_key(*index),
            })
            .collect(),
    });
    let KvResponse::GetBatchResult { items } = response else {
        panic!("expected batch result, got {response:?}");
    };
    items.into_iter().map(|item| item.value).collect()
}

/// Count the keys that `actor` asks storage for.
fn count_key_reads(actor: &mut KvActor) -> Arc<AtomicUsize> {
    let reads = Arc::new(AtomicUsize::new(0));
    let observed = reads.clone();
    actor.store = actor.store.clone().with_get_observer(Arc::new(move || {
        observed.fetch_add(1, Ordering::SeqCst);
    }));
    reads
}

/// A bucket with flushed rows, which every reader opens with an empty cache.
struct ColdBucket {
    objects: SimulatedObjectStore,
    family: u32,
}

impl ColdBucket {
    fn with_rows(rows: usize, value_len: usize) -> Self {
        let mut bucket = Self {
            objects: SimulatedObjectStore::versioned(Schedule::Eager),
            family: 0,
        };
        bucket.open(|engine| {
            let family = engine.create_column_family("tenant_default").unwrap();
            let mut actor = KvActor::new(engine.clone()).with_write_policies(
                fitz_storage::domains::WritePolicy::CloudBuffered,
                fitz_storage::domains::WritePolicy::CloudBuffered,
            );
            put_rows(&mut actor, family.id(), rows, value_len);
            engine.flush_cf(&family).unwrap();
            family.id()
        });
        bucket
    }

    fn open(&mut self, run: impl FnOnce(&Arc<cntryl_midge::Engine>) -> u32) {
        let cache = tempfile::tempdir().unwrap();
        let options = cntryl_midge::OpenOptions::cloud_simulated(cache.path(), "kv", "batch")
            .object_store_for_testing(Arc::new(self.objects.process()))
            // Compaction reads the same tables at any time.
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let budget = options.operation_timeout();
        let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
        self.family = run(&engine);
        crate::testkit::midge::shutdown_test_engine_with_timeout(engine, budget);
    }

    /// Requests for table data that `read` makes on an empty cache.
    fn table_requests(&mut self, read: impl FnOnce(&mut KvActor, u32)) -> usize {
        let objects = self.objects.clone();
        let family = self.family;
        let count = || {
            let trace = objects.trace();
            trace
                .iter()
                .filter(|(id, _)| id.operation == Operation::RangeRead && id.key.contains("sst/"))
                .count()
        };
        let mut requests = 0;
        self.open(|engine| {
            let mut actor = KvActor::new(engine.clone());
            let before = count();
            read(&mut actor, family);
            requests = count() - before;
            family
        });
        requests
    }
}

#[test]
fn should_match_single_reads_when_a_batch_has_duplicates_and_missing_keys() {
    // Arrange
    let mut actor = test_actor();
    put_rows(&mut actor, 1, 200, 40);
    let rows: Vec<_> = (0..400).map(|index| index * 7 % 250).collect();
    let expected: Vec<_> = rows
        .iter()
        .map(|index| (*index < 200).then(|| row_value(*index, 40)))
        .collect();

    // Act
    let values = read_rows(&mut actor, 1, &rows);

    // Assert
    assert_eq!(values, expected);
}

#[test]
fn should_use_fewer_cloud_requests_when_a_cold_batch_is_spread_out() {
    // Arrange
    let mut bucket = ColdBucket::with_rows(4_000, 500);
    let rows: Vec<_> = (0..128).map(|index| index * 2_741 % 4_000).collect();
    let single = bucket.table_requests(|actor, family| {
        for row in &rows {
            read_rows(actor, family, &[*row]);
        }
    });

    // Act
    let batch = bucket.table_requests(|actor, family| {
        let values = read_rows(actor, family, &rows);
        assert!(values.iter().all(Option::is_some));
    });

    // Assert
    assert!(batch * 2 < single, "batch {batch}, single {single}");
}

#[test]
fn should_stop_loading_values_soon_after_the_response_is_full() {
    // Arrange
    let mut actor = test_actor().with_max_message_bytes(10_000);
    put_rows(&mut actor, 1, 200, 3_000);
    let reads = count_key_reads(&mut actor);
    let rows: Vec<_> = (0..200).collect();

    // Act
    let values = read_rows(&mut actor, 1, &rows);

    // Assert
    assert_eq!(values.len(), 3);
    let reads = reads.load(Ordering::SeqCst);
    assert!(reads <= 8, "read {reads} values to return 3");
}

#[test]
fn should_return_a_full_response_when_storage_has_no_memory_for_a_large_group() {
    // Arrange: 32 MiB for all of storage, and values of 30 MB.
    let directory = tempfile::tempdir().unwrap();
    let options = cntryl_midge::OpenOptions::local(directory.path())
        .memory_budget(cntryl_midge::MemoryBudget::Bytes(32 * 1024 * 1024))
        .build()
        .unwrap();
    let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
    let family = engine.create_column_family("cf_1").unwrap();
    let mut actor = KvActor::new(engine.clone());
    let (rows, value_len) = (120, 250 * 1024);
    for index in 0..rows {
        let tx_id = begin_with_scope(&mut actor, scope(1));
        let put = actor.handle(KvMessage::Put {
            tx_id,
            scope: scope(1),
            key: row_key(index),
            value: row_value(index, value_len),
        });
        assert!(matches!(put, KvResponse::PutOk), "{put:?}");
        let commit = actor.handle(KvMessage::Commit {
            tx_id,
            scope: scope(1),
            persistence: fitz_storage::domains::CommitPersistence::Buffered,
        });
        assert!(matches!(commit, KvResponse::CommitOk), "{commit:?}");
        if index % 8 == 7 {
            engine.flush_cf(&family).unwrap();
        }
    }
    // The first group only has missing keys, so the next one is large.
    let missing = rows..rows + 8;
    let keys: Vec<_> = missing.chain(0..rows).collect();

    // Act
    let values = read_rows(&mut actor, 1, &keys);

    // Assert
    let found: Vec<_> = values[8..].iter().flatten().collect();
    let expected: Vec<_> = (0..4).map(|index| row_value(index, value_len)).collect();
    assert!(
        found.iter().copied().eq(&expected),
        "{} values",
        found.len()
    );
}
