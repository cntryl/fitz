//! Stream behavior while Midge rejects writes for temporary memory pressure.
//!
//! Midge reports this pressure as a `WriteStall` before it submits the
//! transaction, so a rejected write never took effect.

use super::super::write_admission::{inject_commit_outcomes, override_admission_budget};
use super::*;
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use fitz_storage::testkit::held_memory::HeldMemory;
use std::time::Duration;

const MEMTABLE_BYTES: usize = 1024 * 1024;
/// One write this large passes Midge's hard limit of twice the flush threshold,
/// so the family stays stalled until a background flush finishes.
const PRESSURE_BYTES: usize = 3 * MEMTABLE_BYTES;

struct PressureEngine {
    engine: Arc<Engine>,
    _directory: tempfile::TempDir,
}

impl PressureEngine {
    fn new(families: u32) -> Self {
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::local(directory.path())
            .with_memtable_size_limit(MEMTABLE_BYTES)
            .with_memtable_flush_threshold(MEMTABLE_BYTES)
            .build()
            .expect("build Midge options");
        let engine = Arc::new(Engine::open(options).expect("open Midge engine"));
        for family in 1..=families {
            let handle = engine
                .create_column_family(&format!("cf_{family}"))
                .expect("create column family");
            assert_eq!(handle.id(), family);
        }
        Self {
            engine,
            _directory: directory,
        }
    }

    /// Commit one large row the way another domain sharing the family would.
    ///
    /// Waiting first shows that earlier pressure was temporary: Midge cleared it
    /// without any help from Stream.
    fn apply_foreign_pressure(&self, family: u32) {
        assert!(self
            .engine
            .wait_for_write_stall_clear(family, Duration::from_secs(10))
            .expect("wait for earlier pressure"));
        let mut txn = self
            .engine
            .begin_tx(family, TransactionMode::ReadWrite)
            .expect("begin foreign write");
        txn.put(b"foreign".to_vec(), vec![7; PRESSURE_BYTES], None)
            .expect("stage foreign row");
        txn.commit(WriteOptions::best_effort())
            .expect("commit foreign row");
    }

    /// Keep family 1 under pressure for as long as the returned scan is open: it
    /// holds the flushed memtable in memory.
    fn apply_lasting_pressure(&self) -> HeldMemory {
        self.apply_foreign_pressure(1);
        let scan = HeldMemory::of_family(&self.engine, 1);
        let family = self
            .engine
            .list_column_families()
            .expect("list column families")
            .into_iter()
            .find(|family| family.id() == 1)
            .expect("family 1 exists");
        self.engine
            .flush_cf(&family)
            .expect("retire the held memtable");
        scan
    }
}

fn memory_rejection() -> cntryl_midge::MidgeError {
    cntryl_midge::MidgeError::from(
        cntryl_midge::WriteStall::new(
            cntryl_midge::WriteStallReason::MemtableMemory,
            "write stalled for CF 1 due to memtable memory pressure".to_string(),
        )
        .with_family(1),
    )
}

fn l0_rejection() -> cntryl_midge::MidgeError {
    cntryl_midge::MidgeError::from(
        cntryl_midge::WriteStall::new(
            cntryl_midge::WriteStallReason::L0Slots,
            "column family 1 has no free L0 slot (15/14)".to_string(),
        )
        .with_family(1),
    )
}

fn store() -> StreamStore {
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    store.ensure_layout_activation_for_family(1).unwrap();
    store
}

fn params<'a>(
    resource: &'a str,
    offset: u64,
    events: &'a [EventPayload],
) -> CommitRecordsParams<'a> {
    CommitRecordsParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource,
        expected_resource_next_offset: offset,
        events,
        ingest_metadata: None,
        mode: StreamWriteMode::Sync,
    }
}

#[test]
fn should_commit_events_through_temporary_memory_pressure() {
    // Arrange
    let fixture = PressureEngine::new(1);
    let store = StreamStore::new(fixture.engine.clone());
    store.ensure_layout_activation_for_family(1).unwrap();
    let events = single_event(b"placed");

    // Act
    let results: Vec<_> = (0..8)
        .map(|order| {
            fixture.apply_foreign_pressure(1);
            store.commit_records(params(&format!("order-{order}"), 0, &events))
        })
        .collect();

    // Assert
    let failures: Vec<_> = results.into_iter().filter_map(Result::err).collect();
    assert!(failures.is_empty(), "rejected commits: {failures:?}");
}

#[test]
fn should_activate_a_family_under_temporary_memory_pressure() {
    // Arrange
    let families = 8;
    let fixture = PressureEngine::new(families);
    let store = StreamStore::new(fixture.engine.clone());

    // Act
    let results: Vec<_> = (1..=families)
        .map(|family| {
            fixture.apply_foreign_pressure(family);
            store.read_global(u64::from(family), 0, 10, None, None)
        })
        .collect();

    // Assert
    let failures: Vec<_> = results.into_iter().filter_map(Result::err).collect();
    assert!(failures.is_empty(), "rejected first reads: {failures:?}");
}

#[test]
fn should_read_after_restart_under_temporary_memory_pressure() {
    // Arrange
    let fixture = PressureEngine::new(1);
    let store = StreamStore::new(fixture.engine.clone());
    store
        .ensure_layout_activation_for_existing_families()
        .expect("startup activates every family");
    fixture.apply_foreign_pressure(1);

    // Act
    let read = store.read_global(1, 0, 10, None, None);

    // Assert
    assert!(read.is_ok(), "ordering recovery was rejected: {read:?}");
}

#[test]
fn should_finish_partial_activation_under_temporary_memory_pressure() {
    // Arrange
    let fixture = PressureEngine::new(1);
    write_layout_marker(&fixture.engine, 1, StreamStorageLayout::default());
    let store = StreamStore::new(fixture.engine.clone());
    fixture.apply_foreign_pressure(1);

    // Act
    let activated = store.inspect_and_activate_layout_for_family(1);

    // Assert
    assert_eq!(activated, Ok(()));
}

#[test]
fn should_stop_drop_at_its_deadline_when_a_cold_family_stays_under_pressure() {
    // Arrange
    let fixture = PressureEngine::new(1);
    let _reader = fixture.apply_lasting_pressure();
    let store = StreamStore::new(fixture.engine.clone());
    let scope = crate::domain::StreamDropScope::parse(
        fitz_core::runtime::routing::RouteFamily::new(1),
        "stream://north/*",
    )
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_millis(50);

    // Act
    let dropped = store.drop_scope_with_deadline(&scope, StreamWriteMode::Sync, Some(deadline));

    // Assert
    let error = dropped.expect_err("storage never admits the DROP");
    assert!(error.contains("DROP storage admission deadline"), "{error}");
}

#[test]
fn should_retry_commit_rejected_for_memory_before_wal() {
    // Arrange
    let store = store();
    let events = single_event(b"placed");
    let _outcomes = inject_commit_outcomes([Some(memory_rejection())]);

    // Act
    let committed = store.commit_records(params("order-1", 0, &events));

    // Assert
    assert_eq!(
        committed.map(|response| response.first_global_offset),
        Ok(0)
    );
}

#[test]
fn should_read_global_events_when_the_watermark_write_was_rejected_for_memory() {
    // Arrange
    let store = store();
    let events = single_event(b"placed");
    // A buffered commit writes its global reservation, its events and then the
    // watermark separately. Only the watermark meets pressure, once from the
    // commit and once from the read that retries it.
    let _outcomes = inject_commit_outcomes([
        None,
        None,
        Some(memory_rejection()),
        Some(memory_rejection()),
    ]);
    store
        .commit_records(CommitRecordsParams {
            mode: StreamWriteMode::Buffered,
            ..params("order-1", 0, &events)
        })
        .expect("the event commit itself is accepted");

    // Act
    let read = store.read_global(1, 0, 10, None, None);

    // Assert
    let (records, _) = read.expect("a global read must survive temporary pressure");
    assert_eq!(event_records(records).len(), 1);
}

#[test]
fn should_stop_group_retry_at_the_original_admission_deadline() {
    // Arrange
    let store = store();
    let events = single_event(b"placed");
    let items: Vec<_> = ["order-1", "order-2"]
        .into_iter()
        .map(|resource| GroupCommitItem {
            params: params(resource, 0, &events),
            trace_contexts: &[],
            drop_fence: store
                .resource_drop_fence(1, "north", "orders", resource)
                .unwrap(),
        })
        .collect();
    // Every rejection sleeps for at least 1 ms, so these outlast the budget.
    let _budget = override_admission_budget(Duration::from_millis(25));
    let _outcomes = inject_commit_outcomes((0..200).map(|_| Some(l0_rejection())));

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    assert!(
        results.iter().all(|result| result
            .as_ref()
            .is_err_and(|error| error.contains("admission remained stalled"))),
        "group retried past its budget"
    );
}

#[test]
fn should_name_the_route_family_that_stays_under_pressure() {
    // Arrange
    let store = store();
    let events = single_event(b"placed");
    let _budget = override_admission_budget(Duration::ZERO);
    let _outcomes = inject_commit_outcomes([Some(memory_rejection())]);

    // Act
    let committed = store.commit_records(params("order-1", 0, &events));

    // Assert
    let error = committed.expect_err("storage never admits the commit");
    assert!(error.ends_with("in route family 1"), "{error}");
}
