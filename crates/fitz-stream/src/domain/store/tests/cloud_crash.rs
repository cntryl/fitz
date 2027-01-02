//! A broker on cloud storage that is lost together with its disk. What was not
//! uploaded yet is gone.

use super::single_event_sync::{persisted_global_watermark, reserve_for_next_sync_event};
use super::*;
use cntryl_midge::__internal::simulation::{
    Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{CloudWritePolicy, Engine, OpenOptions};
use fitz_storage::domains::WritePolicy;
use std::time::Duration;

/// Long enough that nothing is uploaded in the background during a test.
const NEVER: Duration = Duration::from_hours(1);

pub(super) struct CloudBroker {
    _cache: tempfile::TempDir,
    bucket: SimulatedObjectStore,
    clock: SimulatedClock,
    /// How long a buffered write can wait for its upload.
    upload_delay: Duration,
    pub(super) engine: Arc<Engine>,
    pub(super) store: StreamStore,
}

impl CloudBroker {
    pub(super) fn new(upload_delay: Duration) -> Self {
        let bucket = SimulatedObjectStore::versioned(Schedule::Eager);
        Self::open(bucket, SimulatedClock::new(), upload_delay)
    }

    fn open(bucket: SimulatedObjectStore, clock: SimulatedClock, upload_delay: Duration) -> Self {
        let cache = tempfile::tempdir().unwrap();
        let options = OpenOptions::cloud_simulated(cache.path(), "stream", "crash")
            .object_store_for_testing(Arc::new(bucket.process()))
            .background_compaction_for_testing(false)
            .lease_clock_for_testing(Arc::new(clock.clone()))
            .cloud_write_policy_for_testing(CloudWritePolicy {
                wal_seal_max_flush_delay: upload_delay,
                ..CloudWritePolicy::default()
            })
            .build()
            .unwrap();
        let engine = Arc::new(Engine::open(options).unwrap());
        if engine.get_column_family("tenant_default").is_none() {
            engine.create_column_family("tenant_default").unwrap();
        }
        let store = Self::open_store(&engine);
        Self {
            _cache: cache,
            bucket,
            clock,
            upload_delay,
            engine,
            store,
        }
    }

    pub(super) fn open_store(engine: &Arc<Engine>) -> StreamStore {
        StreamStore::new(engine.clone())
            .with_write_policies(WritePolicy::CloudStrict, WritePolicy::CloudBuffered)
    }

    /// The broker that takes over on another machine, with what the bucket
    /// holds now.
    pub(super) fn replace(&self) -> Self {
        let bucket = SimulatedObjectStore::from_image(Schedule::Eager, &self.bucket.image());
        let clock = self.clock.fork();
        clock.advance(Duration::from_mins(10));
        Self::open(bucket, clock, self.upload_delay)
    }

    fn log_uploads(&self) -> usize {
        let trace = self.bucket.trace();
        trace
            .iter()
            .filter(|(id, _)| id.operation == Operation::Put && id.key.starts_with("wal/"))
            .count()
    }
}

fn commit(
    store: &StreamStore,
    resource: &str,
    offset: u64,
    body: &'static [u8],
    mode: StreamWriteMode,
) -> CommitResponse {
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "north",
            area: "orders",
            resource,
            expected_resource_next_offset: offset,
            events: &single_event(body),
            ingest_metadata: None,
            mode,
        })
        .expect("commit")
}

/// The global, area and realm checkpoint rows.
fn checkpoints(store: &StreamStore) -> (u64, Option<u64>, Option<u64>) {
    (
        persisted_global_watermark(store),
        store
            .get_persisted_area_watermark(1, "north", "orders")
            .unwrap(),
        store.get_persisted_realm_watermark(1, "north").unwrap(),
    )
}

/// The bodies that a global, an area and a realm READ return.
fn bodies(store: &StreamStore) -> [Vec<Bytes>; 3] {
    [
        store.read_global(1, 0, 10, None, None),
        store.read_area(1, "north", "orders", 0, 10, None),
        store.read_realm(1, "north", 0, 10, None),
    ]
    .map(|page| {
        let records = event_records(page.unwrap().0);
        records.into_iter().map(|record| record.body).collect()
    })
}

#[test]
fn should_read_every_synced_event_after_losing_all_checkpoints_in_cloud_mode() {
    // Arrange
    let broker = CloudBroker::new(NEVER);
    let store = &broker.store;
    commit(store, "order-1", 0, b"first", StreamWriteMode::Sync);
    // A COMMIT with a range of its own writes its global checkpoint separately.
    reserve_for_next_sync_event(store, "order-1", 1);
    let second = commit(store, "order-1", 1, b"second", StreamWriteMode::Sync);
    store.set_watermark(1, "north", "orders", 1).unwrap();
    store.set_realm_watermark(1, "north", 1).unwrap();
    let before = checkpoints(store);

    // Act
    let replacement = broker.replace();
    let lost = persisted_global_watermark(&replacement.store);
    let after = bodies(&replacement.store);
    let next = commit(
        &replacement.store,
        "order-2",
        0,
        b"next",
        StreamWriteMode::Sync,
    );

    // Assert
    assert_eq!(before, (2, Some(1), Some(1)));
    assert_eq!(lost, 1, "the checkpoint was uploaded");
    assert_eq!(after, [["first", "second"]; 3]);
    assert_eq!(
        (
            next.first_global_offset,
            next.first_area_offset,
            next.first_realm_offset
        ),
        (
            second.last_global_offset + 1,
            second.last_area_offset + 1,
            second.last_realm_offset + 1
        )
    );
}

#[test]
fn should_not_reuse_global_offsets_of_buffered_events_lost_with_a_cloud_broker() {
    // Arrange
    let broker = CloudBroker::new(NEVER);
    for offset in 0..3 {
        commit(
            &broker.store,
            "order-1",
            offset,
            b"lost",
            StreamWriteMode::Buffered,
        );
    }
    let position = broker.store.get_global_watermark(1).unwrap();

    // Act
    let replacement = broker.replace();
    let kept = bodies(&replacement.store);
    let next = commit(
        &replacement.store,
        "order-1",
        0,
        b"next",
        StreamWriteMode::Buffered,
    );
    let page = replacement.store.read_global(1, position, 10, None, None);

    // Assert
    assert_eq!(position, 3);
    assert_eq!(kept, [[""; 0]; 3]);
    assert!(next.first_global_offset >= position, "{next:?}");
    assert_eq!(event_records(page.unwrap().0)[0].body, "next");
}

#[test]
fn should_not_wait_for_an_upload_in_buffered_commits_below_the_ceiling() {
    // Arrange
    let broker = CloudBroker::new(NEVER);
    let store = &broker.store;
    commit(store, "order-1", 0, b"raise", StreamWriteMode::Buffered);
    let before = broker.log_uploads();

    // Act
    for offset in 1..=10 {
        commit(
            store,
            "order-1",
            offset,
            b"placed",
            StreamWriteMode::Buffered,
        );
        store.set_watermark(1, "north", "orders", offset).unwrap();
        store.set_realm_watermark(1, "north", offset).unwrap();
    }

    // Assert
    assert_eq!(broker.log_uploads() - before, 0);
    assert_eq!(checkpoints(store), (11, Some(10), Some(10)));
}
