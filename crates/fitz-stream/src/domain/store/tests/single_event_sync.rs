use super::super::write_admission::inject_commit_hook;
use super::super::{encode_global_watermark_key, WatermarkValue};
use super::*;
use cntryl_midge::__internal::simulation::{CrashDevice, SimulatedClock};
use cntryl_midge::{Engine, OpenOptions};
use std::time::Duration;

pub(super) struct CrashStore {
    path: Arc<tempfile::TempDir>,
    pub(super) device: CrashDevice,
    clock: SimulatedClock,
    pub(super) engine: Arc<Engine>,
    pub(super) store: StreamStore,
}

impl CrashStore {
    pub(super) fn new() -> Self {
        let path = Arc::new(tempfile::tempdir().unwrap());
        let device = CrashDevice::new();
        let clock = SimulatedClock::new();
        let engine = Self::open(&path, &device, &clock);
        assert_eq!(
            engine.create_column_family("tenant_default").unwrap().id(),
            1
        );
        let store = StreamStore::new(engine.clone());
        store.ensure_layout_activation_for_family(1).unwrap();
        Self {
            path,
            device,
            clock,
            engine,
            store,
        }
    }

    fn open(path: &tempfile::TempDir, device: &CrashDevice, clock: &SimulatedClock) -> Arc<Engine> {
        let options = OpenOptions::local(path.path())
            .background_compaction_for_testing(false)
            .lease_ttl(Duration::from_secs(1))
            .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
            .lease_clock_for_testing(Arc::new(clock.clone()))
            .filesystem_for_testing(Arc::new(device.fs()))
            .build()
            .unwrap();
        Arc::new(Engine::open(options).unwrap())
    }

    pub(super) fn recover(&self, image: &CrashDevice) -> StreamStore {
        image.process_crash();
        image.power_loss_with(|_| 0);
        self.restart(image.clone()).store
    }

    /// The broker that starts from `device` after this one is gone.
    pub(super) fn restart(&self, device: CrashDevice) -> Self {
        let clock = self.clock.fork();
        clock.advance(Duration::from_secs(3));
        let engine = Self::open(&self.path, &device, &clock);
        Self {
            path: self.path.clone(),
            store: StreamStore::new(engine.clone()),
            device,
            clock,
            engine,
        }
    }
}

fn write(store: &StreamStore, offset: u64, body: &'static [u8]) -> Result<CommitResponse, String> {
    store.commit_records(CommitRecordsParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource: "order-1",
        expected_resource_next_offset: offset,
        events: &single_event_with_discriminator(body, "placed"),
        ingest_metadata: None,
        mode: StreamWriteMode::Sync,
    })
}

pub(super) fn posted(store: &StreamStore, from_offset: u64) -> Vec<(u64, Bytes)> {
    let (rows, _) = store
        .read_global_posting(
            &ReadGlobalPostingParams {
                family: 1,
                from_offset,
                limit: 10,
                max_bytes: None,
                area: Some("orders"),
                resource: Some("order-1"),
            },
            None,
        )
        .unwrap();
    event_records(rows)
        .into_iter()
        .map(|r| (r.global_offset.unwrap(), r.body))
        .collect()
}

pub(super) fn persisted_global_watermark(store: &StreamStore) -> u64 {
    let tx = store
        .db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadOnly)
        .unwrap();
    tx.get(&encode_global_watermark_key())
        .unwrap()
        .map_or(0, |row| WatermarkValue::decode(&row).unwrap().watermark)
}

pub(super) fn reserve_for_next_sync_event(store: &StreamStore, resource: &str, offset: u64) {
    store.ensure_layout_activation_for_family(1).unwrap();
    let reservation = store.reserve_global_range(1, 1).unwrap();
    store.pending_global_reservations.lock().insert(
        (
            1,
            "north".to_string(),
            "orders".to_string(),
            resource.to_string(),
        ),
        PendingGlobalReservation {
            resource_offset: offset,
            event_count: 1,
            reservation,
        },
    );
}

#[test]
fn should_acknowledge_one_uncontended_event_with_one_strict_wal_receipt() {
    // Arrange
    let fixture = CrashStore::new();
    let before = strict_receipts(&fixture);

    // Act
    write(&fixture.store, 0, b"placed").unwrap();

    // Assert
    assert_eq!(strict_receipts(&fixture) - before, 1);
}

/// Counts strict receipts independently of Midge background flush scheduling.
fn strict_receipts(fixture: &CrashStore) -> u64 {
    fixture
        .engine
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .wal_sync_phases
        .receipt_delivery_count
}

#[test]
fn should_wait_for_the_disk_only_once_for_many_buffered_commits() {
    // Arrange
    let fixture = CrashStore::new();
    fixture
        .store
        .ensure_layout_activation_for_family(1)
        .unwrap();
    let before = strict_receipts(&fixture);

    // Act
    for offset in 0..20 {
        write_buffered(&fixture.store, "order-1", offset, &single_event(b"placed")).unwrap();
    }

    // Assert
    assert_eq!(strict_receipts(&fixture) - before, 1);
}

#[test]
fn should_leave_no_allocation_on_power_loss_before_the_event_commit() {
    // Arrange
    let fixture = CrashStore::new();
    let image = Arc::new(Mutex::new(None));
    let captured = image.clone();
    let device = fixture.device.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        *captured.lock() = Some(device.fork());
        txn.commit(options).map(drop)
    }));

    // Act
    write(&fixture.store, 0, b"lost").unwrap();
    let recovered = fixture.recover(&image.lock().take().unwrap());

    // Assert
    assert_eq!(persisted_global_watermark(&recovered), 0);
    assert_eq!(posted(&recovered, 0), []);
    assert_eq!(
        write(&recovered, 0, b"replacement")
            .unwrap()
            .first_global_offset,
        0
    );
}

#[test]
fn should_recover_the_synced_event_checkpoint_after_power_loss_before_the_reply() {
    // Arrange
    let fixture = CrashStore::new();
    let image = Arc::new(Mutex::new(None));
    let captured = image.clone();
    let device = fixture.device.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        assert_eq!(
            durability(options),
            durability(cntryl_midge::WriteOptions::strict())
        );
        txn.commit(options)?;
        *captured.lock() = Some(device.fork());
        Ok(())
    }));

    // Act
    write(&fixture.store, 0, b"placed").unwrap();
    let recovered = fixture.recover(&image.lock().take().unwrap());

    // Assert
    assert_eq!(persisted_global_watermark(&recovered), 1);
    assert_eq!(posted(&recovered, 0), [(0, Bytes::from_static(b"placed"))]);
    assert!(write(&recovered, 0, b"duplicate").is_err());
}

#[test]
fn should_resume_from_a_saved_cursor_after_losing_an_acknowledged_event_checkpoint() {
    // Arrange
    let fixture = CrashStore::new();
    write(&fixture.store, 0, b"first").unwrap();
    let saved = fixture.store.get_global_watermark(1).unwrap();
    reserve_for_next_sync_event(&fixture.store, "order-1", 1);
    StreamStore::fail_next_global_watermark_persist_for_tests();

    // Act
    write(&fixture.store, 1, b"second").unwrap();
    let recovered = fixture.recover(&fixture.device.fork());

    // Assert
    assert_eq!(saved, 1);
    assert_eq!(persisted_global_watermark(&recovered), saved);
    assert_eq!(
        posted(&recovered, saved),
        [(1, Bytes::from_static(b"second"))]
    );
    assert_eq!(recovered.get_global_watermark(1).unwrap(), 2);
}

#[test]
fn should_keep_the_acknowledged_event_after_power_loss_with_a_buffered_checkpoint() {
    // Arrange
    let fixture = CrashStore::new();
    reserve_for_next_sync_event(&fixture.store, "order-1", 0);
    write(&fixture.store, 0, b"placed").unwrap();

    // Act
    let recovered = fixture.recover(&fixture.device.fork());

    // Assert
    assert_eq!(posted(&recovered, 0), [(0, Bytes::from_static(b"placed"))]);
    assert_eq!(
        write(&recovered, 1, b"next").unwrap().first_global_offset,
        1
    );
}

#[test]
fn should_preserve_a_skipped_tail_across_power_loss_without_a_later_event() {
    // Arrange
    let fixture = CrashStore::new();
    let grant = fixture.store.reserve_global_range(1, 2).unwrap();
    fixture
        .store
        .resolve_global_range(1, grant.first_offset, 2)
        .unwrap();
    let cursor = fixture.store.get_global_watermark(1).unwrap();

    // Act
    let recovered = fixture.recover(&fixture.device.fork());
    let next = write(&recovered, 0, b"first").unwrap();

    // Assert
    assert_eq!(cursor, 2);
    assert_eq!(next.first_global_offset, cursor);
    assert_eq!(
        posted(&recovered, cursor),
        [(2, Bytes::from_static(b"first"))]
    );
}

#[test]
fn should_yield_a_tentative_offset_to_a_concurrent_durable_grant() {
    // Arrange
    let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
    store.ensure_layout_activation_for_family(1).unwrap();
    let concurrent = store.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        assert_eq!(
            concurrent.reserve_global_range(1, 1).unwrap().first_offset,
            0
        );
        txn.commit(options).map(drop)
    }));

    // Act
    let committed = write(&store, 0, b"placed").unwrap();
    let held = store.get_global_watermark(1).unwrap();
    store.resolve_global_range(1, 0, 1).unwrap();

    // Assert
    assert_eq!(committed.first_global_offset, 1);
    assert_eq!(held, 0);
    assert_eq!(posted(&store, 0), [(1, Bytes::from_static(b"placed"))]);
}

#[test]
fn should_fence_a_tentative_first_event_when_its_empty_resource_is_dropped() {
    // Arrange
    let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
    store.ensure_layout_activation_for_family(1).unwrap();
    let concurrent = store.clone();
    let scope = crate::domain::StreamDropScope::parse(
        fitz_core::runtime::routing::RouteFamily::new(1),
        "stream://north/orders/order-1",
    )
    .unwrap();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        concurrent
            .drop_scope(&scope, StreamWriteMode::Sync)
            .unwrap();
        txn.commit(options).map(drop)
    }));

    // Act
    let stale = write(&store, 0, b"before drop");

    // Assert
    assert_eq!(stale.unwrap_err(), "ERR_STREAM_DROPPED");
    assert_eq!(posted(&store, 0), []);
    assert_eq!(
        write(&store, 0, b"recreated")
            .unwrap()
            .first_resource_offset,
        0
    );
}

#[test]
fn should_use_buffered_durability_for_a_local_contiguous_checkpoint() {
    // Arrange
    let fixture = CrashStore::new();
    let grant = fixture.store.reserve_global_range(1, 1).unwrap();
    let observed = std::rc::Rc::new(std::cell::Cell::new(None));
    let captured = observed.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        captured.set(Some(durability(options)));
        txn.commit(options).map(drop)
    }));

    // Act
    fixture
        .store
        .resolve_global_range(1, grant.first_offset, 1)
        .unwrap();

    // Assert
    assert_eq!(
        observed.get(),
        Some(durability(cntryl_midge::WriteOptions::buffered()))
    );
    assert_eq!(fixture.store.get_global_watermark(1).unwrap(), 1);
}

#[test]
fn should_fence_a_recreated_empty_stream_on_a_second_drop_during_commit() {
    // Arrange
    let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
    let scope = crate::domain::StreamDropScope::parse(
        fitz_core::runtime::routing::RouteFamily::new(1),
        "stream://north/orders/order-1",
    )
    .unwrap();
    store.drop_scope(&scope, StreamWriteMode::Sync).unwrap();
    let concurrent = store.clone();
    let event_hook = std::rc::Rc::new(std::cell::Cell::new(None));
    let next = event_hook.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        let key = encode_resource_meta_key("north", "orders", "order-1");
        let drop_before_event = move |event: cntryl_midge::Transaction, options| {
            concurrent
                .drop_scope(&scope, StreamWriteMode::Sync)
                .unwrap();
            event.commit(options).map(drop)
        };
        if txn.get(&key)?.is_some() {
            drop_before_event(txn, options).map(drop)
        } else {
            // Allow a separate grant to release its coordinator before interleaving DROP.
            txn.commit(options)?;
            next.set(Some(inject_commit_hook(Box::new(drop_before_event))));
            Ok(())
        }
    }));

    // Act
    let commit = write(&store, 0, b"before second drop");

    // Assert
    assert_eq!(commit.unwrap_err(), "ERR_STREAM_DROPPED");
    assert_eq!(posted(&store, 0), []);
}

fn write_buffered(
    store: &StreamStore,
    resource: &str,
    offset: u64,
    events: &[EventPayload],
) -> Result<CommitResponse, String> {
    store.commit_records(CommitRecordsParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource,
        expected_resource_next_offset: offset,
        events,
        ingest_metadata: None,
        mode: StreamWriteMode::Buffered,
    })
}

#[test]
fn should_show_new_events_to_a_global_reader_after_losing_the_buffered_ones_it_had_read() {
    // Arrange
    let fixture = CrashStore::new();
    write_buffered(&fixture.store, "order-1", 0, &single_event(b"lost")).unwrap();
    let position = fixture.store.get_global_watermark(1).unwrap();

    // Act
    let recovered = fixture.recover(&fixture.device.fork());
    let next = write_buffered(&recovered, "order-1", 0, &single_event(b"new")).unwrap();

    // Assert
    assert_eq!(position, 1);
    assert_eq!(
        posted(&recovered, position),
        [(next.first_global_offset, Bytes::from_static(b"new"))]
    );
}

#[test]
fn should_not_reuse_global_offsets_of_lost_events_beyond_the_first_reserved_block() {
    // Arrange
    let fixture = CrashStore::new();
    let batch = vec![single_event(b"lost").remove(0); 1_500];
    for commit in 0..4 {
        write_buffered(&fixture.store, "lost", commit * 1_500, &batch).unwrap();
    }
    let position = fixture.store.get_global_watermark(1).unwrap();

    // Act
    let recovered = fixture.recover(&fixture.device.fork());
    let next = write_buffered(&recovered, "order-1", 0, &single_event(b"new")).unwrap();

    // Assert
    assert_eq!(position, 6_000);
    assert!(
        next.first_global_offset >= position,
        "{}",
        next.first_global_offset
    );
}
