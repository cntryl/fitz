use super::super::write_admission::inject_commit_hook;
use super::single_event_sync::{posted, CrashStore};
use super::*;

const BATCH: [&[u8]; 3] = [b"placed", b"paid", b"shipped"];

fn batch(bodies: &[&'static [u8]]) -> Vec<EventPayload> {
    bodies
        .iter()
        .map(|body| EventPayload {
            body: Bytes::from_static(body),
            metadata: None,
            discriminator: Some(StreamDiscriminator::from("order")),
        })
        .collect()
}

fn write_batch(
    store: &StreamStore,
    offset: u64,
    bodies: &[&'static [u8]],
) -> Result<CommitResponse, String> {
    store.commit_records(CommitRecordsParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource: "order-1",
        expected_resource_next_offset: offset,
        events: &batch(bodies),
        ingest_metadata: None,
        mode: StreamWriteMode::Sync,
    })
}

fn strict_receipts(fixture: &CrashStore) -> u64 {
    fixture
        .engine
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .wal_sync_phases
        .receipt_delivery_count
}

fn bodies(offsets: std::ops::Range<u64>, bodies: &[&'static [u8]]) -> Vec<(u64, Bytes)> {
    offsets
        .zip(bodies.iter().map(|body| Bytes::from_static(body)))
        .collect()
}

#[test]
fn should_acknowledge_one_uncontended_batch_with_one_strict_wal_receipt() {
    // Arrange
    let fixture = CrashStore::new();
    let before = strict_receipts(&fixture);

    // Act
    write_batch(&fixture.store, 0, &BATCH).unwrap();

    // Assert
    assert_eq!(strict_receipts(&fixture) - before, 1);
}

#[test]
fn should_leave_no_allocation_on_power_loss_before_the_batch_commit() {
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
    write_batch(&fixture.store, 0, &BATCH).unwrap();
    let recovered = fixture.recover(&image.lock().take().unwrap());

    // Assert
    assert_eq!(posted(&recovered, 0), []);
    assert_eq!(
        write_batch(&recovered, 0, &BATCH)
            .unwrap()
            .first_global_offset,
        0
    );
}

#[test]
fn should_replay_the_synced_batch_after_power_loss_before_the_reply() {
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
    write_batch(&fixture.store, 0, &BATCH).unwrap();
    let recovered = fixture.recover(&image.lock().take().unwrap());

    // Assert
    assert_eq!(posted(&recovered, 0), bodies(0..3, &BATCH));
    assert_eq!(recovered.get_global_watermark(1).unwrap(), 3);
    assert!(write_batch(&recovered, 0, &BATCH).is_err());
}

#[test]
fn should_write_a_batch_across_a_global_page_boundary_in_one_strict_wal_receipt() {
    // Arrange
    let fixture = CrashStore::new();
    let head = GLOBAL_PAGE_RECORD_LIMIT - 2;
    let skipped = fixture
        .store
        .reserve_global_range(1, usize::try_from(head).unwrap())
        .unwrap();
    fixture
        .store
        .resolve_global_range(1, skipped.first_offset, head)
        .unwrap();
    let crossing: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
    let before = strict_receipts(&fixture);

    // Act
    let committed = write_batch(&fixture.store, 0, &crossing).unwrap();

    // Assert
    assert_eq!(strict_receipts(&fixture) - before, 1);
    assert_eq!(committed.first_global_offset, head);
    assert_eq!(
        posted(&fixture.store, head),
        bodies(head..head + 4, &crossing)
    );
    assert_eq!(fixture.store.get_global_watermark(1).unwrap(), head + 4);
}

#[test]
fn should_yield_a_tentative_batch_range_to_a_concurrent_durable_grant() {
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
    let committed = write_batch(&store, 0, &BATCH).unwrap();
    let held = store.get_global_watermark(1).unwrap();
    store.resolve_global_range(1, 0, 1).unwrap();

    // Assert
    assert_eq!(committed.first_global_offset, 1);
    assert_eq!(held, 0);
    assert_eq!(posted(&store, 0), bodies(1..4, &BATCH));
}

#[test]
fn should_fence_a_tentative_first_batch_when_its_empty_resource_is_dropped() {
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
    let stale = write_batch(&store, 0, &BATCH);

    // Assert
    assert_eq!(stale.unwrap_err(), "ERR_STREAM_DROPPED");
    assert_eq!(posted(&store, 0), []);
    assert_eq!(
        write_batch(&store, 0, &BATCH)
            .unwrap()
            .first_resource_offset,
        0
    );
}

#[test]
fn should_fence_a_recreated_empty_stream_on_a_second_drop_during_a_batch_commit() {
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
    let commit = write_batch(&store, 0, &BATCH);

    // Assert
    assert_eq!(commit.unwrap_err(), "ERR_STREAM_DROPPED");
    assert_eq!(posted(&store, 0), []);
}
