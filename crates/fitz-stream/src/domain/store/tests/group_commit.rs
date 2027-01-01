use super::super::write_admission::inject_commit_hook;
use super::single_event_sync::{persisted_global_watermark, CrashStore};
use super::*;

const RESOURCES: [&str; 3] = ["order-1", "order-2", "order-3"];

fn event(body: &'static [u8]) -> Vec<EventPayload> {
    single_event_with_discriminator(body, "placed")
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

fn group<'a>(
    store: &StreamStore,
    members: &[(&'a str, u64, &'a [EventPayload])],
) -> Vec<GroupCommitItem<'a>> {
    members
        .iter()
        .map(|&(resource, offset, events)| GroupCommitItem {
            params: params(resource, offset, events),
            trace_contexts: &[],
            drop_fence: store
                .resource_drop_fence(1, "north", "orders", resource)
                .unwrap(),
        })
        .collect()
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

fn area_bodies(store: &StreamStore) -> Vec<(Option<u64>, Bytes)> {
    let (rows, _) = store.read_area(1, "north", "orders", 0, 10, None).unwrap();
    event_records(rows)
        .into_iter()
        .map(|r| (r.area_offset, r.body))
        .collect()
}

fn store() -> StreamStore {
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    store.ensure_layout_activation_for_family(1).unwrap();
    store
}

#[test]
fn should_commit_a_group_of_resources_in_one_strict_wal_receipt() {
    // Arrange
    let fixture = CrashStore::new();
    let events = [event(b"a"), event(b"b"), event(b"c")];
    let items = group(
        &fixture.store,
        &[
            (RESOURCES[0], 0, &events[0]),
            (RESOURCES[1], 0, &events[1]),
            (RESOURCES[2], 0, &events[2]),
        ],
    );
    let before = strict_receipts(&fixture);

    // Act
    let results = fixture.store.commit_records_group(&items);

    // Assert
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(strict_receipts(&fixture) - before, 1);
}

#[test]
fn should_assign_contiguous_scope_offsets_in_member_order() {
    // Arrange
    let store = store();
    let events = [event(b"a"), event(b"b"), event(b"c")];
    let items = group(
        &store,
        &[
            (RESOURCES[0], 0, &events[0]),
            (RESOURCES[1], 0, &events[1]),
            (RESOURCES[2], 0, &events[2]),
        ],
    );

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    let offsets: Vec<(u64, u64, u64)> = results
        .iter()
        .map(|result| {
            let response = result.as_ref().unwrap();
            (
                response.first_area_offset,
                response.first_realm_offset,
                response.first_global_offset,
            )
        })
        .collect();
    assert_eq!(offsets, [(0, 0, 0), (1, 1, 1), (2, 2, 2)]);
    assert_eq!(
        area_bodies(&store),
        [
            (Some(0), Bytes::from_static(b"a")),
            (Some(1), Bytes::from_static(b"b")),
            (Some(2), Bytes::from_static(b"c")),
        ]
    );
}

#[test]
fn should_advance_every_scope_watermark_through_a_group() {
    // Arrange
    let store = store();
    let events = [event(b"a"), event(b"b")];
    let items = group(
        &store,
        &[(RESOURCES[0], 0, &events[0]), (RESOURCES[1], 0, &events[1])],
    );

    // Act
    store.commit_records_group(&items);

    // Assert
    assert_eq!(store.get_global_watermark(1).unwrap(), 2);
    assert_eq!(store.get_watermark(1, "north", "orders").unwrap(), 1);
    assert_eq!(store.get_realm_watermark(1, "north").unwrap(), 1);
}

#[test]
fn should_commit_the_rest_of_a_group_when_one_member_has_a_concurrency_conflict() {
    // Arrange
    let store = store();
    let events = [event(b"a"), event(b"stale"), event(b"c")];
    let alone = store.commit_records(params(RESOURCES[1], 7, &events[1]));
    let items = group(
        &store,
        &[
            (RESOURCES[0], 0, &events[0]),
            (RESOURCES[1], 7, &events[1]),
            (RESOURCES[2], 0, &events[2]),
        ],
    );

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    assert_eq!(
        results[1].as_ref().unwrap_err(),
        alone.as_ref().unwrap_err()
    );
    assert_eq!(results[0].as_ref().unwrap().first_global_offset, 0);
    assert_eq!(results[2].as_ref().unwrap().first_global_offset, 1);
    assert_eq!(store.get_global_watermark(1).unwrap(), 2);
}

#[test]
fn should_isolate_a_dropped_resource_from_the_rest_of_its_group() {
    // Arrange
    let store = store();
    let events = [event(b"a"), event(b"dropped"), event(b"c")];
    let items = group(
        &store,
        &[
            (RESOURCES[0], 0, &events[0]),
            (RESOURCES[1], 0, &events[1]),
            (RESOURCES[2], 0, &events[2]),
        ],
    );
    let scope = crate::domain::StreamDropScope::parse(
        fitz_core::runtime::routing::RouteFamily::new(1),
        "stream://north/orders/order-2",
    )
    .unwrap();
    store.drop_scope(&scope, StreamWriteMode::Sync).unwrap();

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    assert_eq!(results[1].as_ref().unwrap_err(), "ERR_STREAM_DROPPED");
    assert!(results[0].is_ok());
    assert!(results[2].is_ok());
    let bodies: Vec<Bytes> = area_bodies(&store).into_iter().map(|row| row.1).collect();
    assert_eq!(bodies, [Bytes::from_static(b"a"), Bytes::from_static(b"c")]);
}

#[test]
fn should_give_every_member_its_single_commit_outcome_when_the_group_transaction_conflicts() {
    // Arrange
    let store = store();
    let events = [event(b"a"), event(b"b")];
    let items = group(
        &store,
        &[(RESOURCES[0], 0, &events[0]), (RESOURCES[1], 0, &events[1])],
    );
    store.conflict_next_promotion_frontier_commit_for_tests();

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    assert_eq!(results[0].as_ref().unwrap().first_global_offset, 0);
    assert_eq!(results[1].as_ref().unwrap().first_global_offset, 1);
    assert_eq!(store.get_global_watermark(1).unwrap(), 2);
    assert_eq!(area_bodies(&store).len(), 2);
}

#[test]
fn should_hold_group_visibility_behind_a_concurrent_durable_grant() {
    // Arrange
    let store = Arc::new(store());
    let events = [event(b"a"), event(b"b")];
    let items = group(
        &store,
        &[(RESOURCES[0], 0, &events[0]), (RESOURCES[1], 0, &events[1])],
    );
    let concurrent = store.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        assert_eq!(
            concurrent.reserve_global_range(1, 1).unwrap().first_offset,
            0
        );
        txn.commit(options).map(drop)
    }));

    // Act
    let results = store.commit_records_group(&items);
    let held = persisted_global_watermark(&store);
    let (before, _) = store.read_global(1, 0, 10, None, None).unwrap();
    store.resolve_global_range(1, 0, 1).unwrap();
    let (after, _) = store.read_global(1, 0, 10, None, None).unwrap();

    // Assert
    assert_eq!(results[0].as_ref().unwrap().first_global_offset, 1);
    assert_eq!(results[1].as_ref().unwrap().first_global_offset, 2);
    assert_eq!(held, 0);
    assert!(event_records(before).is_empty());
    let visible: Vec<_> = event_records(after)
        .into_iter()
        .map(|row| (row.global_offset, row.body))
        .collect();
    assert_eq!(
        visible,
        [
            (Some(1), Bytes::from_static(b"a")),
            (Some(2), Bytes::from_static(b"b")),
        ]
    );
}

#[test]
fn should_recover_global_order_after_an_unknown_group_outcome() {
    // Arrange
    let store = store();
    let events = [event(b"a"), event(b"b"), event(b"next")];
    let items = group(
        &store,
        &[(RESOURCES[0], 0, &events[0]), (RESOURCES[1], 0, &events[1])],
    );
    let _hook = inject_commit_hook(Box::new(|txn, options| {
        txn.commit(options)?;
        Err(cntryl_midge::MidgeError::OutcomeUnknown(
            "committed; response lost".to_string(),
        ))
    }));

    // Act
    let results = store.commit_records_group(&items);
    let next = store.commit_records(params(RESOURCES[2], 0, &events[2]));

    // Assert
    assert!(results.iter().all(Result::is_err));
    assert_eq!(next.unwrap().first_global_offset, 2);
    assert_eq!(store.get_global_watermark(1).unwrap(), 3);
}

#[test]
fn should_leave_no_allocation_on_power_loss_before_the_group_commit() {
    // Arrange
    let fixture = CrashStore::new();
    let events = [event(b"a"), event(b"b")];
    let items = group(
        &fixture.store,
        &[(RESOURCES[0], 0, &events[0]), (RESOURCES[1], 0, &events[1])],
    );
    let image = Arc::new(Mutex::new(None));
    let captured = image.clone();
    let device = fixture.device.clone();
    let _hook = inject_commit_hook(Box::new(move |txn, options| {
        *captured.lock() = Some(device.fork());
        txn.commit(options).map(drop)
    }));

    // Act
    fixture.store.commit_records_group(&items);
    let recovered = fixture.recover(&image.lock().take().unwrap());

    // Assert
    assert_eq!(persisted_global_watermark(&recovered), 0);
    assert_eq!(area_bodies(&recovered), []);
    assert_eq!(recovered.get_global_watermark(1).unwrap(), 0);
}

#[test]
fn should_recover_the_synced_group_checkpoint_after_power_loss_before_the_replies() {
    // Arrange
    let fixture = CrashStore::new();
    let events = [event(b"a"), event(b"b")];
    let items = group(
        &fixture.store,
        &[(RESOURCES[0], 0, &events[0]), (RESOURCES[1], 0, &events[1])],
    );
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
    fixture.store.commit_records_group(&items);
    let recovered = fixture.recover(&image.lock().take().unwrap());

    // Assert
    assert_eq!(persisted_global_watermark(&recovered), 2);
    let bodies: Vec<Bytes> = area_bodies(&recovered)
        .into_iter()
        .map(|row| row.1)
        .collect();
    assert_eq!(bodies, [Bytes::from_static(b"a"), Bytes::from_static(b"b")]);
    assert_eq!(recovered.get_global_watermark(1).unwrap(), 2);
    assert!(recovered
        .commit_records(params(RESOURCES[0], 0, &events[0]))
        .is_err());
}

#[test]
fn should_persist_scope_checkpoints_atomically_with_the_strict_cloud_group() {
    // Arrange
    use cntryl_midge::WriteOptions;
    use fitz_storage::domains::WritePolicy;
    let store = store().with_write_policies(WritePolicy::CloudStrict, WritePolicy::CloudBuffered);
    let events = event(b"cloud");
    let before = store
        .promotion_frontier_commits
        .load(std::sync::atomic::Ordering::Acquire);
    let acknowledge = || {
        inject_commit_hook(Box::new(|txn, options| {
            assert_eq!(durability(options), durability(WriteOptions::strict()));
            txn.commit(WriteOptions::strict()).map(drop)
        }))
    };

    // Act
    let first_hook = acknowledge();
    let items = group(
        &store,
        &[(RESOURCES[0], 0, &events), (RESOURCES[1], 0, &events)],
    );
    let grouped = store
        .commit_records_group(&items)
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(first_hook);
    let _single = acknowledge();
    let next = store
        .commit_records_fenced(params(RESOURCES[0], 1, &events), &[], items[0].drop_fence)
        .unwrap();

    // Assert
    assert_eq!(
        store
            .promotion_frontier_commits
            .load(std::sync::atomic::Ordering::Acquire)
            - before,
        2
    );
    assert_eq!(grouped[0].checkpoints.unwrap().area, None);
    assert_eq!(grouped[0].checkpoints.unwrap().realm, None);
    assert_eq!(grouped[1].checkpoints.unwrap().area, Some((0, 1)));
    assert_eq!(grouped[1].checkpoints.unwrap().realm, Some((0, 1)));
    assert_eq!(next.checkpoints.unwrap().area, Some((1, 2)));
    assert_eq!(next.checkpoints.unwrap().realm, Some((1, 2)));
    assert_eq!(
        store
            .get_persisted_area_watermark(1, "north", "orders")
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        store.get_persisted_realm_watermark(1, "north").unwrap(),
        Some(2)
    );
    assert_eq!(area_bodies(&store).len(), 3);
}
