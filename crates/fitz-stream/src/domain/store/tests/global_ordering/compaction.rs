use super::*;

#[test]
fn should_append_resource_history_with_immutable_fragments() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    let first_events = single_event(b"first");
    let second_events = single_event(b"second");
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "north",
            area: "orders",
            resource: "created",
            expected_resource_next_offset: 0,
            events: &first_events,
            ingest_metadata: None,
            mode: StreamWriteMode::Sync,
        })
        .expect("commit first fragment");
    let first_key = encode_compact_resource_page_key("north", "orders", "created", 0);
    let first_value = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadOnly)
        .expect("begin first fragment read")
        .get(&first_key)
        .expect("read first fragment")
        .expect("first fragment exists");

    // Act
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "north",
            area: "orders",
            resource: "created",
            expected_resource_next_offset: 1,
            events: &second_events,
            ingest_metadata: None,
            mode: StreamWriteMode::Sync,
        })
        .expect("commit second fragment");
    let txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadOnly)
        .expect("begin immutable-fragment scan");
    let rows: Vec<_> = txn
        .scan(&cntryl_midge::Query::new().prefix(Bytes::from(
            StreamStore::build_compact_resource_page_prefix("north", "orders", "created"),
        )))
        .expect("scan resource fragments")
        .try_collect()
        .expect("collect resource fragments");

    // Assert
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1, first_value);
    assert_eq!(decode_resource_offset_from_key(&rows[0].0), Ok(0));
    assert_eq!(decode_resource_offset_from_key(&rows[1].0), Ok(1));
}

#[test]
fn should_compact_over_fragmented_resource_bucket_in_one_atomic_replacement() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    for offset in 0..9 {
        store
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "north",
                area: "orders",
                resource: "created",
                expected_resource_next_offset: offset,
                events: &single_event(b"event"),
                ingest_metadata: None,
                mode: StreamWriteMode::Sync,
            })
            .expect("commit resource fragment");
    }

    // Act
    let result = drain_maintenance(&store, 1);
    let replay = store
        .read_resource(&ReadResourceParams {
            family: 1,
            realm: "north",
            area: "orders",
            resource: "created",
            from_offset: 0,
            limit: 64,
            max_bytes: None,
        })
        .expect("replay compacted resource");
    let area_replay = store
        .read_area(1, "north", "orders", 0, 64, None)
        .expect("replay compacted area");
    let realm_replay = store
        .read_realm(1, "north", 0, 64, None)
        .expect("replay compacted realm");
    let global_replay = store
        .read_global(1, 0, 64, None, None)
        .expect("replay compacted global stream");
    let posting_replay = store
        .read_global_posting(
            &ReadGlobalPostingParams {
                family: 1,
                from_offset: 0,
                limit: 64,
                max_bytes: None,
                area: Some("orders"),
                resource: Some("created"),
            },
            None,
        )
        .expect("replay compacted posting");
    let txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadOnly)
        .expect("begin compacted fragment scan");
    let rows: Vec<_> = txn
        .scan(&cntryl_midge::Query::new().prefix(Bytes::from(
            StreamStore::build_compact_resource_page_prefix("north", "orders", "created"),
        )))
        .expect("scan compacted resource")
        .try_collect()
        .expect("collect compacted resource");

    // Assert
    assert!(result.buckets_compacted > 0);
    assert!(result.records_compacted >= 9);
    assert_eq!(rows.len(), 1);
    assert_eq!(event_records(replay.0).len(), 9);
    assert_eq!(event_records(area_replay.0).len(), 9);
    assert_eq!(event_records(realm_replay.0).len(), 9);
    assert_eq!(event_records(global_replay.0).len(), 9);
    assert_eq!(event_records(posting_replay.0).len(), 9);
}

#[test]
fn should_store_inline_payload_twice_plus_large_payload_once() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1, 2]);
    let store = StreamStore::new(db.clone());
    let small = Bytes::from_static(b"unique-small-D4");
    let large = Bytes::from(
        (0..17 * 1024)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect::<Vec<_>>(),
    );
    for (family, body) in [(1, small.clone()), (2, large.clone())] {
        store
            .commit_records(CommitRecordsParams {
                family,
                realm: "north",
                area: "orders",
                resource: "created",
                expected_resource_next_offset: 0,
                events: &[EventPayload {
                    body,
                    metadata: None,
                    discriminator: None,
                }],
                ingest_metadata: None,
                mode: StreamWriteMode::Sync,
            })
            .expect("commit payload boundary record");
    }

    // Act
    let large_resource = store
        .read_resource(&ReadResourceParams {
            family: 2,
            realm: "north",
            area: "orders",
            resource: "created",
            from_offset: 0,
            limit: 1,
            max_bytes: None,
        })
        .expect("hydrate large resource payload");
    let large_area = store
        .read_area(2, "north", "orders", 0, 1, None)
        .expect("hydrate large area payload");
    let large_realm = store
        .read_realm(2, "north", 0, 1, None)
        .expect("hydrate large realm payload");

    // Assert
    assert_eq!(stored_payload_occurrences(db.as_ref(), 1, &small), 2);
    assert_eq!(stored_payload_occurrences(db.as_ref(), 2, &large), 1);
    assert_eq!(event_records(large_resource.0)[0].body, large);
    assert_eq!(event_records(large_area.0)[0].body, large);
    assert_eq!(event_records(large_realm.0)[0].body, large);
}
