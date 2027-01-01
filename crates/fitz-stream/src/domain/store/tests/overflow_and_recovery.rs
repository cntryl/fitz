use super::*;

#[test]
fn should_reject_commit_given_resource_offset_exhaustion() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    store
        .ensure_layout_activation_for_family(1)
        .expect("activate stream layout");
    let mut txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin metadata transaction");
    txn.put(
        encode_resource_meta_key("test", "events", "orders"),
        ResourceMetaValue {
            next_offset: u64::MAX,
            committed_size_bytes: 0,
        }
        .encode(),
        None,
    )
    .expect("write exhausted resource metadata");
    txn.commit(cntryl_midge::WriteOptions::strict())
        .expect("commit exhausted resource metadata");
    let events = single_event(b"overflow");

    // Act
    let result = store.commit_records(CommitRecordsParams {
        family: 1,
        realm: "test",
        area: "events",
        resource: "orders",
        expected_resource_next_offset: u64::MAX,
        events: &events,
        ingest_metadata: None,
        mode: StreamWriteMode::Buffered,
    });

    // Assert
    assert_eq!(
        result.expect_err("offset exhaustion should reject commit"),
        "ERR_STREAM_OFFSET_EXHAUSTED"
    );
    assert_eq!(
        store
            .get_next_resource_offset(1, "test", "events", "orders")
            .expect("read exhausted resource metadata"),
        u64::MAX
    );
}

#[test]
fn should_reject_commit_given_committed_size_exhaustion() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    store
        .ensure_layout_activation_for_family(1)
        .expect("activate stream layout");
    let mut txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin metadata transaction");
    txn.put(
        encode_resource_meta_key("test", "events", "orders"),
        ResourceMetaValue {
            next_offset: 0,
            committed_size_bytes: u64::MAX,
        }
        .encode(),
        None,
    )
    .expect("write exhausted resource metadata");
    txn.commit(cntryl_midge::WriteOptions::strict())
        .expect("commit exhausted resource metadata");
    let events = single_event(b"overflow");

    // Act
    let result = store.commit_records(CommitRecordsParams {
        family: 1,
        realm: "test",
        area: "events",
        resource: "orders",
        expected_resource_next_offset: 0,
        events: &events,
        ingest_metadata: None,
        mode: StreamWriteMode::Buffered,
    });

    // Assert
    assert_eq!(
        result.expect_err("size exhaustion should reject commit"),
        "ERR_STREAM_SIZE_EXHAUSTED"
    );
    assert_eq!(
        store
            .get_next_resource_offset(1, "test", "events", "orders")
            .expect("read exhausted resource metadata"),
        0
    );
}

#[test]
fn should_not_reuse_resolved_global_reservation_after_terminal_plan_failure() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    store
        .ensure_layout_activation_for_family(1)
        .expect("activate stream layout");
    let mut txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin metadata transaction");
    txn.put(
        encode_resource_meta_key("test", "events", "orders"),
        ResourceMetaValue {
            next_offset: 0,
            committed_size_bytes: u64::MAX,
        }
        .encode(),
        None,
    )
    .expect("write exhausted resource metadata");
    txn.commit(cntryl_midge::WriteOptions::strict())
        .expect("commit exhausted resource metadata");
    let events = single_event(b"overflow");
    let commit = || {
        store.commit_records(CommitRecordsParams {
            family: 1,
            realm: "test",
            area: "events",
            resource: "orders",
            expected_resource_next_offset: 0,
            events: &events,
            ingest_metadata: None,
            mode: StreamWriteMode::Buffered,
        })
    };

    // Act
    let first = commit();
    let first_watermark = store.get_global_watermark(1).expect("first watermark");
    let second = commit();
    let second_watermark = store.get_global_watermark(1).expect("second watermark");
    let (area_next_offset, _) = store
        .load_area_next_offset_snapshot(1, "test", "events")
        .expect("read area allocation head");
    let (realm_next_offset, _) = store
        .load_realm_next_offset_snapshot(1, "test")
        .expect("read realm allocation head");

    // Assert
    assert_eq!(
        first.expect_err("first plan should fail"),
        "ERR_STREAM_SIZE_EXHAUSTED"
    );
    assert_eq!(
        second.expect_err("second plan should fail"),
        "ERR_STREAM_SIZE_EXHAUSTED"
    );
    assert_eq!(first_watermark, 1);
    assert_eq!(second_watermark, 2);
    assert_eq!(area_next_offset, 0);
    assert_eq!(realm_next_offset, 0);
    assert!(store.pending_global_reservations.lock().is_empty());
    assert!(store.global_completion_state(1).lock().resolved.is_empty());
}

#[test]
fn should_isolate_resource_offsets_between_route_families() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1, 2]));
    let events = single_event(b"family-one");
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "test",
            area: "events",
            resource: "orders",
            expected_resource_next_offset: 0,
            events: &events,
            ingest_metadata: None,
            mode: StreamWriteMode::Buffered,
        })
        .expect("commit family one event");

    // Act
    let family_two_next = store
        .get_next_resource_offset(2, "test", "events", "orders")
        .expect("read family two next offset");
    let (family_two_records, family_two_cursor) = store
        .read_resource(&ReadResourceParams {
            family: 2,
            realm: "test",
            area: "events",
            resource: "orders",
            from_offset: 0,
            limit: 10,
            max_bytes: None,
        })
        .expect("read family two resource");

    // Assert
    assert_eq!(family_two_next, 0);
    assert!(family_two_records.is_empty());
    assert_eq!(family_two_cursor.last_resource_offset, 0);
}

#[test]
fn should_ignore_empty_tail_page_during_resource_recovery() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    append_orders(&store, 0, &single_event(b"first"));
    let mut txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin sparse page transaction");
    txn.delete(encode_resource_meta_key("test", "events", "orders"))
        .expect("delete resource metadata");
    txn.put(
        encode_compact_resource_page_key(
            "test",
            "events",
            "orders",
            REALM_PAGE_RECORD_LIMIT as u64,
        ),
        CompactResourcePageValue {
            records: Vec::new(),
        }
        .encode(),
        None,
    )
    .expect("write empty tail page");
    txn.commit(cntryl_midge::WriteOptions::strict())
        .expect("commit sparse page transaction");

    // Act
    let last_offset = store
        .get_last_resource_offset(1, "test", "events", "orders")
        .expect("read resource tail");
    let next_offset = store
        .get_next_resource_offset(1, "test", "events", "orders")
        .expect("recover next resource offset");
    let (meta, _) = store
        .load_resource_meta_snapshot(1, "test", "events", "orders")
        .expect("rebuild metadata from populated pages");

    // Assert
    assert_eq!(last_offset, Some(0));
    assert_eq!(next_offset, 1);
    assert_eq!(meta.next_offset, next_offset);
}

fn store_without_counters() -> StreamStore {
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let events = vec![
        EventPayload {
            body: Bytes::from_static(b"abc"),
            metadata: Some(Bytes::from_static(b"d")),
            discriminator: None,
        };
        66
    ];
    append_orders(&store, 0, &events);
    let mut txn = store
        .db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .unwrap();
    txn.delete(encode_resource_meta_key("test", "events", "orders"))
        .unwrap();
    txn.delete(encode_area_counter_key("test", "events"))
        .unwrap();
    txn.delete(encode_realm_counter_key("test")).unwrap();
    txn.commit(cntryl_midge::WriteOptions::strict()).unwrap();
    store
}

fn append_orders(store: &StreamStore, expected: u64, events: &[EventPayload]) -> CommitResponse {
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "test",
            area: "events",
            resource: "orders",
            expected_resource_next_offset: expected,
            events,
            ingest_metadata: None,
            mode: StreamWriteMode::Buffered,
        })
        .unwrap()
}

#[test]
fn should_resume_every_scope_after_missing_counters_across_page_boundaries() {
    // Arrange
    let store = store_without_counters();

    // Act
    let commit = append_orders(&store, 66, &single_event(b"next"));

    // Assert
    assert_eq!(commit.first_resource_offset, 66);
    assert_eq!(commit.first_area_offset, 66);
    assert_eq!(commit.first_realm_offset, 66);
    let (meta, missing) = store
        .load_resource_meta_snapshot(1, "test", "events", "orders")
        .unwrap();
    assert!(!missing);
    assert_eq!(meta.committed_size_bytes, 67 * 4);
}

#[test]
fn should_recover_original_resource_size_for_blob_backed_events() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let events = [
        EventPayload {
            body: Bytes::from(vec![7; INLINE_PAYLOAD_LIMIT + 1]),
            metadata: Some(Bytes::from_static(b"metadata")),
            discriminator: Some("created".into()),
        },
        EventPayload {
            body: Bytes::copy_from_slice(&PAYLOAD_BLOB_REF_MARKER),
            metadata: None,
            discriminator: None,
        },
    ];
    append_orders(&store, 0, &events);
    let original = store
        .load_resource_meta_snapshot(1, "test", "events", "orders")
        .unwrap()
        .0;
    let mut txn = store
        .db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .unwrap();
    txn.delete(encode_resource_meta_key("test", "events", "orders"))
        .unwrap();
    txn.commit(cntryl_midge::WriteOptions::strict()).unwrap();

    // Act
    let (recovered, missing) = store
        .load_resource_meta_snapshot(1, "test", "events", "orders")
        .unwrap();

    // Assert
    assert!(missing);
    assert_eq!(
        recovered.committed_size_bytes,
        original.committed_size_bytes
    );
}

#[test]
fn should_resume_offsets_when_an_expired_blob_is_gone_during_metadata_recovery() {
    // Arrange
    let clock = Arc::new(TestStreamClock::new(1_000));
    let store = StreamStore::with_config(
        create_test_engine_with_cfs(vec![1]),
        BatchLimits::default(),
        StreamTTL::with_seconds(1),
    )
    .with_clock_for_tests(clock.clone());
    let event = EventPayload {
        body: Bytes::from(vec![7; INLINE_PAYLOAD_LIMIT + 1]),
        metadata: None,
        discriminator: Some("expired".into()),
    };
    let committed = append_orders(&store, 0, &[event]);
    clock.set(2_000);
    let mut txn = store
        .db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .unwrap();
    txn.delete(encode_resource_meta_key("test", "events", "orders"))
        .unwrap();
    txn.delete(encode_payload_blob_key(committed.first_global_offset))
        .unwrap();
    txn.commit(cntryl_midge::WriteOptions::strict()).unwrap();

    // Act
    let next = append_orders(&store, 1, &single_event(b"next"));

    // Assert
    assert_eq!(next.first_resource_offset, 1);
    let (meta, _) = store
        .load_resource_meta_snapshot(1, "test", "events", "orders")
        .unwrap();
    assert_eq!(meta.committed_size_bytes, 4);
}

#[test]
fn should_recover_missing_resource_metadata_from_the_original_snapshot() {
    // Arrange
    let store = store_without_counters();
    let snapshot = store.db.read_tx(1);
    append_orders(&store, 66, &single_event(b"next"));

    // Act
    let next =
        StreamStore::load_next_resource_offset_from_txn(&snapshot, "test", "events", "orders")
            .unwrap();

    // Assert
    assert_eq!(next, 66);
    assert_eq!(
        store
            .get_next_resource_offset(1, "test", "events", "orders")
            .unwrap(),
        67
    );
}
