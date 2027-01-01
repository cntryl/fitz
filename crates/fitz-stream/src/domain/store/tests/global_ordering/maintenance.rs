use super::*;

#[test]
fn should_fail_closed_when_large_payload_blob_is_missing() {
    // Arrange
    let db = create_test_engine_with_cfs(vec![1]);
    let store = StreamStore::new(db.clone());
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "north",
            area: "orders",
            resource: "created",
            expected_resource_next_offset: 0,
            events: &[EventPayload {
                body: Bytes::from(vec![0xA5; 17 * 1024]),
                metadata: None,
                discriminator: None,
            }],
            ingest_metadata: None,
            mode: StreamWriteMode::Sync,
        })
        .expect("commit blob-backed record");
    let mut txn = db
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin blob deletion");
    txn.delete(encode_payload_blob_key(0))
        .expect("delete payload blob");
    txn.commit(cntryl_midge::WriteOptions::strict())
        .expect("commit blob deletion");

    // Act
    let result = store.read_resource(&ReadResourceParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource: "created",
        from_offset: 0,
        limit: 1,
        max_bytes: None,
    });

    // Assert
    assert!(result
        .expect_err("missing blob must fail closed")
        .contains("missing payload blob"));
}

#[test]
fn should_yield_stream_maintenance_after_one_bucket() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    for resource_index in 0..9 {
        for offset in 0..9 {
            store
                .commit_records(CommitRecordsParams {
                    family: 1,
                    realm: "north",
                    area: "orders",
                    resource: &format!("resource-{resource_index}"),
                    expected_resource_next_offset: offset,
                    events: &single_event(b"event"),
                    ingest_metadata: None,
                    mode: StreamWriteMode::Sync,
                })
                .expect("commit maintenance-bound fragment");
        }
    }

    // Act
    let first = store
        .run_maintenance(1)
        .expect("run first maintenance slice");
    let pending_after_first = store.has_pending_maintenance(1);
    let second = store
        .run_maintenance(1)
        .expect("run second maintenance slice");

    // Assert
    assert_eq!(first.buckets_compacted, 1);
    assert!(first.records_compacted <= 64);
    assert!(first.bytes_examined <= 4 * 1024 * 1024);
    assert!(pending_after_first);
    assert_eq!(second.buckets_compacted, 1);
    assert_eq!(store.maintenance_full_scan_count_for_tests(), 1);
}

#[test]
fn should_queue_touched_bucket_after_maintenance_discovery() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let empty = store
        .run_maintenance(1)
        .expect("initialize maintenance discovery");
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
            .expect("commit queued fragment");
    }

    // Act
    let compacted = store
        .run_maintenance(1)
        .expect("compact commit-queued bucket");

    // Assert
    assert_eq!(empty.buckets_compacted, 0);
    assert!(compacted.buckets_compacted > 0);
    assert_eq!(store.maintenance_full_scan_count_for_tests(), 1);
}

#[test]
fn should_leave_complete_source_set_when_maintenance_commit_fails() {
    for stage in [
        MaintenanceFailureStage::BeforeReplacement,
        MaintenanceFailureStage::DuringReplacement,
        MaintenanceFailureStage::BeforeDeletion,
    ] {
        // Arrange
        let db = create_test_engine_with_cfs(vec![1]);
        let metrics = fitz_core::observability::metrics::MetricsCollector::new();
        let store =
            StreamStore::new(db.clone()).with_maintenance_metrics_for_tests(metrics.clone());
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
                .expect("commit source fragment");
        }
        store.fail_maintenance_at_for_tests(stage);

        // Act
        let failed = store.run_maintenance(1);
        let reopened = StreamStore::new(db);
        let before_retry = reopened
            .read_resource(&ReadResourceParams {
                family: 1,
                realm: "north",
                area: "orders",
                resource: "created",
                from_offset: 0,
                limit: 64,
                max_bytes: None,
            })
            .expect("read intact sources after failed maintenance");
        let retried = (0..32)
            .find_map(|_| {
                let result = store
                    .run_maintenance(1)
                    .expect("maintenance should progress");
                (metrics.counter_get(crate::domain::metrics::METRIC_MAINTENANCE_RETRIES_TOTAL) > 0)
                    .then_some(result)
            })
            .expect("failed group should retry after other groups get a turn");

        // Assert
        assert!(failed
            .expect_err("maintenance failure should surface")
            .contains("injected"));
        assert_eq!(event_records(before_retry.0).len(), 9);
        assert!(retried.buckets_compacted > 0);
        assert_eq!(
            metrics.counter_get(crate::domain::metrics::METRIC_MAINTENANCE_FAILURES_TOTAL),
            1
        );
        assert_eq!(
            metrics.counter_get(crate::domain::metrics::METRIC_MAINTENANCE_RETRIES_TOTAL),
            1
        );
        assert!(
            metrics.counter_get(crate::domain::metrics::METRIC_MAINTENANCE_BUCKETS_COMPACTED_TOTAL)
                > 0
        );
    }
}
