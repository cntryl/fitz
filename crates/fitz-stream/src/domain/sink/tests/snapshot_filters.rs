//! A restored stream must answer a filtered read like the original.

use super::*;
use crate::domain::protocol::{StreamFilterClause, StreamFilterSet, StreamReadItem};

/// Bodies that each read plane returns for the discriminator `order.paid`.
fn paid_events(context: &TestContext) -> Vec<Vec<Bytes>> {
    let filter = StreamFilterSet {
        clauses: vec![StreamFilterClause::Equals("order.paid".to_string())],
    };
    let store = &context.sink.config.stream_store;
    let resource = store.read_resource_with_filter(
        &crate::domain::store::ReadResourceParams {
            family: 1,
            realm: "acme",
            area: "orders",
            resource: "42",
            from_offset: 0,
            limit: 10,
            max_bytes: None,
        },
        Some(&filter),
    );
    let realm = store.read_realm_with_filter(1, "acme", 0, 10, None, Some(&filter));
    [resource, realm]
        .into_iter()
        .map(|read| {
            let (items, _) = read.expect("filtered read");
            items
                .into_iter()
                .filter_map(|item| match item {
                    StreamReadItem::Event(record) => Some(record.body),
                    StreamReadItem::Filtered { .. } | StreamReadItem::FilteredRange { .. } => None,
                })
                .collect()
        })
        .collect()
}

#[test]
fn should_keep_discriminators_through_snapshot_restore() {
    // Arrange
    let source = setup_test_context();
    let event = |body: &'static [u8], kind: Option<&str>| crate::domain::store::EventPayload {
        body: Bytes::from_static(body),
        metadata: None,
        discriminator: kind.map(Into::into),
    };
    source
        .sink
        .config
        .stream_store
        .commit_records(crate::domain::store::CommitRecordsParams {
            family: 1,
            realm: "acme",
            area: "orders",
            resource: "42",
            expected_resource_next_offset: 0,
            events: &[
                event(b"placed", Some("order.placed")),
                event(b"plain", None),
                event(b"paid", Some("order.paid")),
            ],
            ingest_metadata: None,
            mode: crate::domain::protocol::StreamWriteMode::Sync,
        })
        .expect("commit events with discriminators");
    let selector = crate::snapshot::SnapshotSelector::new(
        crate::snapshot::SnapshotDomain::Stream,
        source.family,
        "stream://acme/**",
    )
    .expect("realm selector");
    let artifact = source
        .sink
        .capture_stream_snapshot(&selector)
        .expect("capture");
    let destination = setup_test_context();

    // Act
    destination
        .sink
        .restore_stream_snapshot(artifact)
        .expect("restore");

    // Assert
    let expected = vec![vec![Bytes::from_static(b"paid")]; 2];
    assert_eq!(paid_events(&source), expected);
    assert_eq!(paid_events(&destination), expected);
}

#[test]
fn should_restore_snapshot_with_discriminator_over_restore_batch_limit() {
    // Arrange
    let destination = setup_test_context();
    let selector = crate::snapshot::SnapshotSelector::new(
        crate::snapshot::SnapshotDomain::Stream,
        destination.family,
        "stream://acme/**",
    )
    .expect("realm selector");
    let discriminator = "d".repeat(2 * 1024 * 1024 + 1);
    let artifact = crate::snapshot::SnapshotArtifact::from_stream_resources(
        &selector,
        vec![crate::snapshot::SnapshotStreamResource {
            route: "stream://acme/jobs/orders".to_string(),
            captured_watermark: 2,
            records: vec![
                crate::snapshot::SnapshotStreamRecord {
                    body: b"event".to_vec(),
                    metadata: None,
                    discriminator: Some(discriminator.clone()),
                },
                crate::snapshot::SnapshotStreamRecord {
                    body: b"tail".to_vec(),
                    metadata: None,
                    discriminator: None,
                },
            ],
        }],
    )
    .expect("artifact validation should accept a small body and large discriminator");

    // Act
    let restored = destination.sink.restore_stream_snapshot(artifact);

    // Assert
    assert_eq!(
        restored.expect("restore snapshot"),
        ["stream://acme/jobs/orders"]
    );
    let restored_artifact = destination
        .sink
        .capture_stream_snapshot(&selector)
        .expect("capture restored history");
    assert_eq!(
        restored_artifact.stream_resources()[0].records[0]
            .discriminator
            .as_deref(),
        Some(discriminator.as_str())
    );
    assert_eq!(
        restored_artifact.stream_resources()[0].records[1].body,
        b"tail"
    );
}

#[test]
fn should_reject_snapshot_record_over_store_batch_limit_without_mutating_destination() {
    // Arrange
    let destination = setup_test_context();
    let selector = crate::snapshot::SnapshotSelector::new(
        crate::snapshot::SnapshotDomain::Stream,
        destination.family,
        "stream://acme/**",
    )
    .expect("realm selector");
    let max_batch_bytes = destination
        .sink
        .config
        .stream_store
        .batch_limits()
        .max_batch_bytes;
    let artifact = crate::snapshot::SnapshotArtifact::from_stream_resources(
        &selector,
        vec![crate::snapshot::SnapshotStreamResource {
            route: "stream://acme/jobs/orders".to_string(),
            captured_watermark: 1,
            records: vec![crate::snapshot::SnapshotStreamRecord {
                body: b"event".to_vec(),
                metadata: None,
                discriminator: Some("d".repeat(max_batch_bytes + 1)),
            }],
        }],
    )
    .expect("artifact validation should accept a small body and large discriminator");

    // Act
    let result = destination.sink.restore_stream_snapshot(artifact);

    // Assert
    assert!(result.unwrap_err().contains("exceeds the batch byte limit"));
    assert_eq!(
        destination
            .sink
            .config
            .stream_store
            .get_next_resource_offset(destination.family.as_u64(), "acme", "jobs", "orders")
            .expect("read destination offset"),
        0
    );
}
