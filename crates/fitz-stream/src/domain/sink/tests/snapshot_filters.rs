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
