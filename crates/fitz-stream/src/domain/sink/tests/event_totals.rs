//! The number of committed events that operators see.

use super::*;
use crate::domain::storage::{encode_resource_meta_key, ResourceMetaValue};
use crate::domain::store::{CommitRecordsParams, EventPayload, StreamStore};

/// More resources than one part of the count reads.
const MANY_RESOURCES: u64 = 1_500;

/// Commit without the family's actor, like a broker before a restart.
fn commit_before_restart(store: &StreamStore, area: &str, resource: &str, events: usize) {
    let event = EventPayload {
        body: Bytes::from_static(b"x"),
        metadata: None,
        discriminator: None,
    };
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "acme",
            area,
            resource,
            expected_resource_next_offset: 0,
            events: &vec![event; events],
            ingest_metadata: None,
            mode: crate::domain::protocol::StreamWriteMode::Buffered,
        })
        .expect("commit events");
}

/// Resources `0000` to `1499` in area `many`, each with two events.
fn context_with_many_resources() -> TestContext {
    let context = setup_test_context();
    let store = &context.sink.config.stream_store;
    commit_before_restart(store, "first", "42", 3);
    let two_events = ResourceMetaValue {
        next_offset: 2,
        committed_size_bytes: 2,
    };
    let engine = store.engine_for_tests();
    let mut rows = engine
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin resource rows");
    for index in 0..MANY_RESOURCES {
        let key = encode_resource_meta_key("acme", "many", &format!("{index:04}"));
        rows.put(key, two_events.encode(), None)
            .expect("put resource row");
    }
    rows.commit(cntryl_midge::WriteOptions::buffered())
        .expect("commit resource rows");
    context
}

fn events_total(context: &TestContext) -> usize {
    context.sink.durable_metrics_snapshot(0).events_total
}

/// Ticks until the count is complete. A tick reads at least one part.
fn finish_count(context: &TestContext) {
    for _ in 0..3 {
        context.sink.run_maintenance_slice_for_tests(context.family);
    }
}

#[test]
fn should_report_stored_events_after_a_restart() {
    // Arrange
    let context = setup_test_context();
    let store = &context.sink.config.stream_store;
    commit_before_restart(store, "orders", "42", 3);

    // Act
    context.sink.initialize_admin_snapshot();
    seed_committed_stream_route(&context, "stream://acme/orders/43", 2, b"x");

    // Assert
    let observed = context.sink.durable_metrics_snapshot(0);
    assert_eq!(observed.events_total, 5);
    assert_eq!(observed.family_events_total(1), 5);
    assert_eq!(observed.family_events_total(2), 0);
}

#[test]
fn should_count_commits_once_while_a_large_family_is_counted() {
    // Arrange
    let context = context_with_many_resources();
    let stored = 3 + 2 * usize::try_from(MANY_RESOURCES).expect("small count");
    context.sink.initialize_admin_snapshot();
    let after_first_part = events_total(&context);

    // Act
    seed_committed_stream_route(&context, "stream://acme/first/already-read", 5, b"x");
    seed_committed_stream_route(&context, "stream://acme/zone/not-read-yet", 7, b"x");
    finish_count(&context);

    // Assert
    assert!((1..stored).contains(&after_first_part));
    assert_eq!(events_total(&context), stored + 5 + 7);
}

#[test]
fn should_lower_the_total_when_events_are_dropped() {
    // Arrange
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    for (route, events) in [("orders/42", 4), ("orders/43", 2), ("billing/1", 1)] {
        seed_committed_stream_route(&context, &format!("stream://acme/{route}"), events, b"x");
    }

    // Act
    let totals = [
        "stream://acme/orders/42",
        "stream://acme/orders/*",
        "stream://acme/*",
    ]
    .map(|selector| {
        assert_eq!(drop::drop_stream(&context, selector).as_ref(), &[0]);
        events_total(&context)
    });

    // Assert
    assert_eq!(totals, [3, 1, 0]);
}

#[test]
fn should_count_again_after_dropping_more_resources_than_one_part_reads() {
    // Arrange
    let context = context_with_many_resources();
    context.sink.initialize_admin_snapshot();
    finish_count(&context);

    // Act
    let answer = drop::drop_stream(&context, "stream://acme/many/*");
    finish_count(&context);

    // Assert
    assert_eq!(answer.as_ref(), &[0]);
    assert_eq!(events_total(&context), 3);
}
