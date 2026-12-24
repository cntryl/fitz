//! The number of committed events that operators see.

use super::unknown_commits::ROUTE;
use super::*;
use crate::domain::sink::model::{StreamDomainCommand, StreamFamilyRuntime};
use crate::domain::storage::{encode_resource_meta_key, ResourceMetaValue};
use crate::domain::store::late_writes;
use crate::domain::store::write_admission::{
    inject_commit_outcomes, inject_commit_outcomes_after_apply,
};
use crate::domain::store::{CommitRecordsParams, EventPayload, StreamStore};
use fitz_core::protocol::error_codes::{decode_wire_error, stream};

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

pub(super) fn events_total(context: &TestContext) -> usize {
    context.sink.durable_metrics_snapshot(0).events_total
}

/// Ticks until the count is complete. A tick reads at least one part.
pub(super) fn finish_count(context: &TestContext) {
    for _ in 0..3 {
        context.sink.run_maintenance_slice_for_tests(context.family);
    }
}

/// Run `prepare` on the family's actor, whose thread keeps injected outcomes.
pub(super) fn on_actor<T>(context: &TestContext, prepare: impl FnOnce() -> T + Send + 'static) {
    let (sender, done) = crossbeam_channel::bounded(1);
    let inspect = Box::new(move |_: &mut StreamFamilyRuntime| std::mem::forget(prepare()));
    context
        .sink
        .family_runtime
        .try_enqueue(
            context.family,
            fitz_core::runtime::FamilyActorLane::Normal,
            StreamDomainCommand::InspectForTests(inspect, sender),
        )
        .expect("enqueue on the actor");
    done.recv().expect("the actor ran it");
}

/// After so many more commits, one is stored but its answer is lost.
pub(super) fn lose_a_commit_answer_after(context: &TestContext, commits: usize) {
    let healthy = std::iter::repeat_with(|| None).take(commits);
    let lost = cntryl_midge::MidgeError::Timeout("answer lost".into());
    let outcomes = healthy.chain([Some(lost)]).collect::<Vec<_>>();
    on_actor(context, || inject_commit_outcomes_after_apply(outcomes));
}

/// The next data commit fails without storing anything.
pub(super) fn refuse_the_next_commit(context: &TestContext) {
    on_actor(context, || {
        inject_commit_outcomes([Some(cntryl_midge::MidgeError::WriteConflict(
            "refused".into(),
        ))])
    });
}

/// Commit once. A failed commit leaves its session open, so end that too.
fn try_commit(context: &TestContext, route: &str, events: u64) -> Result<(), u16> {
    let session = begin_stream(context, route);
    for offset in 0..events {
        let (kind, payload) = extract_single_tlv_field(&build_stream_append(session, offset, b"x"));
        assert_eq!(request(context, route, kind, payload)[0], 0);
    }
    let (kind, payload) = extract_single_tlv_field(&build_stream_commit(session, 1));
    let answer = request(context, route, kind, payload);
    let Ok(error) = decode_wire_error(&answer) else {
        return Ok(());
    };
    let (kind, payload) = extract_single_tlv_field(&crate::testkit::build_stream_rollback(session));
    request(context, route, kind, payload);
    Err(error.code)
}

#[test]
fn should_count_events_of_a_commit_whose_answer_was_lost() {
    // Arrange
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    seed_committed_stream_route(&context, "stream://acme/orders/42", 5, b"x");
    lose_a_commit_answer_after(&context, 0);

    // Act
    let answer = try_commit(&context, "stream://acme/orders/43", 3);
    finish_count(&context);

    // Assert
    assert_eq!(answer, Err(stream::ERR_TIMEOUT));
    assert_eq!(events_total(&context), 5 + 3);
}

#[test]
fn should_count_events_that_storage_applies_after_the_error() {
    // Arrange
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    seed_committed_stream_route(&context, "stream://acme/orders/42", 5, b"x");
    // Nothing else is left for a tick to do.
    finish_count(&context);
    on_actor(&context, || late_writes::get_stuck_after(0));
    try_commit(&context, "stream://acme/orders/43", 3).expect_err("storage is stuck");
    finish_count(&context);

    // Act: no request comes, so the ticks have to recover the family.
    on_actor(&context, late_writes::recover);
    let started = std::time::Instant::now();
    while events_total(&context) != 5 + 3 && started.elapsed() < Duration::from_secs(20) {
        finish_count(&context);
    }

    // Assert
    assert_eq!(events_total(&context), 5 + 3);
}

#[test]
fn should_count_again_in_the_next_tick_after_a_request_recovered_the_family() {
    // Arrange: the failed tick is followed by a pause of several seconds.
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    seed_committed_stream_route(&context, "stream://acme/orders/42", 5, b"x");
    on_actor(&context, || {
        late_writes::get_stuck_for(Duration::from_millis(200));
    });
    try_commit(&context, "stream://acme/orders/43", 3).expect_err("storage is stuck");
    context.sink.run_maintenance_slice_for_tests(context.family);
    on_actor(&context, late_writes::recover);
    let (kind, last) = extract_single_tlv_field(&crate::testkit::build_stream_last(ROUTE));
    request(&context, ROUTE, kind, last);

    // Act
    context.sink.run_maintenance_slice_for_tests(context.family);

    // Assert
    assert_eq!(events_total(&context), 5 + 3);
}

#[test]
fn should_drop_events_of_a_commit_whose_answer_was_lost_from_the_total() {
    // Arrange
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    seed_committed_stream_route(&context, "stream://acme/orders/42", 5, b"x");
    lose_a_commit_answer_after(&context, 0);
    try_commit(&context, "stream://acme/orders/43", 3).expect_err("the answer is lost");

    // Act
    let answer = drop::drop_stream(&context, "stream://acme/orders/43");
    finish_count(&context);

    // Assert
    assert_eq!(answer.as_ref(), &[0]);
    assert_eq!(events_total(&context), 5);
}

#[test]
fn should_count_events_of_a_restored_batch_whose_answer_was_lost() {
    // Arrange
    let source = setup_test_context();
    seed_committed_stream_route(&source, "stream://acme/orders/42", 3, b"x");
    let selector = crate::snapshot::SnapshotSelector::new(
        crate::snapshot::SnapshotDomain::Stream,
        source.family,
        "stream://acme/**",
    )
    .expect("a realm selector");
    let snapshot = source.sink.capture_stream_snapshot(&selector);
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    lose_a_commit_answer_after(&context, 0);

    // Act
    let restored = context
        .sink
        .restore_stream_snapshot(snapshot.expect("capture the realm"));
    finish_count(&context);

    // Assert
    restored.expect_err("the answer is lost");
    assert_eq!(events_total(&context), 3);
}

#[test]
fn should_keep_the_count_when_a_commit_definitely_failed() {
    // Arrange
    let context = context_with_many_resources();
    context.sink.initialize_admin_snapshot();
    finish_count(&context);
    let complete = events_total(&context);
    context
        .sink
        .config
        .stream_store
        .fail_next_promotion_frontier_commit_for_tests();

    // Act
    let answer = try_commit(&context, "stream://acme/zone/1", 3);
    // Reads one part, which is less than the family, if the count restarted.
    context.sink.initialize_admin_snapshot();

    // Assert
    assert_eq!(answer, Err(stream::ERR_BACKEND_ERROR));
    assert_eq!(events_total(&context), complete);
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
