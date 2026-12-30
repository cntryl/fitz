//! A tick runs several maintenance slices and gives way to client commands.

use super::event_totals::on_actor;
use super::restore_sessions::restore_batch;
use super::unknown_commits::{ask, commit as commit_session, staged_session, ROUTE};
use super::*;
use crate::domain::sink::model::{StreamDomainCommand, StreamFamilyRuntime};
use crate::domain::store::late_writes;
use crate::domain::store::{
    CommitRecordsParams, EventPayload, MaintenanceFailureStage, StreamStore,
};

fn commit(store: &StreamStore, resource: &str, offset: u64) {
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "acme",
            area: "orders",
            resource,
            expected_resource_next_offset: offset,
            events: &[EventPayload {
                body: Bytes::from_static(b"x"),
                metadata: None,
                discriminator: None,
            }],
            ingest_metadata: None,
            mode: crate::domain::protocol::StreamWriteMode::Buffered,
        })
        .expect("commit one event");
}

/// Queue `inspect` like a client command and return its reply channel.
fn enqueue(
    context: &TestContext,
    inspect: impl FnOnce(&mut StreamFamilyRuntime) + Send + 'static,
) -> crossbeam_channel::Receiver<()> {
    let (sender, done) = crossbeam_channel::bounded(1);
    context
        .sink
        .family_runtime
        .try_enqueue(
            context.family,
            fitz_core::runtime::FamilyActorLane::Normal,
            StreamDomainCommand::InspectForTests(Box::new(inspect), sender),
        )
        .expect("enqueue inspection");
    done
}

fn inspect<T: Send + 'static>(
    context: &TestContext,
    read: impl FnOnce(&mut StreamFamilyRuntime) -> T + Send + 'static,
) -> T {
    let (sender, value) = crossbeam_channel::bounded(1);
    enqueue(context, move |runtime| {
        let _ = sender.send(read(runtime));
    });
    value.recv().expect("receive inspection")
}

/// One broker tick, up to the end of its last slice. Returns the buckets left.
fn tick(context: &TestContext) -> usize {
    context.sink.run_maintenance_slice_for_tests(context.family);
    while inspect(context, |runtime| {
        runtime.maintenance_turn.has_pending_slice()
    }) {}
    let store = &context.sink.config.stream_store;
    store.queued_maintenance_buckets_for_tests(1)
}

/// Make ticks independent of how fast this machine is.
fn set_tick_budget(context: &TestContext, budget: std::time::Duration) {
    inspect(context, move |runtime| {
        runtime.maintenance_turn.set_budget_for_tests(budget);
    });
}

/// Let every failed compaction count as one that took `took`.
fn set_compaction_try_time(context: &TestContext, took: Duration) {
    inspect(context, move |runtime| {
        runtime.core.tick_recovery.compaction_took_for_tests = Some(took);
    });
}

/// A family that restarts with several slices of work.
fn context_with_history(resources: u64) -> TestContext {
    let context = setup_test_context();
    set_tick_budget(&context, std::time::Duration::MAX);
    let store = &context.sink.config.stream_store;
    for resource in 0..resources {
        for offset in 0..9 {
            commit(store, &resource.to_string(), offset);
        }
    }
    context
}

#[test]
fn should_serve_a_waiting_client_command_before_the_next_slice() {
    // Arrange
    let context = context_with_history(8);
    let (entered_sender, entered) = crossbeam_channel::bounded(1);
    let (release, released) = crossbeam_channel::bounded(1);
    let blocker = enqueue(&context, move |_| {
        entered_sender.send(()).expect("report the blocked actor");
        released.recv().expect("release the actor");
    });
    entered.recv().expect("actor is blocked");
    context.sink.run_maintenance_slice();
    let (sender, client) = crossbeam_channel::bounded(1);
    enqueue(&context, move |runtime| {
        let left = runtime
            .core
            .stream_store
            .queued_maintenance_buckets_for_tests(1);
        sender.send(left).expect("report the backlog");
    });

    // Act
    release.send(()).expect("release the actor");
    let left_when_served = client.recv().expect("client command is served");

    // Assert
    blocker.recv().expect("blocker finished");
    assert!(left_when_served > 1, "{left_when_served} buckets left");
}

#[test]
fn should_finish_several_buckets_in_one_tick() {
    // Arrange
    let context = context_with_history(8);

    // Act
    let left = tick(&context);

    // Assert
    let store = &context.sink.config.stream_store;
    let fragments = store.fragments_by_bucket_for_tests(1);
    assert_eq!(left, 0);
    assert!(fragments.values().all(|count| *count <= 8));
}

#[test]
fn should_stop_a_tick_when_its_time_is_spent() {
    // Arrange
    let context = context_with_history(8);
    set_tick_budget(&context, std::time::Duration::ZERO);

    // Act
    let after_one_slice = tick(&context);
    let after_two_slices = tick(&context);

    // Assert
    assert!(after_one_slice > 1);
    assert_ne!(after_two_slices, 0);
}

#[test]
fn should_wait_for_the_next_tick_after_a_failed_slice() {
    // Arrange
    let context = setup_test_context();
    set_tick_budget(&context, std::time::Duration::MAX);
    set_compaction_try_time(&context, Duration::ZERO);
    let store = &context.sink.config.stream_store;
    tick(&context);
    for offset in 0..9 {
        commit(store, "42", offset);
    }
    store.fail_maintenance_at_for_tests(MaintenanceFailureStage::BeforeReplacement);

    // Act
    let after_failure = tick(&context);
    let after_next_tick = tick(&context);

    // Assert
    assert_eq!((after_failure, after_next_tick), (4, 0));
}

#[test]
fn should_rarely_wait_in_a_tick_while_storage_is_stuck() {
    // Arrange: an unknown COMMIT, with buckets to compact and events to count.
    let timeout = Duration::from_millis(20);
    let context = context_with_history(8);
    let session = staged_session(&context, 0, 1);
    on_actor(&context, move || late_writes::get_stuck_for(timeout));
    commit_session(&context, session, 1).expect_err("storage is stuck");
    let waits_before = inspect(&context, |_| late_writes::waits());
    let started = std::time::Instant::now();

    // Act
    for _ in 0..40 {
        context.sink.run_maintenance_slice_for_tests(context.family);
    }

    // Assert: one wait, and one more for every further twenty timeouts.
    let waits = inspect(&context, |_| late_writes::waits()) - waits_before;
    let further = started.elapsed().as_millis() / (20 * timeout).as_millis();
    let allowed = 1 + usize::try_from(further).expect("a short test");
    assert!((1..=allowed).contains(&waits), "{waits} of {allowed} waits");
}

#[test]
fn should_compact_in_the_next_tick_after_a_request_recovered_the_family() {
    // Arrange: the failed tick is followed by a pause of several seconds.
    let context = context_with_history(8);
    let session = staged_session(&context, 0, 1);
    on_actor(&context, || {
        late_writes::get_stuck_for(Duration::from_millis(200));
    });
    commit_session(&context, session, 1).expect_err("storage is stuck");
    let while_stuck = tick(&context);
    on_actor(&context, late_writes::recover);
    ask(&context, &crate::testkit::build_stream_last(ROUTE)).expect("LAST");

    // Act
    let left = tick(&context);

    // Assert
    assert_eq!((while_stuck > 1, left), (true, 0));
}

#[test]
fn should_rarely_wait_in_a_tick_while_a_compaction_is_stuck() {
    // Arrange: a recovered family with buckets to compact.
    let timeout = Duration::from_millis(60);
    let context = context_with_history(8);
    on_actor(&context, move || late_writes::get_stuck_for(timeout));
    let started = std::time::Instant::now();

    // Act
    for _ in 0..40 {
        context.sink.run_maintenance_slice_for_tests(context.family);
    }

    // Assert: one wait, and one more for every further twenty timeouts.
    let waits = inspect(&context, |_| late_writes::waits());
    let further = started.elapsed().as_millis() / (20 * timeout).as_millis();
    let allowed = 1 + usize::try_from(further).expect("a short test");
    assert!((1..=allowed).contains(&waits), "{waits} of {allowed} waits");
}

#[test]
fn should_try_a_compaction_that_fails_at_once_on_every_tick() {
    // Arrange: every commit fails, each counted as just short of slow.
    let context = context_with_history(8);
    set_compaction_try_time(&context, Duration::from_millis(49));
    on_actor(&context, || late_writes::get_stuck_after(0));

    // Act
    for _ in 0..5 {
        context.sink.run_maintenance_slice_for_tests(context.family);
    }

    // Assert
    assert_eq!(inspect(&context, |_| late_writes::waits()), 5);
}

#[test]
fn should_work_off_the_backlog_after_a_stuck_compaction_works_again() {
    // Arrange: a pause of 1.2 seconds.
    let context = context_with_history(8);
    set_compaction_try_time(&context, Duration::from_millis(60));
    on_actor(&context, || late_writes::get_stuck_after(0));
    let while_stuck = tick(&context);
    on_actor(&context, || {
        late_writes::reject_queued();
        late_writes::recover();
    });
    let started = std::time::Instant::now();

    // Act
    while tick(&context) > 0 {
        assert!(started.elapsed() < Duration::from_secs(30), "no progress");
        std::thread::sleep(Duration::from_millis(50));
    }

    // Assert
    let store = &context.sink.config.stream_store;
    let fragments = store.fragments_by_bucket_for_tests(1);
    assert!(while_stuck > 0);
    assert!(fragments.values().all(|count| *count <= 8));
}

/// A family whose compaction has just failed slowly, on storage that works
/// again. Returns the buckets left.
fn context_with_paused_compaction() -> (TestContext, usize) {
    let context = context_with_history(8);
    // A pause of hours, however slow the machine is.
    set_compaction_try_time(&context, Duration::from_secs(3600));
    on_actor(&context, || late_writes::get_stuck_after(0));
    let left = tick(&context);
    on_actor(&context, || {
        late_writes::reject_queued();
        late_writes::recover();
    });
    (context, left)
}

#[test]
fn should_compact_in_the_next_tick_after_a_confirmed_commit() {
    // Arrange
    let (context, while_stuck) = context_with_paused_compaction();
    let session = staged_session(&context, 0, 1);
    commit_session(&context, session, 1).expect("COMMIT");

    // Act
    let left = tick(&context);

    // Assert
    assert_eq!((while_stuck > 0, left), (true, 0));
}

#[test]
fn should_keep_compaction_paused_after_a_read() {
    // Arrange
    let (context, while_stuck) = context_with_paused_compaction();
    ask(&context, &build_stream_read_with_limit(ROUTE, 0, 10)).expect("READ");

    // Act
    let left = tick(&context);

    // Assert
    assert!(while_stuck > 0);
    assert_eq!(left, while_stuck);
}

#[test]
fn should_compact_in_the_next_tick_after_a_confirmed_drop() {
    // Arrange
    let (context, while_stuck) = context_with_paused_compaction();
    ask(&context, &crate::testkit::build_stream_drop(ROUTE, 1)).expect("DROP");

    // Act
    let left = tick(&context);

    // Assert
    assert_eq!((while_stuck > 0, left), (true, 0));
}

#[test]
fn should_compact_in_the_next_tick_after_a_confirmed_restore_batch() {
    // Arrange
    let (context, while_stuck) = context_with_paused_compaction();
    restore_batch(&context, 0, 1);

    // Act
    let left = tick(&context);

    // Assert
    assert_eq!((while_stuck > 0, left), (true, 0));
}
