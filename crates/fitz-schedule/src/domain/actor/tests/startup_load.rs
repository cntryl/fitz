//! Startup must work for any set of definitions the broker accepted, and for
//! storage last written by an older broker.

use super::*;
use cntryl_midge::{Engine, MemoryBudget, OpenOptions, TransactionMode};
use fitz_storage::domains::WritePolicy;

const FAMILY: u32 = 1;

fn start(
    store: &ScheduleStore,
    policy: WritePolicy,
    clock: &Arc<MockClock>,
) -> Result<ScheduleActor, String> {
    ScheduleActor::try_new_with_clock(
        RouteFamily::new(FAMILY),
        store.clone(),
        policy,
        clock.clone(),
    )
}

/// Write the due rows an older broker keeps for these definitions.
fn seed_obsolete_due_rows(
    engine: &Engine,
    policy: WritePolicy,
    fire_ms: u64,
    entries: &[ScheduleCreateEntry],
) {
    let mut txn = engine
        .begin_tx(FAMILY, TransactionMode::ReadWrite)
        .expect("begin due rows");
    for entry in entries {
        txn.put(
            ScheduleStore::encode_due_key(fire_ms, &entry.route),
            vec![1],
            None,
        )
        .expect("stage due row");
    }
    txn.commit(policy.into()).expect("commit due rows");
}

fn entry(route: String) -> ScheduleCreateEntry {
    ScheduleCreateEntry {
        route,
        cron: "* * * * *".to_string(),
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: Bytes::from(vec![7; 1024]),
    }
}

/// The engine accepts at most 2 MiB per transaction here. Bodies, metadata rows
/// and due rows each exceed that in total, so each needs bounded transactions.
#[test]
fn should_restart_when_overdue_rows_exceed_one_transaction() {
    // Arrange
    const COUNT: usize = 3_000;
    let directory = tempfile::tempdir().expect("tempdir");
    let options = OpenOptions::cloud_simulated(directory.path(), "schedule", "startup")
        .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
        .build()
        .expect("engine options");
    let engine = Arc::new(Engine::open(options).expect("open engine"));
    engine.create_column_family("cf_1").expect("family");
    let store = ScheduleStore::new(engine.clone());
    let policy = WritePolicy::CloudAsync;
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let due_ms = epoch_ms(2026, 6, 1, 9, 0, 0);
    let mut actor = start(&store, policy, &clock).expect("first start");
    let area = "a".repeat(1024);
    let entries: Vec<_> = (0..COUNT)
        .map(|index| entry(format!("schedule://acme/{area}/job-{index}/run")))
        .collect();
    for batch in entries.chunks(250) {
        actor.create_schedules(batch.to_vec()).expect("create");
        seed_obsolete_due_rows(&engine, policy, due_ms, batch);
    }
    drop(actor);
    clock.advance(Duration::from_mins(2));

    // Act
    let restarted = start(&store, policy, &clock)
        .map(|actor| (actor.schedule_count(), actor.overdue_normalization_count()));

    // Assert
    assert_eq!(restarted, Ok((COUNT, COUNT as u64)));
}

#[test]
fn should_start_after_one_stalled_commit() {
    // Arrange
    let engine = create_test_engine_with_cfs(vec![FAMILY]);
    let store = ScheduleStore::new(engine.clone());
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let schedule = entry("schedule://acme/jobs/stall/run".to_string());
    let mut actor = start(&store, WritePolicy::Sync, &clock).expect("first start");
    actor
        .create_schedules(vec![schedule.clone()])
        .expect("create");
    seed_obsolete_due_rows(
        &engine,
        WritePolicy::Sync,
        clock.now_epoch_ms(),
        &[schedule],
    );
    drop(actor);
    store.stall_next_commit_for_tests();

    // Act
    let restarted = start(&store, WritePolicy::Sync, &clock).map(|actor| actor.schedule_count());

    // Assert
    assert_eq!(restarted, Ok(1));
    assert!(
        store
            .load_all(FAMILY.into())
            .expect("load")
            .obsolete_due_keys
            .is_empty(),
        "startup retries the stalled cleanup instead of failing or skipping it"
    );
}

/// Nothing reads due rows, so they are not worth an outage.
#[test]
fn should_start_when_obsolete_due_rows_cannot_be_deleted() {
    // Arrange
    let engine = create_test_engine_with_cfs(vec![FAMILY]);
    let store = ScheduleStore::new(engine.clone());
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let schedule = entry("schedule://acme/jobs/cleanup/run".to_string());
    let mut actor = start(&store, WritePolicy::Sync, &clock).expect("first start");
    actor
        .create_schedules(vec![schedule.clone()])
        .expect("create");
    seed_obsolete_due_rows(
        &engine,
        WritePolicy::Sync,
        clock.now_epoch_ms(),
        &[schedule],
    );
    drop(actor);
    store.fail_next_commit_for_tests();

    // Act
    let restarted = start(&store, WritePolicy::Sync, &clock).map(|actor| actor.schedule_count());

    // Assert
    assert_eq!(restarted, Ok(1));
}

/// One schedule, and one obsolete due row more than a cleanup batch holds.
fn store_with_two_cleanup_batches(clock: &Arc<MockClock>) -> ScheduleStore {
    let engine = create_test_engine_with_cfs(vec![FAMILY]);
    let store = ScheduleStore::new(engine.clone());
    let rows: Vec<_> = (0..=super::super::MAX_STARTUP_ROWS_PER_COMMIT)
        .map(|index| entry(format!("schedule://acme/jobs/cleanup-{index}/run")))
        .collect();
    start(&store, WritePolicy::Sync, clock)
        .expect("first start")
        .create_schedules(rows[..1].to_vec())
        .expect("create");
    seed_obsolete_due_rows(&engine, WritePolicy::Sync, clock.now_epoch_ms(), &rows);
    store
}

#[test]
fn should_fire_once_when_the_startup_cleanup_outcome_is_unknown() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let store = store_with_two_cleanup_batches(&clock);
    store.delay_next_commits_for_tests(1);
    let mut actor = start(&store, WritePolicy::Sync, &clock).expect("start");
    clock.advance(Duration::from_mins(1));

    // Act
    let reloads = [(); 2].map(|()| actor.reconcile_unknown_commit());
    let fires = [(); 2].map(|()| {
        clock.advance(Duration::from_millis(250));
        actor.claim_due_fires().len()
    });

    // Assert
    assert_eq!(reloads, [Ok(true), Ok(false)]);
    assert_eq!(actor.schedule_count(), 1);
    assert_eq!(fires, [1, 0]);
}

#[test]
fn should_finish_an_unknown_startup_cleanup_on_the_next_start() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let store = store_with_two_cleanup_batches(&clock);
    store.delay_next_commits_for_tests(1);
    let mut actor = start(&store, WritePolicy::Sync, &clock).expect("start");
    actor.reconcile_unknown_commit().expect("reload");
    drop(actor);
    let due_rows = || {
        let loaded = store.load_all(FAMILY.into()).expect("load");
        loaded.obsolete_due_keys.len()
    };
    let before_restart = due_rows();

    // Act
    start(&store, WritePolicy::Sync, &clock).expect("next start");

    // Assert
    assert_eq!((before_restart, due_rows()), (1, 0));
}
