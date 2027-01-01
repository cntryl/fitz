//! Startup must work for any set of definitions the broker accepted.

use super::*;
use cntryl_midge::{Engine, MemoryBudget, OpenOptions};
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

/// Storage in cloud mode with a small memory budget, which limits how large a
/// transaction can be.
pub(super) fn cloud_storage(memory_budget_mib: usize) -> (tempfile::TempDir, Arc<Engine>) {
    let directory = tempfile::tempdir().expect("tempdir");
    let options = OpenOptions::cloud_simulated(directory.path(), "schedule", "startup")
        .memory_budget(MemoryBudget::Bytes(memory_budget_mib * 1024 * 1024))
        .build()
        .expect("engine options");
    let engine = Arc::new(Engine::open(options).expect("open engine"));
    engine.create_column_family("cf_1").expect("family");
    (directory, engine)
}

/// Repeat `write` while storage refuses it because a flush has to finish first.
pub(super) fn when_accepted(mut write: impl FnMut() -> Result<(), String>) {
    let deadline = Instant::now() + Duration::from_mins(1);
    while let Err(error) = write() {
        assert!(Instant::now() < deadline, "{error}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn entry(route: String) -> ScheduleCreateEntry {
    ScheduleCreateEntry {
        route,
        cron: "* * * * *".to_string(),
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: Bytes::from(vec![7; 1024]),
    }
}

/// In cloud mode with a 32 MiB memory budget, store overdue definitions, `batch` at a
/// time, and restart. Returns how many
/// definitions the restart loaded and how many it moved forward.
fn restart_with_overdue_definitions(
    routes: Vec<String>,
    batch: usize,
) -> Result<(usize, u64), String> {
    let (_directory, engine) = cloud_storage(32);
    let store = ScheduleStore::new(engine);
    let policy = WritePolicy::CloudBuffered;
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = start(&store, policy, &clock).expect("first start");
    let entries: Vec<_> = routes.into_iter().map(entry).collect();
    for batch in entries.chunks(batch) {
        when_accepted(|| actor.create_schedules(batch.to_vec()).map(|_| ()));
    }
    drop(actor);
    clock.advance(Duration::from_mins(2));

    start(&store, policy, &clock)
        .map(|actor| (actor.schedule_count(), actor.overdue_normalization_count()))
}

/// Storage accepts at most 2 MiB per transaction here. The metadata rows
/// exceed that in total, so they need bounded transactions.
#[test]
fn should_restart_when_overdue_rows_exceed_one_transaction() {
    // Arrange
    let area = "a".repeat(1024);
    let routes: Vec<_> = (0..3_000)
        .map(|index| format!("schedule://acme/{area}/job-{index}/run"))
        .collect();

    // Act
    let restarted = restart_with_overdue_definitions(routes, 250);

    // Assert
    assert_eq!(restarted, Ok((3_000, 3_000)));
}

/// Storage counts each key of a transaction twice. The 2 MiB limit is therefore
/// about 240 rows with these routes, not a full batch of 512.
#[test]
fn should_restart_with_the_longest_routes_on_a_small_memory_budget() {
    // Arrange
    let routes: Vec<_> = (0..600)
        .map(|index| {
            let start = format!("schedule://acme/jobs/job-{index:03}-");
            format!("{start:x<4092}/run")
        })
        .collect();
    assert!(routes.iter().all(|route| route.len() == 4_096));

    // Act
    let restarted = restart_with_overdue_definitions(routes, 50);

    // Assert
    assert_eq!(restarted, Ok((600, 600)));
}

#[test]
fn should_start_after_one_stalled_commit() {
    // Arrange
    let store = ScheduleStore::new(create_test_engine_with_cfs(vec![FAMILY]));
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    start(&store, WritePolicy::Sync, &clock)
        .expect("first start")
        .create_schedules(vec![entry("schedule://acme/jobs/stall/run".to_string())])
        .expect("create");
    clock.advance(Duration::from_mins(2));
    store.stall_next_commit_for_tests();

    // Act
    let restarted = start(&store, WritePolicy::Sync, &clock).map(|actor| actor.schedule_count());

    // Assert
    assert_eq!(restarted, Ok(1));
    assert_eq!(
        store.load_all(FAMILY.into()).expect("load")[0].next_fire_ms,
        epoch_ms(2026, 6, 1, 9, 2, 0),
        "startup retries the stalled write instead of failing or skipping it"
    );
}
