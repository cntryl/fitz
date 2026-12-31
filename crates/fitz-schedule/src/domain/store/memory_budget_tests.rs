//! Loading long Schedule routes within a storage memory budget.

use super::*;
use crate::domain::protocol::ScheduleDeliveryMode;
use bytes::Bytes;
use cntryl_midge::{Engine, Goal, MemoryBudget, OpenOptions, WorkloadProfile};
use fitz_storage::domains::WritePolicy;
use std::path::Path;
use std::sync::Arc;

fn open(directory: &Path, budget_bytes: usize) -> Arc<Engine> {
    let options = OpenOptions::local(directory)
        .goal(Goal::Throughput)
        .workload(WorkloadProfile::WriteHeavy)
        .memory_budget(MemoryBudget::Bytes(budget_bytes))
        .background_compaction(false)
        .build()
        .expect("build Midge options");
    Arc::new(Engine::open(options).expect("open Midge engine"))
}

/// Rewrite the same long routes in each file. A scan must merge all the
/// generations to recover the last definition of each schedule.
fn store_schedules(
    engine: Arc<Engine>,
    count: usize,
    payload_bytes: usize,
    generations: u64,
) -> Vec<String> {
    let family = engine
        .create_column_family("cf_1")
        .expect("create column family");
    let routes: Vec<_> = (0..count)
        .map(|index| format!("schedule://acme/jobs/{index:04}{}/run", "x".repeat(4_096)))
        .collect();
    let store = ScheduleStore::new(Arc::clone(&engine));
    let payload = Bytes::from(vec![7; payload_bytes]);
    for generation in 1..=generations {
        for batch in routes.chunks(8) {
            let items: Vec<_> = batch
                .iter()
                .map(|route| ScheduleInsert {
                    route,
                    cron: "* * * * *",
                    delivery_mode: ScheduleDeliveryMode::Broadcast,
                    payload: &payload,
                    next_fire_ms: generation * 60_000,
                    last_fire_ms: None,
                    executions_total: generation,
                })
                .collect();
            store
                .insert_batch(u64::from(family.id()), &items, WritePolicy::Sync)
                .expect("store schedules");
        }
        engine.flush_cf(&family).expect("flush to a data file");
    }
    drop(store);
    Arc::into_inner(engine)
        .expect("the only engine handle")
        .shutdown(std::time::Duration::from_secs(10))
        .expect("shut the engine down");
    routes
}

#[test]
fn should_reload_the_latest_schedules_at_the_write_budget_after_overlapping_flushes() {
    // Arrange
    const BUDGET: usize = 32 * 1024 * 1024;
    const GENERATIONS: u64 = 17;
    let directory = tempfile::tempdir().expect("create Midge directory");
    // Keep all 17 files overlapping. A scan holds a cursor in each of them, and
    // with keys this long the cursors alone need more than 20 MiB of budget.
    let routes = store_schedules(open(directory.path(), BUDGET), 48, 30_000, GENERATIONS);
    let store = ScheduleStore::new(open(directory.path(), BUDGET));

    // Act
    let loaded = store.load_all(1).expect("reload at the original budget");

    // Assert
    assert_eq!(loaded.schedules.len(), routes.len());
    for (schedule, route) in loaded.schedules.iter().zip(routes) {
        assert_eq!(schedule.route, route);
        assert_eq!(schedule.executions_total, GENERATIONS);
        assert_eq!(schedule.next_fire_ms, GENERATIONS * 60_000);
        assert_eq!(schedule.payload.len(), 30_000);
    }
}

#[test]
fn should_name_the_memory_setting_when_the_stored_schedules_do_not_fit() {
    // Arrange
    let directory = tempfile::tempdir().expect("create Midge directory");
    // One payload is larger than all the memory for reads.
    store_schedules(
        open(directory.path(), 256 * 1024 * 1024),
        1,
        4 * 1024 * 1024,
        1,
    );
    let store = ScheduleStore::new(open(directory.path(), 4 * 1024 * 1024));

    // Act
    let error = store
        .load_all(1)
        .map(|loaded| loaded.schedules.len())
        .expect_err("the stored schedules do not fit")
        .to_string();

    // Assert
    assert!(error.contains("Resource limit"), "{error}");
    assert!(error.contains("FITZ_STORAGE_MEMORY_BUDGET_MIB"), "{error}");
}
