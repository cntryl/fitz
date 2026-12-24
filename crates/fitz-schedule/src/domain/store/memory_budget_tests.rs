//! Reading stored schedules with less memory than they need.

use super::*;
use crate::domain::protocol::ScheduleDeliveryMode;
use bytes::Bytes;
use cntryl_midge::{Engine, MemoryBudget, OpenOptions};
use fitz_storage::domains::WritePolicy;
use std::path::Path;
use std::sync::Arc;

const SCHEDULES: usize = 500;

fn open(directory: &Path, budget_bytes: usize) -> Arc<Engine> {
    let options = OpenOptions::local(directory)
        .memory_budget(MemoryBudget::Bytes(budget_bytes))
        .build()
        .expect("build Midge options");
    Arc::new(Engine::open(options).expect("open Midge engine"))
}

/// Flush schedules with long routes, whose index is large, to one data file.
fn store_schedules(directory: &Path) {
    let engine = open(directory, 256 * 1024 * 1024);
    let family = engine
        .create_column_family("cf_1")
        .expect("create column family");
    let routes: Vec<_> = (0..SCHEDULES)
        .map(|index| format!("schedule://acme/jobs/{}{index:04}/run", "x".repeat(4_096)))
        .collect();
    let payload = Bytes::from(vec![7; 64 * 1024]);
    let items: Vec<_> = routes
        .iter()
        .map(|route| ScheduleInsert {
            route,
            cron: "* * * * *",
            delivery_mode: ScheduleDeliveryMode::Broadcast,
            payload: &payload,
            next_fire_ms: 60_000,
            last_fire_ms: None,
            executions_total: 0,
        })
        .collect();
    ScheduleStore::new(Arc::clone(&engine))
        .insert_batch(u64::from(family.id()), &items, WritePolicy::Sync)
        .expect("store schedules");
    engine.flush_cf(&family).expect("flush to a data file");
    Arc::into_inner(engine)
        .expect("the only engine handle")
        .shutdown(std::time::Duration::from_secs(10))
        .expect("shut the engine down");
}

#[test]
fn should_name_the_memory_setting_when_the_stored_schedules_do_not_fit() {
    // Arrange
    let directory = tempfile::tempdir().expect("create Midge directory");
    store_schedules(directory.path());
    let store = ScheduleStore::new(open(directory.path(), 4 * 1024 * 1024));

    // Act
    let error = store
        .load_all(1)
        .map(|loaded| loaded.schedules.len())
        .expect_err("the index does not fit")
        .to_string();

    // Assert
    assert!(error.contains("Resource limit"), "{error}");
    assert!(
        error.contains("FITZ_STORAGE_MEMORY_BUDGET_BYTES"),
        "{error}"
    );
}
