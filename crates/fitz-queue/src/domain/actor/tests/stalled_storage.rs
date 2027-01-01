//! Due work while storage refuses writes because of memory pressure.

use super::storage_admission::storage_under_pressure;
use crate::domain::actor::recovery_store::{QueueStore, QueueTransactionMode};
use crate::domain::actor::QUEUE_STORAGE_RETRY_BACKOFF;
use crate::domain::{QueueActor, QueueKey, QueueResponse};
use crate::testkit::clock::MockClock;
use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteFamily};
use std::time::{Duration, Instant};

const LEASES: usize = 20;

struct Stalled {
    engine: std::sync::Arc<cntryl_midge::Engine>,
    queue: u32,
    pressure: u32,
    actor: QueueActor,
    clock: MockClock,
}

/// A queue whose leases expired while storage is known to be stalled.
fn queue_with_expired_leases_on_stalled_storage() -> Stalled {
    let (engine, queue, pressure) = storage_under_pressure();
    engine
        .drop_column_family_discarding_unflushed(pressure)
        .expect("start without pressure");
    refresh_memory_accounting(&engine, "before");
    let family = RouteFamily::new(queue);
    let clock = MockClock::new();
    let store = QueueStore::new(engine.clone());
    let mut actor = QueueActor::with_clock(
        family,
        QueueKey::from_route(family, &Route::new("queue://acme/jobs/emails")).expect("queue key"),
        store.clone(),
        Box::new(clock.clone()),
        None,
        crate::utils::idempotency::default_dedup_store(),
    );
    actor.handle_send_batch(&vec![(Bytes::from_static(b"x"), None); LEASES]);
    let QueueResponse::Received { messages } =
        actor.handle_receive_for_session(7, 10, Some(LEASES))
    else {
        panic!("reserve all");
    };
    assert_eq!(messages.len(), LEASES);

    let pressure = engine
        .create_column_family("pressure-again")
        .expect("pressure family")
        .id();
    let mut fill = engine
        .begin_tx(pressure, cntryl_midge::TransactionMode::ReadWrite)
        .expect("pressure transaction");
    fill.put(b"pressure".to_vec(), vec![7; 256 * 1024], None)
        .expect("stage pressure");
    fill.commit(cntryl_midge::WriteOptions::buffered())
        .expect("fill memory");
    let mut write = store
        .begin(queue, QueueTransactionMode::ReadWrite)
        .expect("transaction");
    write
        .put(b"seed".to_vec(), b"seed".to_vec(), None)
        .expect("stage write");
    write
        .commit_with_pressure_wait(Duration::from_millis(20))
        .expect_err("storage is stalled");
    clock.advance(Duration::from_secs(11));
    // The next pass tries storage again.
    std::thread::sleep(store.due_work_pause());

    Stalled {
        engine,
        queue,
        pressure,
        actor,
        clock,
    }
}

fn refresh_memory_accounting(engine: &cntryl_midge::Engine, name: &str) {
    let family = engine.create_column_family(name).expect("refresh family");
    let mut refresh = engine
        .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadWrite)
        .expect("refresh transaction");
    refresh
        .put(b"refresh".to_vec(), b"refresh".to_vec(), None)
        .expect("stage refresh");
    refresh
        .commit(cntryl_midge::WriteOptions::buffered())
        .expect("refresh memory accounting");
}

#[test]
fn should_not_wait_for_each_expired_lease_while_storage_is_stalled() {
    // Arrange
    let mut stalled = queue_with_expired_leases_on_stalled_storage();

    // Act
    let started = Instant::now();
    stalled.actor.process_due_work();
    let elapsed = started.elapsed();

    // Assert
    assert!(elapsed < Duration::from_secs(20), "{elapsed:?}");
    assert_eq!(stalled.actor.live_counts().inflight, LEASES);
}

#[test]
fn should_return_all_expired_leases_after_storage_recovers() {
    // Arrange
    let mut stalled = queue_with_expired_leases_on_stalled_storage();
    stalled.actor.process_due_work();
    assert_eq!(stalled.actor.live_counts().inflight, LEASES);
    stalled
        .engine
        .drop_column_family_discarding_unflushed(stalled.pressure)
        .expect("release pressure");
    refresh_memory_accounting(&stalled.engine, "after");
    assert!(stalled
        .engine
        .wait_for_write_stall_clear(stalled.queue, Duration::from_secs(5))
        .expect("check Queue admission"));

    // Act
    // A 1 ms probe can time out even when storage accepts writes. Follow
    // the actor's wakeups so a missed probe must leave a retry scheduled.
    let deadline = Instant::now() + Duration::from_secs(5);
    while stalled.actor.live_counts().inflight > 0 {
        let retry_in = stalled
            .actor
            .next_due_in()
            .expect("leases still need a retry");
        if Instant::now() + retry_in > deadline {
            break;
        }
        std::thread::sleep(retry_in);
        stalled.clock.advance(QUEUE_STORAGE_RETRY_BACKOFF);
        stalled.actor.process_due_work();
    }

    // Assert
    let counts = stalled.actor.live_counts();
    assert_eq!(
        counts.ready, LEASES,
        "remaining inflight: {}",
        counts.inflight
    );
    assert_eq!(counts.inflight, 0);
}

#[test]
fn should_pause_the_due_work_of_all_queues_after_one_found_storage_stalled() {
    // Arrange
    let mut stalled = queue_with_expired_leases_on_stalled_storage();
    let other_queue = stalled.actor.persistence.store.clone();
    let paused_before = other_queue.due_work_is_paused();

    // Act
    stalled.actor.process_due_work();

    // Assert
    assert!(!paused_before);
    assert!(other_queue.due_work_is_paused());
}
