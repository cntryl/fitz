//! The age of the oldest message in queues that are only stored.

use super::client_bench::*;
use super::*;
use crate::domain::actor::stored_summary::StoredQueueSummary;
use crate::domain::sink::actor_registry::QueueActorRegistry;

fn summary(oldest_at_ms: u64) -> StoredQueueSummary {
    StoredQueueSummary {
        counts: crate::domain::QueueActorLiveCounts {
            ready: 1,
            ..Default::default()
        },
        oldest_ready_at_ms: Some(oldest_at_ms),
        oldest_waiting_at_ms: Some(oldest_at_ms),
        due_at_ms: None,
    }
}

fn key(index: usize) -> QueueKey {
    let route = Route::new(format!("queue://acme/jobs/queue-{index}"));
    QueueKey::from_route(RouteFamily::new(1), &route).expect("queue route")
}

/// Queues that are only stored, with the given times of their oldest message.
fn registry(oldest: impl IntoIterator<Item = u64>) -> QueueActorRegistry {
    let stored = oldest
        .into_iter()
        .enumerate()
        .map(|(index, at_ms)| (key(index), summary(at_ms)));
    QueueActorRegistry::new(
        None,
        crate::domain::retention::QueueRetention::default(),
        stored,
        fitz_core::observability::activity::Activity::default().register(RouteFamily::new(1)),
    )
}

fn read_time(queues: u64) -> Duration {
    let registry = registry(1..=queues);
    (0..9)
        .map(|_| {
            let started = Instant::now();
            for _ in 0..100 {
                std::hint::black_box(std::hint::black_box(&registry).oldest_stored_at_ms());
            }
            started.elapsed()
        })
        .min()
        .expect("measured")
}

/// Allowed growth: the read may be 20 times slower with 200 times the queues.
#[test]
fn should_read_the_oldest_stored_time_without_visiting_every_queue() {
    // Arrange
    let few = read_time(100);
    let many = read_time(20_000);

    // Act
    let ratio = many.as_secs_f64() / few.as_secs_f64();

    // Assert
    assert!(
        ratio < 20.0,
        "100: {few:?}, 20,000: {many:?}, ratio {ratio:.0}"
    );
}

#[test]
fn should_report_the_next_oldest_time_when_the_oldest_queue_is_loaded() {
    // Arrange
    let bench = Bench::new();
    let mut registry = registry([10, 20, 30]);

    // Act
    registry
        .with_actor(
            &key(0),
            &bench.sink.config.store,
            &bench.sink.config.dedup_store,
            |_| (),
        )
        .expect("load the queue");

    // Assert
    assert_eq!(registry.oldest_stored_at_ms(), (Some(20), Some(20)));
}

#[test]
fn should_keep_the_oldest_time_when_one_of_two_equally_old_queues_is_loaded() {
    // Arrange
    let bench = Bench::new();
    let mut registry = registry([10, 10, 30]);

    // Act
    registry
        .with_actor(
            &key(0),
            &bench.sink.config.store,
            &bench.sink.config.dedup_store,
            |_| (),
        )
        .expect("load the queue");

    // Assert
    assert_eq!(registry.oldest_stored_at_ms(), (Some(10), Some(10)));
}

#[test]
fn should_keep_the_oldest_time_when_a_queue_cannot_be_loaded() {
    // Arrange
    let bench = Bench::new();
    let mut registry = registry([10, 20]);
    crate::domain::QueueActor::fail_next_queue_load_for_tests();

    // Act
    let loaded = registry.with_actor(
        &key(0),
        &bench.sink.config.store,
        &bench.sink.config.dedup_store,
        |_| (),
    );

    // Assert
    assert!(loaded.is_err());
    assert_eq!(registry.oldest_stored_at_ms(), (Some(10), Some(10)));
}
