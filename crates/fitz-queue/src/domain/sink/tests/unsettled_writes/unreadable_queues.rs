//! Queues that cannot be read share one schedule for the next attempts.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;
use crate::domain::QueueActor;

/// Another queue just took a second to fail, and the next load fails too.
fn fail_after_a_long_attempt(bench: &Bench) {
    bench.sink.inspect_family_for_tests(bench.family, |state| {
        let took = Duration::from_secs(1);
        let retries = &mut state.actor_registry.load_retries;
        retries.schedule(Instant::now(), took);
        QueueActor::fail_next_queue_load_for_tests();
    });
}

#[test]
fn should_not_open_an_unreadable_queue_before_its_turn() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");
    fail_after_a_long_attempt(&bench);
    bench.settle();
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(bench.reserve(&client, ROUTE), Err(BUSY));
}

#[test]
fn should_not_load_an_unreadable_queue_with_due_work_before_its_turn() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::on(store.clone());
    let request = encode_queue_send_with_delay(ROUTE, b"delayed", 1);
    earlier.call(&earlier.client(2), ENQUEUE, request);
    let bench = Bench::on(store);
    std::thread::sleep(Duration::from_millis(1_100));
    fail_after_a_long_attempt(&bench);
    bench.sweep(1);
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    bench.sweep(1);

    // Assert
    assert!(bench.sink.actors_are_empty_for_tests());
}
