//! Attempts of a RESERVE that storage did not confirm. No worker got its
//! messages.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;
use crate::domain::actor::read_faults::ReadFaults;

fn bench_with_attempt_limit(limit: u32) -> (Bench, Client) {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let limit = std::num::NonZeroU32::new(limit);
    let bench = Bench::configured(store, |sink| sink.with_max_attempts(limit));
    let client = bench.client(2);
    (bench, client)
}

/// The write of this RESERVE lands late, or never.
fn reserve_without_confirmation(bench: &Bench, client: &Client, lands: bool) {
    bench.delay_next_commit();
    assert_eq!(bench.reserve(client, ROUTE), Err(UNKNOWN));
    if !lands {
        bench.late_writes().reject();
    }
    bench.settle();
}

#[test]
fn should_deliver_a_message_after_many_reserves_without_confirmation() {
    // Arrange
    let (bench, client) = bench_with_attempt_limit(3);
    bench.enqueue(&client, ROUTE, "work").expect("ENQUEUE");
    for _ in 0..5 {
        reserve_without_confirmation(&bench, &client, true);
    }

    // Act
    let reserved = bench.reserve(&client, ROUTE);

    // Assert
    assert_eq!(bodies(&reserved), ["work"]);
    assert_eq!(bench.sink.counts().dead_letters, 0);
}

/// How often workers get the message until it is a dead letter.
fn deliveries(bench: &Bench, client: &Client) -> usize {
    let jobs = std::iter::from_fn(|| bench.reserve(client, ROUTE).expect("RESERVE").pop());
    jobs.inspect(|job| bench.nack(client, job, 0).expect("NACK"))
        .count()
}

#[test]
fn should_count_earlier_deliveries_after_a_reserve_without_confirmation() {
    // Arrange
    let left = [true, false].map(|lands| {
        let (bench, client) = bench_with_attempt_limit(3);
        let first = bench.lease(&client, "work");
        bench.nack(&client, &first, 0).expect("NACK");
        reserve_without_confirmation(&bench, &client, lands);

        // Act
        deliveries(&bench, &client)
    });

    // Assert
    assert_eq!(left, [2, 2]);
}

/// The attempt limit is two. A message has an undelivered attempt and is not
/// cached, as in a queue with very many messages.
fn bench_with_undelivered_attempt() -> (Bench, Client) {
    let (bench, client) = bench_with_attempt_limit(2);
    bench.enqueue(&client, ROUTE, "work").expect("ENQUEUE");
    reserve_without_confirmation(&bench, &client, true);
    let key = bench.key(ROUTE);
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let mut queue = state.actor_registry.get_mut(&key).expect("a loaded queue");
            queue.actor.forget_cached_records_for_tests();
        });
    (bench, client)
}

#[test]
fn should_not_count_an_undelivered_attempt_when_a_worker_reads_the_message() {
    // Arrange
    let (bench, client) = bench_with_undelivered_attempt();

    // Act
    let deliveries = deliveries(&bench, &client);

    // Assert
    assert_eq!(deliveries, 2);
}

/// After a RESERVE that could not read the message, a sweep looks at it first.
#[test]
fn should_not_count_an_undelivered_attempt_when_a_sweep_reads_the_message() {
    // Arrange
    let (bench, client) = bench_with_undelivered_attempt();
    let faults = ReadFaults {
        has_messages: |_| false,
        ..ReadFaults::NONE
    };
    bench.set_faults(faults);
    let unreadable = bench.reserve(&client, ROUTE);
    bench.set_faults(ReadFaults::NONE);
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(unreadable, Ok(Vec::new()));
    assert_eq!(deliveries(&bench, &client), 2);
}

/// The queue is read again twice: after the RESERVE, and after an ENQUEUE that
/// has nothing to do with the message.
#[test]
fn should_count_only_deliveries_when_the_queue_closes_a_second_time() {
    // Arrange
    let in_all = [0, 1].map(|deliveries_between| {
        let (bench, client) = bench_with_attempt_limit(2);
        bench.enqueue(&client, ROUTE, "work").expect("ENQUEUE");
        reserve_without_confirmation(&bench, &client, true);
        for _ in 0..deliveries_between {
            let job = bench.reserve(&client, ROUTE).expect("RESERVE").remove(0);
            bench.nack(&client, &job, 0).expect("NACK");
        }
        bench.delay_next_commit();
        bench.enqueue(&client, ROUTE, "lost").expect_err("late");
        bench.late_writes().reject();
        bench.settle();

        // Act
        deliveries_between + deliveries(&bench, &client)
    });

    // Assert
    assert_eq!(in_all, [2, 2]);
}
