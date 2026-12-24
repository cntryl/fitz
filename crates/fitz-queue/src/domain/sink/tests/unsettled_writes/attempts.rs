//! Attempts of a RESERVE that storage did not confirm. No worker got its
//! messages.

use super::super::client_bench::*;
use super::broker::*;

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

/// Two workers get the message, which is the limit. The RESERVE between them
/// makes no difference.
#[test]
fn should_count_deliveries_before_and_after_a_reserve_without_confirmation() {
    // Arrange
    let results = [true, false].map(|lands| {
        let (bench, client) = bench_with_attempt_limit(2);
        let first = bench.lease(&client, "work");
        bench.nack(&client, &first, 0).expect("first NACK");
        reserve_without_confirmation(&bench, &client, lands);

        // Act
        let second = bench.reserve(&client, ROUTE).expect("RESERVE");
        let dead_letters = bench.sink.counts().dead_letters;
        if let Some(second) = second.first() {
            bench.nack(&client, second, 0).expect("second NACK");
        }
        (second.len(), dead_letters, bench.sink.counts().dead_letters)
    });

    // Assert
    assert_eq!(results, [(1, 0, 1); 2]);
}
