//! Loading a queue can write its index again, and that can go unconfirmed.

use super::super::client_bench::*;
use super::broker::*;

/// A broker on a stored queue whose index is gone.
fn bench_without_index(bodies: &[&str]) -> (Bench, Client) {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let producer = Bench::on(store.clone());
    let client = producer.client(2);
    for body in bodies {
        producer.enqueue(&client, ROUTE, body).expect("ENQUEUE");
    }
    let bench = Bench::on(store.clone());
    let store = &bench.sink.config.store;
    store.remove_index_for_tests(&bench.key(ROUTE));
    let client = bench.client(3);
    (bench, client)
}

#[test]
fn should_not_use_a_queue_whose_new_index_was_not_confirmed() {
    // Arrange
    let (bench, client) = bench_without_index(&["first", "second"]);
    bench.delay_next_commit();

    // Act
    let answers = [(); 2].map(|()| bench.reserve(&client, ROUTE));

    // Assert
    assert_eq!(answers, [Err(BUSY), Err(BUSY)]);
    assert_eq!(bench.late_writes().queued(), 1);
}

#[test]
fn should_offer_a_queue_again_after_its_new_index_was_settled() {
    // Arrange
    let (bench, client) = bench_without_index(&["first"]);
    bench.delay_next_commit();
    bench.reserve(&client, ROUTE).expect_err("busy");
    let while_closed = bench.reserve(&client, ANY);

    // Act
    bench.settle();
    let afterwards = bench.reserve(&client, ANY);

    // Assert
    assert_eq!(while_closed, Err(BUSY));
    assert_eq!(bodies(&afterwards), ["first"]);
}
