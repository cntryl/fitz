//! A family with more closed queues than it closes separately.

use super::super::client_bench::*;
use super::broker::*;

/// Most queues that a family closes separately.
const LIMIT: usize = 64;

fn route(queue: usize) -> String {
    format!("queue://acme/many/q{queue}")
}

/// Storage got stuck while a message was sent to each of `queues` queues.
fn stuck_bench(queues: usize) -> (Bench, Client) {
    let bench = Bench::new();
    let client = bench.client(2);
    bench.late_writes().get_stuck();
    for queue in 0..queues {
        let answer = bench.enqueue(&client, &route(queue), "late");
        assert_eq!(answer, Err(UNKNOWN), "queue {queue}");
    }
    (bench, client)
}

#[test]
fn should_submit_no_write_of_a_family_when_too_many_queues_are_closed() {
    // Arrange
    let (bench, client) = stuck_bench(LIMIT + 1);

    // Act
    let answers = [
        bench.enqueue(&client, ROUTE, "one more"),
        bench.reserve(&client, ROUTE).map(|_| ()),
        bench.reserve(&client, ANY).map(|_| ()),
    ];

    // Assert
    assert_eq!(answers, [Err(BUSY); 3]);
    assert_eq!(bench.late_writes().queued(), LIMIT + 1);
}

#[test]
fn should_keep_other_queues_open_when_the_limit_of_closed_queues_is_reached() {
    // Arrange
    let (bench, client) = stuck_bench(LIMIT);
    bench.late_writes().recover();

    // Act
    let answer = bench.enqueue(&client, ROUTE, "work");

    // Assert
    assert_eq!(answer, Ok(()));
}

#[test]
fn should_open_a_whole_family_once_storage_works_again() {
    // Arrange
    let (bench, client) = stuck_bench(LIMIT + 1);
    let worker = bench.client(3);
    bench.wait_for_job(&worker, "queue://acme/many/*", 300);
    bench.late_writes().recover();

    // Act
    bench.settle();
    let answer = bench.enqueue(&client, ROUTE, "work");
    let delivered = worker.frames();

    // Assert
    assert_eq!(answer, Ok(()));
    assert_eq!(bodies(&jobs(&delivered[0], true)), ["late"]);
    assert_eq!(bench.sink.counts().ready, LIMIT + 1);
}
