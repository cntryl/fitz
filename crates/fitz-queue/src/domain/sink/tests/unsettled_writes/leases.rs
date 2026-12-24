//! What becomes of the leases of a queue after a write without an answer.

use super::super::client_bench::*;
use super::broker::*;
use std::time::Duration;

#[test]
fn should_not_lease_a_message_again_after_an_unrelated_enqueue_without_an_answer() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.enqueue(&other, ROUTE, "unrelated").expect_err("late");

    // Act
    bench.settle();
    let reserved = [(); 2].map(|()| bench.reserve(&other, ROUTE));

    // Assert
    assert_eq!(bodies(&reserved[0]), ["unrelated"]);
    assert_eq!(bodies(&reserved[1]), [""; 0], "{held:?} is still leased");
}

#[test]
fn should_complete_a_lease_that_is_older_than_a_write_without_an_answer() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.enqueue(&other, ROUTE, "unrelated").expect_err("late");
    bench.settle();

    // Act
    let completed = bench.complete(&worker, &held);

    // Assert
    assert_eq!(completed, Ok(()));
}

#[test]
fn should_keep_the_lease_when_a_complete_without_an_answer_was_rejected() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    let first = bench.complete(&worker, &held);
    bench.late_writes().reject();
    bench.settle();

    // Act
    let reserved = bench.reserve(&other, ROUTE);
    let second = bench.complete(&worker, &held);

    // Assert
    assert_eq!(first, Err(UNKNOWN));
    assert_eq!(bodies(&reserved), [""; 0]);
    assert_eq!(second, Ok(()));
}

#[test]
fn should_not_deliver_a_message_whose_complete_landed_late() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.complete(&worker, &held).expect_err("late");
    bench.late_writes().land();

    // Act
    bench.settle();
    let reserved = bench.reserve(&other, ROUTE);

    // Assert
    assert_eq!(bodies(&reserved), [""; 0]);
    assert_eq!(bench.sink.counts().inflight, 0);
}

#[test]
fn should_release_a_message_whose_nack_never_landed() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.nack(&worker, &held, 0).expect_err("late");
    bench.late_writes().reject();

    // Act
    bench.settle();
    let reserved = bench.reserve(&other, ROUTE);

    // Assert
    assert_eq!(bodies(&reserved), ["held"]);
}

#[test]
fn should_keep_the_delay_of_a_nack_that_landed_late() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.nack(&worker, &held, 300).expect_err("late");

    // Act
    bench.settle();
    let reserved = bench.reserve(&other, ROUTE);

    // Assert
    assert_eq!(bodies(&reserved), [""; 0]);
    assert_eq!(bench.sink.counts().delayed, 1);
}

#[test]
fn should_extend_a_lease_while_storage_has_a_late_write() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.extend(&worker, &held, 1).expect("shorten the lease");
    bench.delay_next_commit();
    bench.enqueue(&other, ROUTE, "unrelated").expect_err("late");

    // Act
    let extended = bench.extend(&worker, &held, 300);
    std::thread::sleep(Duration::from_millis(1_100));
    bench.settle();
    let completed = bench.complete(&worker, &held);

    // Assert
    assert_eq!((extended, completed), (Ok(()), Ok(())));
}

/// Let the idle time of the queue pass, and lose its index if it leaves
/// memory. Storage confirms nothing afterwards, so it cannot be loaded.
fn prevent_loading(bench: &Bench) {
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);
    bench.sweep(2);
    let store = &bench.sink.config.store;
    store.remove_index_for_tests(&bench.key(ROUTE));
    bench.late_writes().get_stuck();
}

/// EXTEND is busy although only this queue is closed. That is right only
/// because the lease ended: see the next test.
#[test]
fn should_refuse_to_extend_an_ended_lease_when_its_queue_cannot_be_loaded() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    let held = bench.lease(&worker, "held");
    bench.extend(&worker, &held, 1).expect("shorten the lease");
    std::thread::sleep(Duration::from_millis(1_100));
    prevent_loading(&bench);

    // Act
    let extended = bench.extend(&worker, &held, 300);

    // Assert
    assert_eq!((extended, bench.closed_count()), (Err(BUSY), 1));
}

/// A lease keeps its queue in memory, so nothing has to be loaded.
#[test]
fn should_extend_a_lease_of_an_idle_queue_that_could_not_be_loaded() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(2);
    let held = bench.lease(&worker, "held");
    prevent_loading(&bench);

    // Act
    let extended = bench.extend(&worker, &held, 300);

    // Assert
    assert_eq!((extended, bench.closed_count()), (Ok(()), 0));
}

#[test]
fn should_deliver_a_message_again_when_its_lease_ended_while_the_queue_was_closed() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.extend(&worker, &held, 1).expect("shorten the lease");
    bench.delay_next_commit();
    bench.enqueue(&other, ROUTE, "late").expect_err("late");
    bench.late_writes().reject();

    // Act
    std::thread::sleep(Duration::from_millis(1_100));
    bench.settle();
    let reserved = bench.reserve(&other, ROUTE);
    let completed = bench.complete(&worker, &held);

    // Assert
    assert_eq!(bodies(&reserved), ["held"]);
    completed.expect_err("the lease ended");
}

#[test]
fn should_release_the_leases_of_a_worker_that_leaves_while_the_queue_is_closed() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.enqueue(&other, ROUTE, "late").expect_err("late");
    bench.late_writes().reject();

    // Act
    bench.disconnect(&worker);
    bench.settle();
    let reserved = bench.reserve(&other, ROUTE);

    // Assert
    assert_eq!(bodies(&reserved), ["held"]);
}

#[test]
fn should_lease_a_message_once_after_a_reserve_without_an_answer() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    bench.enqueue(&worker, ROUTE, "job").expect("ENQUEUE");
    bench.delay_next_commit();
    let first = bench.reserve(&worker, ROUTE);
    bench.settle();

    // Act
    let reserved = [(); 2].map(|()| bench.reserve(&other, ROUTE));

    // Assert
    assert_eq!(first, Err(UNKNOWN));
    assert_eq!(bodies(&reserved[0]), ["job"]);
    assert_eq!(bodies(&reserved[1]), [""; 0]);
}

#[test]
fn should_deliver_a_message_once_when_returning_it_was_not_confirmed() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    bench.enqueue(&worker, ROUTE, "job").expect("ENQUEUE");
    bench.reserve_for(&worker, ROUTE, 1).expect("RESERVE");
    std::thread::sleep(Duration::from_millis(1_100));
    bench.delay_next_commit();

    // Act
    bench.sweep(1);
    let while_closed = bench.reserve(&other, ROUTE);
    bench.settle();
    let reserved = [(); 2].map(|()| bench.reserve(&other, ROUTE));

    // Assert
    assert_eq!(while_closed, Err(BUSY));
    assert_eq!(bodies(&reserved[0]), ["job"]);
    assert_eq!(bodies(&reserved[1]), [""; 0]);
}
