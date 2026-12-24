//! Queues that cannot be read, or only slowly.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;
use crate::domain::actor::read_faults::{take_loads, ReadFaults};

/// How long a failing load takes here. A pause of two seconds follows.
const SLOW: Duration = Duration::from_millis(200);

const ONLY_JOBS_CAN_BE_READ: ReadFaults = ReadFaults {
    load: |key| {
        if key.area == "jobs" {
            Ok(Duration::ZERO)
        } else {
            Err(SLOW)
        }
    },
    ..ReadFaults::NONE
};
const NOTHING_CAN_BE_READ: ReadFaults = ReadFaults {
    load: |_| Err(SLOW),
    ..ReadFaults::NONE
};

fn route(queue: usize) -> String {
    format!("queue://acme/many/q{queue}")
}

impl Bench {
    fn take_loads(&self) -> usize {
        self.sink
            .inspect_family_for_tests(self.family, |_| take_loads().len())
    }

    /// An ENQUEUE without confirmation closes the queue. Storage has settled it
    /// afterwards.
    fn close(&self, client: &Client, route: &str) {
        self.delay_next_commit();
        assert_eq!(self.enqueue(client, route, "late"), Err(UNKNOWN));
        self.sink.settle_unknown_writes();
    }

    /// Sweep like a running broker until `done` or for a minute at most.
    /// Returns how long it took.
    fn sweep_until(&self, mut done: impl FnMut(Duration) -> bool) -> Duration {
        let started = Instant::now();
        while !done(started.elapsed()) && started.elapsed() < Duration::from_mins(1) {
            self.sweep(1);
            std::thread::sleep(Duration::from_millis(50));
        }
        started.elapsed()
    }
}

/// Closed queues that can be read again, but with these faults.
fn bench_with_closed_queues(queues: usize, faults: ReadFaults) -> Bench {
    let bench = Bench::new();
    let client = bench.client(2);
    bench.late_writes().get_stuck();
    for queue in 0..queues {
        assert_eq!(bench.enqueue(&client, &route(queue), "late"), Err(UNKNOWN));
    }
    bench.set_faults(faults);
    bench.take_loads();
    bench.late_writes().recover();
    bench.sink.settle_unknown_writes();
    bench
}

/// Stored queues with a delayed message that is due.
fn bench_with_due_queues(queues: usize) -> Bench {
    let bench = Bench::new();
    bench.store_queues(bench.due_queues("many", queues));
    bench
}

#[test]
fn should_make_few_attempts_while_no_queue_can_be_read() {
    // Arrange
    let bench = bench_with_closed_queues(64, NOTHING_CAN_BE_READ);

    // Act
    bench.sweep_until(|elapsed| elapsed > Duration::from_secs(5));

    // Assert
    let loads = bench.take_loads();
    assert!((1..=3).contains(&loads), "{loads} attempts");
}

#[test]
fn should_open_all_queues_after_one_pause_when_storage_recovers() {
    // Arrange
    let bench = bench_with_closed_queues(64, NOTHING_CAN_BE_READ);
    bench.sweep_until(|elapsed| elapsed > Duration::from_secs(3));
    let closed = bench.closed_count();
    bench.set_faults(ReadFaults::NONE);

    // Act
    let took = bench.sweep_until(|_| bench.closed_count() == 0);

    // Assert
    assert_eq!(closed, 64);
    assert!(took < Duration::from_secs(15), "{took:?}");
}

#[test]
fn should_open_a_queue_at_once_while_another_one_stays_unreadable() {
    // Arrange
    let bench = bench_with_closed_queues(1, ONLY_JOBS_CAN_BE_READ);
    let client = bench.client(3);
    let mut attempts = 0;
    bench.sweep_until(|_| {
        attempts += bench.take_loads();
        attempts == 2
    });
    bench.close(&client, ROUTE);

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(bodies(&bench.reserve(&client, ROUTE)), ["late"]);
    assert_eq!(bench.closed_count(), 1);
}

#[test]
fn should_serve_requests_between_reads_when_many_queues_open_slowly() {
    // Arrange
    let faults = ReadFaults {
        load: |_| Ok(Duration::from_millis(100)),
        ..ReadFaults::NONE
    };
    let bench = bench_with_closed_queues(12, faults);

    // Act
    let closed = [(); 12].map(|()| {
        bench.sweep(1);
        bench.closed_count()
    });

    // Assert
    assert!((9..12).contains(&closed[0]), "{closed:?}");
    assert_eq!(closed[11], 0, "{closed:?}");
}

#[test]
fn should_not_open_an_unreadable_queue_before_its_turn() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.close(&client, ROUTE);
    bench.set_faults(NOTHING_CAN_BE_READ);
    bench.sweep(1);
    bench.set_faults(ReadFaults::NONE);

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(bench.reserve(&client, ROUTE), Err(BUSY));
}

#[test]
fn should_not_load_an_unreadable_queue_with_due_work_before_its_turn() {
    // Arrange
    let bench = bench_with_due_queues(2);
    bench.set_faults(NOTHING_CAN_BE_READ);
    bench.sweep(1);
    bench.set_faults(ReadFaults::NONE);

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(bench.take_loads(), 1);
}

/// A request does not wait for the turn of its queue.
#[test]
fn should_read_the_other_queues_when_a_request_finds_that_storage_works() {
    // Arrange
    let bench = bench_with_due_queues(2);
    let client = bench.client(3);
    bench.set_faults(NOTHING_CAN_BE_READ);
    let answer = bench.reserve(&client, &route(0));
    bench.sweep(1);
    bench.set_faults(ReadFaults::NONE);
    let before = bench.sink.counts().delayed;

    // Act
    let served = bench.reserve(&client, &route(0));
    bench.sweep(1);

    // Assert
    assert_eq!((answer, before), (Err(UNKNOWN), 2));
    assert_eq!(bodies(&served), ["delayed"]);
    assert_eq!(bench.sink.counts().delayed, 0);
}

/// Its new index was not confirmed, so it is closed. That is no failed read.
#[test]
fn should_not_pause_after_a_queue_that_closed_while_loading() {
    // Arrange
    let bench = bench_with_due_queues(2);
    let store = &bench.sink.config.store;
    store.remove_index_for_tests(&bench.key(&route(0)));
    bench.delay_next_commit();

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(bench.closed_count(), 1);
    assert_eq!(bench.sink.counts().delayed, 1);
}

/// The first queue closed again, but storage could read it.
#[test]
fn should_end_the_pause_when_a_queue_closes_while_loading() {
    // Arrange
    let bench = bench_with_due_queues(2);
    let client = bench.client(2);
    bench.set_faults(NOTHING_CAN_BE_READ);
    bench.sweep(1);
    bench.set_faults(ReadFaults::NONE);
    let store = &bench.sink.config.store;
    store.remove_index_for_tests(&bench.key(&route(0)));
    bench.delay_next_commit();

    // Act
    let refused = bench.reserve(&client, &route(0));
    bench.sweep(1);

    // Assert
    assert_eq!(refused, Err(BUSY));
    assert_eq!(bench.sink.counts().delayed, 1);
}

/// A request asked for the queue before its delayed message came due.
#[test]
fn should_read_an_unreadable_queue_once_between_two_pauses() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let request = encode_queue_send_with_delay(ROUTE, b"delayed", 1);
    bench.call(&client, ENQUEUE, request);
    bench.unload_queues();
    bench.set_faults(NOTHING_CAN_BE_READ);
    bench.reserve(&client, ROUTE).expect_err("cannot be read");
    bench.take_loads();

    // Act
    bench.sweep_until(|elapsed| elapsed > Duration::from_secs(3));

    // Assert
    let loads = bench.take_loads();
    assert!((1..=2).contains(&loads), "{loads} attempts");
}

#[test]
fn should_serve_requests_between_reads_when_many_queues_are_due() {
    // Arrange
    let bench = bench_with_due_queues(12);
    bench.set_faults(ReadFaults {
        load: |_| Ok(Duration::from_millis(100)),
        ..ReadFaults::NONE
    });

    // Act
    bench.sweep(1);

    // Assert
    let delayed = bench.sink.counts().delayed;
    assert!((9..12).contains(&delayed), "{delayed}");
}

/// The rotation visits 64 queues, and this one is behind them.
#[test]
fn should_do_the_due_work_of_a_loaded_queue_during_a_pause() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    for queue in 0..64 {
        let route = format!("queue://acme/jobs/q{queue}");
        bench.enqueue(&client, &route, "ready").expect("ENQUEUE");
    }
    let request = encode_queue_send_with_delay(ROUTE, b"delayed", 1);
    bench.call(&client, ENQUEUE, request);
    bench.close(&client, &route(0));
    bench.set_faults(NOTHING_CAN_BE_READ);
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!((bench.closed_count(), bench.sink.counts().delayed), (1, 0));
}

#[test]
fn should_not_read_a_stored_queue_while_the_family_is_closed() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.enqueue(&client, ROUTE, "stored").expect("ENQUEUE");
    bench.unload_queues();
    bench.set_faults(NOTHING_CAN_BE_READ);
    bench.reserve(&client, ROUTE).expect_err("unreadable");
    bench.set_faults(ReadFaults::NONE);
    let next = |bench: &Bench| {
        bench.sink.inspect_family_for_tests(bench.family, |state| {
            let next = state.actor_registry.next_to_read(Instant::now(), 0);
            next.map(|key| key.area.clone())
        })
    };
    let before = next(&bench);

    // Act
    bench.late_writes().get_stuck();
    for queue in 0..65 {
        assert_eq!(bench.enqueue(&client, &route(queue), "late"), Err(UNKNOWN));
    }

    // Assert
    assert_eq!((before, next(&bench)), (Some("jobs".to_string()), None));
}
