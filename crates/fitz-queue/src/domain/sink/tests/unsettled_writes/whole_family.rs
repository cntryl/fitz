//! A family with more closed queues than it closes separately.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;
use crate::domain::actor::read_faults::ReadFaults;

/// Most queues that a family closes separately.
const LIMIT: usize = 64;

fn route(queue: usize) -> String {
    format!("queue://acme/many/q{queue}")
}

/// Storage gets stuck while a message is sent to each of `queues` queues.
fn close_queues(bench: &Bench, client: &Client, queues: usize) {
    bench.late_writes().get_stuck();
    for queue in 0..queues {
        let answer = bench.enqueue(client, &route(queue), "late");
        assert_eq!(answer, Err(UNKNOWN), "queue {queue}");
    }
}

fn stuck_bench(queues: usize) -> (Bench, Client) {
    let bench = Bench::new();
    let client = bench.client(2);
    close_queues(&bench, &client, queues);
    (bench, client)
}

/// Storage works again, and the family has had time to go on.
fn open_family(bench: &Bench) {
    bench.late_writes().recover();
    bench.settle();
    bench.sweep(2);
}

/// What a client got from a RESERVE that waited, if it was answered.
fn waited_for(client: &Client, wildcard: bool) -> Option<Vec<String>> {
    let answer = jobs(client.frames().first()?, wildcard).expect("messages");
    Some(answer.into_iter().map(|job| job.body).collect())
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

/// The queue of the message was never closed itself.
#[test]
fn should_answer_a_worker_that_began_to_wait_while_the_family_was_closed() {
    // Arrange
    let answers = [ROUTE, ANY].map(|selector| {
        let bench = Bench::new();
        let (client, worker) = (bench.client(2), bench.client(3));
        bench.enqueue(&client, ROUTE, "work").expect("ENQUEUE");
        close_queues(&bench, &client, LIMIT + 1);
        bench.wait_for_job(&worker, selector, 300);
        bench.sweep(2);

        // Act
        open_family(&bench);
        waited_for(&worker, selector == ANY)
    });

    // Assert
    assert_eq!(answers, [(); 2].map(|()| Some(vec!["work".to_string()])));
}

#[test]
fn should_answer_a_waiting_worker_when_a_lease_ended_while_the_family_was_closed() {
    // Arrange
    let bench = Bench::new();
    let (client, holder, worker) = (bench.client(2), bench.client(3), bench.client(4));
    bench.lease(&holder, "held");
    bench.wait_for_job(&worker, ROUTE, 300);
    close_queues(&bench, &client, LIMIT + 1);
    bench.disconnect(&holder);
    bench.sweep(2);

    // Act
    open_family(&bench);

    // Assert
    assert_eq!(waited_for(&worker, false), Some(vec!["held".to_string()]));
}

#[test]
fn should_not_end_a_wait_with_an_empty_answer_while_the_family_is_closed() {
    // Arrange
    let bench = Bench::new();
    let (client, worker) = (bench.client(2), bench.client(3));
    bench.enqueue(&client, ROUTE, "work").expect("ENQUEUE");
    close_queues(&bench, &client, LIMIT + 1);
    bench.wait_for_job(&worker, ROUTE, 1);
    bench.wait_for_job(&worker, ANY, 1);
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    bench.sweep(1);
    let answers: Vec<_> = worker
        .frames()
        .iter()
        .map(|frame| jobs(frame, false))
        .collect();

    // Assert
    assert_eq!(answers, [Err(BUSY), Err(BUSY)]);
}

/// Store a message that expires in half a second.
fn store_expiring_message(bench: &Bench, route: &str) {
    let key = bench.key(route);
    let stored_before = Duration::from_hours(1) - Duration::from_millis(500);
    let mut actor = crate::domain::QueueActor::with_clock(
        key.family,
        key,
        bench.sink.config.store.clone(),
        Box::new(LateClock(stored_before)),
        None,
        bench.sink.config.dedup_store.clone(),
    );
    let one_hour = std::num::NonZeroU32::new(1);
    actor.handle_send_with_ttl(Bytes::from_static(b"old"), None, one_hour);
}

/// Both queues are only stored. Removing the expired message closes the
/// family, before the same sweep comes to the delayed one.
#[test]
fn should_return_a_delayed_message_that_was_due_when_the_family_closed() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::on(store.clone());
    let producer = earlier.client(2);
    let delayed = encode_queue_send_with_delay(ROUTE, b"delayed", 1);
    earlier.call(&producer, ENQUEUE, delayed);
    store_expiring_message(&earlier, "queue://acme/other/expiring");
    let bench = Bench::on(store);
    let (client, worker) = (bench.client(3), bench.client(4));
    close_queues(&bench, &client, LIMIT);
    bench.wait_for_job(&worker, ANY, 300);
    std::thread::sleep(Duration::from_millis(1_100));
    bench.sweep(1);
    let is_closed = bench.enqueue(&client, ROUTE, "refused");

    // Act
    open_family(&bench);

    // Assert
    assert_eq!(is_closed, Err(BUSY));
    assert_eq!(waited_for(&worker, true), Some(vec!["delayed".to_string()]));
}

#[test]
fn should_submit_no_due_work_while_the_family_is_closed() {
    // Arrange
    let bench = Bench::new();
    let (client, worker) = (bench.client(2), bench.client(3));
    bench.enqueue(&client, ROUTE, "held").expect("ENQUEUE");
    bench.reserve_for(&worker, ROUTE, 3).expect("RESERVE");
    close_queues(&bench, &client, LIMIT + 1);
    std::thread::sleep(Duration::from_millis(3_100));

    // Act
    bench.sweep(3);

    // Assert
    assert_eq!(bench.late_writes().queued(), LIMIT + 1);
}

/// The first queue gives a message. The second one closes the family, and the
/// inbox of the worker is full.
#[test]
fn should_release_an_undelivered_message_when_its_request_closed_the_family() {
    // Arrange
    let bench = Bench::new();
    let (client, worker) = (bench.client(2), bench.client_with_inbox(3, 1));
    for queue in ["queue://acme/jobs/first", "queue://acme/jobs/second"] {
        bench.enqueue(&client, queue, "work").expect("ENQUEUE");
    }
    close_queues(&bench, &client, LIMIT);
    bench.late_writes().recover();
    bench.late_writes().delay_after(1);
    let filler = Envelope::new(worker.inbox.clone(), 1_u8);
    worker.mailbox.sender().try_send(filler).expect("fill");

    // Act
    bench.send(&worker, RESERVE, encode_queue_reserve(ANY, 300, 8));
    let is_closed = bench.enqueue(&client, ROUTE, "refused");

    // Assert
    assert_eq!(is_closed, Err(BUSY));
    assert_eq!(bench.sink.counts().inflight, 0);
}

#[test]
fn should_give_the_first_message_to_a_worker_that_waits_on_a_new_name_in_a_closed_family() {
    // Arrange
    let (bench, client) = stuck_bench(LIMIT + 1);
    let worker = bench.client(3);
    bench.wait_for_job(&worker, ROUTE, 300);
    open_family(&bench);
    let early = waited_for(&worker, false);

    // Act
    bench.enqueue(&client, ROUTE, "first").expect("ENQUEUE");

    // Assert
    assert_eq!(early, None);
    assert_eq!(waited_for(&worker, false), Some(vec!["first".to_string()]));
}

/// The work of one sweep does not grow with the number of waiting workers.
#[test]
fn should_visit_one_batch_of_due_queues_in_the_sweep_after_an_opening() {
    // Arrange
    let bench = Bench::new();
    let (client, worker) = (bench.client(3), bench.client(4));
    let queues = bench.due_queues("due", 3 * LIMIT);
    close_queues(&bench, &client, LIMIT + 1);
    bench.store_queues(queues);
    for _ in 0..8 {
        bench.wait_for_job(&worker, ANY, 300);
    }
    let due = bench.sink.counts().delayed;
    bench.late_writes().recover();
    bench.sink.settle_unknown_writes();
    bench.sweep(1);
    let after_the_opening = bench.sink.counts().delayed;

    // Act
    bench.sweep(1);

    // Assert
    let visited = [
        due - after_the_opening,
        after_the_opening - bench.sink.counts().delayed,
    ];
    // A slow machine visits fewer.
    assert_eq!(due, 3 * LIMIT);
    assert!(
        visited.iter().all(|queues| (1..=LIMIT).contains(queues)),
        "{visited:?}"
    );
}

/// The family opened, and 126 wildcards look at more than a thousand ready
/// queues that none of them matches. `last` waits behind them.
fn bench_with_many_scans(last: &str) -> (Bench, Client) {
    let bench = Bench::new();
    let client = bench.client_with_inbox(2, 4_096);
    for queue in 0..1_024 {
        let route = format!("queue://acme/other/q{queue}");
        bench.enqueue(&client, &route, "other").expect("ENQUEUE");
    }
    close_queues(&bench, &client, LIMIT + 1);
    let mut workers: Vec<_> = (0..8).map(|index| bench.client(10 + index)).collect();
    for index in 0..126 {
        bench.wait_for_job(
            &workers[index / 16],
            &format!("queue://none/a{index}/*"),
            300,
        );
    }
    let worker = workers.remove(7);
    bench.wait_for_job(&worker, last, 300);
    bench.late_writes().recover();
    bench.settle();
    (bench, worker)
}

/// Each scan compares the names of all ready queues, so many scans take turns.
#[test]
fn should_spread_the_scans_of_many_waiting_workers_over_several_sweeps() {
    // Arrange
    let (bench, worker) = bench_with_many_scans("queue://acme/many/*");

    // Act
    let unfinished = [0, 1, 1, 1].map(|sweeps| {
        bench.sweep(sweeps);
        bench.sink.inspect_family_for_tests(bench.family, |state| {
            state.reservation_book.unfinished_scan_count()
        })
    });

    // Assert
    let finished = unfinished.windows(2).map(|counts| counts[0] - counts[1]);
    assert!(finished.max() <= Some(64), "{unfinished:?}");
    assert_eq!(unfinished[3], 0, "{unfinished:?}");
    assert_eq!(worker.frames().len(), 1);
}

#[test]
fn should_serve_an_exact_route_before_the_scans_of_many_waiting_workers_end() {
    // Arrange
    let (bench, worker) = bench_with_many_scans("queue://acme/other/q7");

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(worker.frames().len(), 1);
}

const STUCK_MESSAGES: ReadFaults = ReadFaults {
    has_messages: |key| key.area != "stuck" || key.resource == "last",
    ..ReadFaults::NONE
};

/// Two workers waited while the family was closed. The first one matches more
/// queues than one scan visits, and their messages cannot be read.
#[test]
fn should_serve_a_wildcard_behind_one_whose_scan_does_not_end() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    for queue in 0..LIMIT + 6 {
        let route = format!("queue://acme/stuck/q{queue}");
        bench.enqueue(&client, &route, "stuck").expect("ENQUEUE");
    }
    let route = "queue://acme/fine/q";
    bench.enqueue(&client, route, "fine").expect("ENQUEUE");
    bench.unload_queues();
    bench.set_faults(STUCK_MESSAGES);
    close_queues(&bench, &client, LIMIT + 1);
    let (first, second) = (bench.client(3), bench.client(4));
    bench.wait_for_job(&first, "queue://acme/stuck/*", 300);
    bench.wait_for_job(&second, "queue://acme/fine/*", 300);
    open_family(&bench);

    // Act
    bench.sweep(2);

    // Assert
    assert_eq!(waited_for(&first, true), None);
    assert_eq!(waited_for(&second, true), Some(vec!["fine".to_string()]));
}

/// The request looks at 64 queues, and each sweep at as many.
#[test]
fn should_continue_the_only_scan_in_every_sweep() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    for queue in 0..2 * LIMIT + 6 {
        let route = format!("queue://acme/stuck/q{queue}");
        bench.enqueue(&client, &route, "stuck").expect("ENQUEUE");
    }
    let route = "queue://acme/stuck/last";
    bench.enqueue(&client, route, "last").expect("ENQUEUE");
    bench.unload_queues();
    bench.set_faults(STUCK_MESSAGES);
    let worker = bench.client(3);
    bench.wait_for_job(&worker, "queue://acme/stuck/*", 300);

    // Act
    bench.sweep(2);

    // Assert
    assert_eq!(waited_for(&worker, true), Some(vec!["last".to_string()]));
}

/// The last sweep before the family closed had to stop behind the scan of the
/// first worker.
#[test]
fn should_serve_workers_in_the_order_of_arrival_when_a_family_opens() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.enqueue(&client, ROUTE, "only one").expect("ENQUEUE");
    close_queues(&bench, &client, LIMIT + 1);
    let (first, second) = (bench.client(3), bench.client(4));
    bench.wait_for_job(&first, ROUTE, 300);
    bench.wait_for_job(&second, ANY, 300);
    bench.sink.inspect_family_for_tests(bench.family, |state| {
        state.reservation_book.last_scan = Some(1);
    });

    // Act
    open_family(&bench);

    // Assert
    let served = [waited_for(&first, false), waited_for(&second, true)];
    assert_eq!(served, [Some(vec!["only one".to_string()]), None]);
}
