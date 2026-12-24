//! A queue is closed until storage has applied or rejected its late write.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;
use crate::domain::{MessageId, QueueActor};

const OTHER: &str = "queue://acme/jobs/reports";

/// A queue whose last ENQUEUE has no answer yet.
fn closed_bench() -> (Bench, Client) {
    let bench = Bench::new();
    let client = bench.client(2);
    bench.enqueue(&client, ROUTE, "early").expect("ENQUEUE");
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");
    (bench, client)
}

#[test]
fn should_deliver_an_enqueue_that_lands_after_its_time_is_up() {
    // Arrange
    let (bench, client) = closed_bench();
    bench.late_writes().land();
    bench.settle();

    // Act
    bench.enqueue(&client, ROUTE, "next").expect("ENQUEUE");
    let reserved = [(); 3].map(|()| bench.reserve(&client, ROUTE));

    // Assert
    let reserved: Vec<_> = reserved.iter().flat_map(bodies).collect();
    assert_eq!(reserved, ["early", "late", "next"]);
}

/// Whether it is empty is not certain before that.
#[test]
fn should_unload_an_empty_queue_only_after_it_opened() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.limit_empty_queues(0);
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");
    bench.late_writes().reject();
    bench.sweep(2);
    let while_closed = bench.sink.actor_count_for_tests();

    // Act
    bench.settle();

    // Assert
    assert_eq!((while_closed, bench.sink.actor_count_for_tests()), (1, 0));
}

#[test]
fn should_unload_other_empty_queues_while_one_is_closed() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.limit_empty_queues(1);
    use_queue(&bench, &client, ROUTE);
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");

    // Act
    use_queue(&bench, &client, OTHER);
    use_queue(&bench, &client, "queue://acme/jobs/mails");

    // Assert
    assert_eq!(bench.sink.actor_count_for_tests(), 2);
}

#[test]
fn should_refuse_to_change_a_queue_while_a_late_write_can_land() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let jobs = ["first", "second"].map(|body| bench.lease(&client, body));
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");

    // Act
    let answers = [
        bench.enqueue(&client, ROUTE, "next"),
        bench.complete(&client, &jobs[0]),
        bench.nack(&client, &jobs[1], 0),
        bench.reserve(&client, ROUTE).map(|_| ()),
    ];

    // Assert
    assert_eq!(answers, [Err(BUSY); 4]);
}

#[test]
fn should_accept_a_refused_request_after_the_late_write_landed() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let held = bench.lease(&client, "held");
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");
    bench.complete(&client, &held).expect_err("busy");

    // Act
    bench.settle();
    let completed = bench.complete(&client, &held);

    // Assert
    assert_eq!(completed, Ok(()));
}

#[test]
fn should_stay_closed_until_storage_works_again() {
    // Arrange
    let (bench, client) = closed_bench();
    bench.late_writes().get_stuck();

    // Act
    bench.settle();
    let while_stuck = bench.reserve(&client, ROUTE);
    bench.late_writes().recover();
    bench.settle();
    let afterwards = bench.reserve(&client, ROUTE);

    // Assert
    assert_eq!(while_stuck, Err(BUSY));
    assert_eq!(bodies(&afterwards), ["early"]);
}

#[test]
fn should_answer_waiting_workers_from_a_message_that_lands_late() {
    // Arrange
    let bench = Bench::new();
    let (producer, exact, wildcard) = (bench.client(2), bench.client(3), bench.client(4));
    bench.delay_next_commit();
    bench
        .enqueue(&producer, ROUTE, "first")
        .expect_err("no answer");
    bench.wait_for_job(&exact, ROUTE, 300);
    bench.wait_for_job(&wildcard, ANY, 300);
    let early = [&exact, &wildcard].map(|worker| worker.frames().len());

    // Act
    bench.settle();
    let first = exact.frames();
    bench
        .enqueue(&producer, ROUTE, "second")
        .expect("ENQUEUE after the late one");
    let second = wildcard.frames();

    // Assert
    assert_eq!(early, [0, 0], "both have to wait");
    assert_eq!(bodies(&jobs(&first[0], false)), ["first"]);
    assert_eq!(bodies(&jobs(&second[0], true)), ["second"]);
}

#[test]
fn should_notify_subscribers_of_a_message_that_lands_late() {
    // Arrange
    let bench = Bench::new();
    let (producer, subscriber) = (bench.client(2), bench.client(3));
    bench.call(&subscriber, SUBSCRIBE, encode_queue_watch(ANY));
    bench.delay_next_commit();
    bench
        .enqueue(&producer, ROUTE, "late")
        .expect_err("no answer");
    let early = subscriber.notified_routes();

    // Act
    bench.settle();

    // Assert
    assert_eq!(early, [""; 0], "nothing is certain yet");
    assert_eq!(subscriber.notified_routes(), [ROUTE]);
}

#[test]
fn should_serve_other_queues_to_a_wildcard_while_one_is_closed() {
    // Arrange
    let (bench, client) = closed_bench();
    bench.enqueue(&client, OTHER, "report").expect("ENQUEUE");

    // Act
    let reserved = bench.reserve(&client, ANY);

    // Assert
    assert_eq!(bodies(&reserved), ["report"]);
}

#[test]
fn should_not_tell_a_wildcard_worker_that_a_closed_queue_is_empty() {
    // Arrange
    let (bench, client) = closed_bench();

    // Act
    let matching = bench.reserve(&client, ANY);
    let not_matching = bench.reserve(&client, "queue://acme/other/*");

    // Assert
    assert_eq!(matching, Err(BUSY));
    assert_eq!(bodies(&not_matching), [""; 0]);
}

#[test]
fn should_not_end_a_wait_with_an_empty_answer_while_a_queue_is_closed() {
    // Arrange
    let (bench, client) = closed_bench();
    bench.wait_for_job(&client, ROUTE, 1);
    bench.wait_for_job(&client, ANY, 1);

    // Act
    std::thread::sleep(Duration::from_millis(1_100));
    bench.sweep(1);
    let answers = client.frames();

    // Assert
    let codes: Vec<_> = answers.iter().map(error_code).collect();
    assert_eq!(codes, [BUSY; 2]);
}

/// Earlier subscribers knew about the message already.
#[test]
fn should_notify_a_subscriber_that_came_while_the_queue_was_closed() {
    // Arrange
    let (bench, _client) = closed_bench();
    let subscriber = bench.client(3);
    bench.call(&subscriber, SUBSCRIBE, encode_queue_watch(ANY));
    let while_closed = subscriber.notified_routes();

    // Act
    bench.settle();

    // Assert
    assert_eq!(while_closed, [""; 0]);
    assert_eq!(subscriber.notified_routes(), [ROUTE]);
}

#[test]
fn should_keep_a_closed_queue_in_memory() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);

    // Act
    bench.sweep(2);
    let while_closed = bench.reserve(&client, ROUTE);
    bench.settle();
    let afterwards = bench.reserve(&client, ROUTE);

    // Assert
    assert_eq!(while_closed, Err(BUSY));
    assert_eq!(bodies(&afterwards), ["late"]);
}

#[test]
fn should_let_an_idle_queue_leave_memory_after_it_was_closed() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    bench.delay_next_commit();
    bench.enqueue(&client, ROUTE, "late").expect_err("late");
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);
    bench.sweep(2);

    // Act
    bench.settle();
    let key = bench.key(ROUTE);
    let is_in_memory = bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            state.actor_registry.is_warm(&key)
        });

    // Assert
    assert!(!is_in_memory);
    assert_eq!(bench.sink.counts().ready, 1);
}

#[test]
fn should_try_again_when_a_settled_queue_cannot_be_loaded() {
    // Arrange
    let bench = Bench::new();
    let (worker, other) = (bench.client(2), bench.client(3));
    let held = bench.lease(&worker, "held");
    bench.delay_next_commit();
    bench.enqueue(&other, ROUTE, "late").expect_err("late");
    bench.sink.inspect_family_for_tests(bench.family, |_| {
        QueueActor::fail_next_queue_load_for_tests();
    });

    // Act
    bench.settle();
    let after_failure = bench.reserve(&other, ROUTE);
    std::thread::sleep(Duration::from_millis(1_100));
    bench.sweep(1);
    let afterwards = bench.reserve(&other, ROUTE);
    let completed = bench.complete(&worker, &held);

    // Assert
    assert_eq!(after_failure, Err(BUSY));
    assert_eq!(bodies(&afterwards), ["late"]);
    assert_eq!(completed, Ok(()));
}

/// The first message was delivered as often as the new limit allows, so a
/// RESERVE has to move it to the dead letters before it gets the second one.
#[test]
fn should_not_call_a_queue_empty_when_moving_a_dead_letter_was_not_confirmed() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::on(store.clone());
    let producer = earlier.client(2);
    earlier.lease(&producer, "worn out");
    earlier.enqueue(&producer, ROUTE, "fresh").expect("ENQUEUE");
    let limit = std::num::NonZeroU32::new(1);
    let bench = Bench::configured(store, |sink| sink.with_max_attempts(limit));
    let client = bench.client(3);
    bench.delay_next_commit();

    // Act
    let while_closed = bench.reserve(&client, ROUTE);
    bench.settle();
    let afterwards = bench.reserve(&client, ROUTE);

    // Assert
    assert_eq!(while_closed, Err(BUSY));
    assert_eq!(bodies(&afterwards), ["fresh"]);
    assert_eq!(bench.sink.counts().dead_letters, 1);
}

#[test]
fn should_not_start_a_dead_letter_command_on_a_closed_queue() {
    // Arrange
    let (bench, _client) = closed_bench();
    let key = bench.key(ROUTE);
    let letter = MessageId::new(1);

    // Act
    let answers = [
        bench.sink.replay_dead_letter(&key, letter),
        bench.sink.purge_dead_letter(&key, letter),
    ];

    // Assert
    for answer in answers {
        let message = answer.expect_err("closed").to_string();
        assert!(message.contains("nothing changed"), "{message}");
    }
}
