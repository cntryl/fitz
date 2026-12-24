//! Waiting workers and subscribers hear about every message that becomes
//! ready, once.

use super::client_bench::*;
use super::*;
use crate::domain::retention::QueueRetention;
use crate::testkit::clock::MockClock;

/// One worker holds two messages and lets the first lease expire while another
/// worker waits. `operation` is what the first worker does next.
fn waiter_reply(selector: &str, operation: impl FnOnce(&Bench, &Client, u64, u64)) -> Option<u32> {
    let bench = Bench::new();
    let clock = bench.install_clocked_actor(ROUTE);
    let worker = bench.client(2);
    let waiter = bench.client(3);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"first"));
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"second"));
    bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 10, 1));
    let second = bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 60, 1));
    let (id, token) = receive_response_first_message(&second);
    bench.send(
        &waiter,
        RESERVE,
        encode_queue_reserve_wait(selector, 30, 1, 30),
    );
    clock.advance(Duration::from_secs(11));
    operation(&bench, &worker, id, token);
    waiter.frames().first().map(receive_response_message_count)
}

#[test]
fn should_wake_a_waiting_reserve_when_a_sweep_returns_an_expired_lease() {
    // Arrange
    let sweep = |bench: &Bench, _: &Client, _, _| bench.sweep(1);

    // Act
    let reply = waiter_reply(ROUTE, sweep);

    // Assert
    assert_eq!(reply, Some(1));
}

#[test]
fn should_wake_a_waiting_reserve_when_a_complete_returns_an_expired_lease() {
    // Arrange
    let complete = |bench: &Bench, worker: &Client, id, token| {
        let reply = bench.call(worker, COMPLETE, encode_queue_ack(ROUTE, id, token));
        assert_eq!(reply.payload[0], 0, "second message completes");
    };

    // Act
    let reply = waiter_reply(ROUTE, complete);

    // Assert
    assert_eq!(reply, Some(1), "the first message is ready");
}

#[test]
fn should_wake_a_waiting_wildcard_reserve_when_a_complete_returns_an_expired_lease() {
    // Arrange
    let complete = |bench: &Bench, worker: &Client, id, token| {
        bench.call(worker, COMPLETE, encode_queue_ack(ROUTE, id, token));
    };

    // Act
    let reply = waiter_reply(ANY, complete);

    // Assert
    assert_eq!(reply, Some(1), "the first message is ready");
}

#[test]
fn should_wake_a_waiting_reserve_when_an_extend_returns_an_expired_lease() {
    // Arrange
    let extend = |bench: &Bench, worker: &Client, id, token| {
        let reply = bench.call(worker, EXTEND, encode_queue_extend(ROUTE, id, token, 60));
        assert_eq!(reply.payload[0], 0, "second message is extended");
    };

    // Act
    let reply = waiter_reply(ROUTE, extend);

    // Assert
    assert_eq!(reply, Some(1), "the first message is ready");
}

#[test]
fn should_wake_a_waiting_reserve_when_a_complete_promotes_a_delayed_message() {
    // Arrange
    let bench = Bench::new();
    let clock = bench.install_clocked_actor(ROUTE);
    let worker = bench.client(2);
    let waiter = bench.client(3);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"now"));
    let held = bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 60, 1));
    let (id, token) = receive_response_first_message(&held);
    bench.call(
        &worker,
        ENQUEUE,
        encode_queue_send_with_delay(ROUTE, b"later", 10),
    );
    bench.send(
        &waiter,
        RESERVE,
        encode_queue_reserve_wait(ROUTE, 30, 1, 30),
    );
    clock.advance(Duration::from_secs(11));

    // Act
    bench.call(&worker, COMPLETE, encode_queue_ack(ROUTE, id, token));

    // Assert
    assert_eq!(waiter.frames().len(), 1);
}

#[test]
fn should_wake_a_waiting_reserve_when_a_reserve_leaves_a_returned_message() {
    // Arrange
    let bench = Bench::new();
    let clock = bench.install_clocked_actor(ROUTE);
    let worker = bench.client(2);
    let waiter = bench.client(3);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"first"));
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"second"));
    bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 10, 2));
    bench.send(
        &waiter,
        RESERVE,
        encode_queue_reserve_wait(ROUTE, 30, 1, 30),
    );
    clock.advance(Duration::from_secs(11));

    // Act
    let taken = bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 30, 1));

    // Assert
    assert_eq!(receive_response_message_count(&taken), 1);
    let woken = waiter.frames();
    assert_eq!(woken.len(), 1);
    assert_ne!(
        receive_response_first_message(&woken[0]).0,
        receive_response_first_message(&taken).0,
        "each message goes to one worker"
    );
}

#[test]
fn should_give_each_message_to_the_reserve_that_waited_longest() {
    // Arrange
    let bench = Bench::new();
    let producer = bench.client(2);
    let waiters = [3, 4, 5].map(|session| bench.client(session));
    for (waiter, selector) in waiters.iter().zip([ANY, ROUTE, ANY]) {
        bench.send(
            waiter,
            RESERVE,
            encode_queue_reserve_wait(selector, 30, 1, 30),
        );
    }

    // Act
    bench.call(&producer, ENQUEUE, encode_queue_send(ROUTE, b"a"));
    bench.call(&producer, ENQUEUE, encode_queue_send(ROUTE, b"b"));

    // Assert
    let answered = waiters.each_ref().map(|waiter| waiter.frames().len());
    assert_eq!(answered, [1, 1, 0]);
}

#[test]
fn should_notify_a_new_subscriber_about_backlog_recovered_after_a_restart() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    before.call(
        &before.client(2),
        ENQUEUE,
        encode_queue_send(ROUTE, b"work"),
    );
    drop(before);
    let restarted = Bench::on(store);
    let worker = restarted.client(3);

    // Act
    restarted.call(&worker, SUBSCRIBE, encode_queue_watch(ROUTE));
    restarted.sweep(3);

    // Assert
    assert_eq!(worker.notified_routes(), [ROUTE]);
}

#[test]
fn should_notify_a_new_subscriber_about_backlog_nobody_touched_for_five_minutes() {
    // Arrange
    let bench = Bench::new();
    bench.call(&bench.client(2), ENQUEUE, encode_queue_send(ROUTE, b"work"));
    force_actor_idle(&bench.sink, ROUTE, bench.family);
    bench.sweep(1);
    assert!(bench.sink.actors_are_empty_for_tests());
    let worker = bench.client(3);

    // Act
    bench.call(&worker, SUBSCRIBE, encode_queue_watch(ROUTE));
    bench.sweep(3);

    // Assert
    assert_eq!(worker.notified_routes(), [ROUTE]);
}

#[test]
fn should_notify_a_subscriber_when_a_recovered_delayed_message_matures() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    before.call(
        &before.client(2),
        ENQUEUE,
        encode_queue_send_with_delay(ROUTE, b"later", 1),
    );
    drop(before);
    let restarted = Bench::on(store);
    let worker = restarted.client(3);
    restarted.call(&worker, SUBSCRIBE, encode_queue_watch(ROUTE));
    restarted.sweep(3);
    let early = worker.notified_routes();

    // Act
    std::thread::sleep(Duration::from_millis(1_200));
    restarted.sweep(3);

    // Assert
    assert_eq!(early, Vec::<String>::new());
    assert_eq!(worker.notified_routes(), [ROUTE]);
}

#[test]
fn should_spread_first_notifications_of_a_broad_pattern_over_several_sweeps() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    let producer = before.client(2);
    let mut expected: Vec<_> = (0..200)
        .map(|index| format!("queue://acme/jobs/q{index}"))
        .collect();
    for route in &expected {
        before.call(&producer, ENQUEUE, encode_queue_send(route, b"work"));
    }
    drop(before);
    let restarted = Bench::on(store);
    let worker = restarted.client(3);

    // Act
    restarted.call(&worker, SUBSCRIBE, encode_queue_watch(ANY));
    let at_once = worker.notified_routes();
    restarted.sweep(5);
    let later = worker.notified_routes();

    // Assert
    assert!(at_once.len() < 100, "{} at once", at_once.len());
    assert!(
        restarted.sink.actors_are_empty_for_tests(),
        "a subscription loads no queue"
    );
    let mut notified = [at_once, later].concat();
    notified.sort();
    expected.sort();
    assert_eq!(notified, expected);
}

#[test]
fn should_not_pile_up_first_notifications_of_removed_subscriptions() {
    // Arrange
    let bench = Bench::new();
    let producer = bench.client(2);
    for index in 0..100 {
        let route = format!("queue://acme/jobs/q{index}");
        bench.call(&producer, ENQUEUE, encode_queue_send(&route, b"work"));
    }
    let worker = bench.client(3);

    // Act
    for _ in 0..50 {
        bench.call(&worker, SUBSCRIBE, encode_queue_watch(ANY));
        worker.frames();
        bench.call(&worker, UNSUBSCRIBE, encode_queue_unwatch(ANY));
    }

    // Assert
    let unfinished = bench
        .sink
        .inspect_family_for_tests(bench.family, |state| state.initial_notifications.len());
    assert!(unfinished <= 1, "{unfinished} unfinished");
}

#[test]
fn should_finish_first_notifications_after_a_full_inbox_has_room_again() {
    // Arrange
    let bench = Bench::new();
    let producer = bench.client(2);
    for index in 0..10 {
        let route = format!("queue://acme/jobs/q{index}");
        bench.call(&producer, ENQUEUE, encode_queue_send(&route, b"work"));
    }
    let worker = bench.client_with_inbox(3, 4);
    bench.call(&worker, SUBSCRIBE, encode_queue_watch(ANY));

    // Act
    let mut notified = Vec::new();
    for _ in 0..5 {
        notified.extend(worker.notified_routes());
        bench.sweep(1);
    }

    // Assert
    notified.sort();
    let expected: Vec<_> = (0..10)
        .map(|index| format!("queue://acme/jobs/q{index}"))
        .collect();
    assert_eq!(notified, expected);
}

/// RESERVEs that still wait behind expired messages after some sweeps.
fn waiting_after_twenty_sweeps(selector: &str) -> usize {
    let bench = Bench::new();
    let worker = bench.client(17);
    let key = bench.key(ROUTE);
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let clock = MockClock::new();
            let build = || {
                crate::domain::QueueActor::with_clock(
                    key.family,
                    key.clone(),
                    state.store.clone(),
                    Box::new(clock.clone()),
                    None,
                    state.dedup_store.clone(),
                )
            };
            let mut actor = build().with_retention(QueueRetention {
                message_seconds: Some(3_600),
                dlq_seconds: None,
            });
            actor.handle_send_batch(&vec![(Bytes::new(), None); 400]);
            actor.handle_send_with_ttl(
                Bytes::from_static(b"live"),
                None,
                std::num::NonZeroU32::new(2),
            );
            clock.advance(Duration::from_secs(3_601));
            drop(actor);
            let recovered = build();
            state.actor_registry.insert_for_tests(&key, recovered);
            state.settle_arrivals(Instant::now());
        });
    bench.send(
        &worker,
        RESERVE,
        encode_queue_reserve_wait(selector, 30, 1, 30),
    );
    bench.sweep(20);
    bench
        .sink
        .inspect_family_for_tests(bench.family, |state| state.reservation_book.pending_count())
}

#[test]
fn should_wake_an_exact_reserve_behind_recovered_expired_messages() {
    // Arrange
    let selector = ROUTE;

    // Act
    let waiting = waiting_after_twenty_sweeps(selector);

    // Assert
    assert_eq!(waiting, 0);
}

#[test]
fn should_wake_a_wildcard_reserve_behind_recovered_expired_messages() {
    // Arrange
    let selector = ANY;

    // Act
    let waiting = waiting_after_twenty_sweeps(selector);

    // Assert
    assert_eq!(
        waiting, 0,
        "a live message is ready behind the expired ones"
    );
}

#[test]
fn should_wake_a_waiting_reserve_that_names_its_queue_without_a_scheme() {
    // Arrange
    let bench = Bench::new();
    let producer = bench.client(2);
    let waiter = bench.client(3);
    bench.send(
        &waiter,
        RESERVE,
        encode_queue_reserve_wait("acme/jobs/emails", 30, 1, 30),
    );

    // Act
    bench.call(
        &producer,
        ENQUEUE,
        encode_queue_send("queue:///acme/jobs/emails", b"x"),
    );

    // Assert
    let frames = waiter.frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(receive_response_message_count(&frames[0]), 1);
}

#[test]
fn should_refuse_a_zero_batch_reserve_instead_of_waiting() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);

    // Act
    let reply = bench.call(
        &client,
        RESERVE,
        encode_queue_reserve_wait(ROUTE, 30, 0, 300),
    );

    // Assert
    assert_eq!(error_code(&reply), 4008);
}

#[test]
fn should_not_repeat_notifications_while_reserves_wait() {
    // Arrange
    let bench = Bench::new();
    let client = bench.client(2);
    let subscriber = bench.client(3);
    bench.call(&subscriber, SUBSCRIBE, encode_queue_watch(ROUTE));
    bench.call(&client, ENQUEUE, encode_queue_send(ROUTE, b"x"));
    bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 30, 1));
    for selector in [ROUTE, ANY] {
        bench.send(
            &client,
            RESERVE,
            encode_queue_reserve_wait(selector, 30, 1, 300),
        );
    }

    // Act
    bench.sweep(20);

    // Assert
    assert_eq!(
        subscriber.notified_routes(),
        [ROUTE],
        "only for the message"
    );
}

/// How many messages are in each answer to a waiting RESERVE. The first message
/// is too large for any answer, and one write that moves it to the dead letters
/// fails.
fn answers_behind_an_oversized_message(selector: &str) -> Vec<u32> {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    let producer = before.client(2);
    before.call(&producer, ENQUEUE, encode_queue_send(ROUTE, &[7; 4_000]));
    before.call(&producer, ENQUEUE, encode_queue_send(ROUTE, b"live"));
    drop(before);
    let bench = Bench::with_message_limit(store, 2_000);
    let worker = bench.client(3);
    // No message has this ID, so this only loads the queue.
    bench.call(&worker, COMPLETE, encode_queue_ack(ROUTE, 999_999, 1));
    bench.sweep(3);
    bench.sink.inspect_family_for_tests(bench.family, |_| {
        crate::domain::actor::recovery_store::QueueStore::fail_next_commit_for_tests(
            cntryl_midge::MidgeError::NoSpace("one failed write".into()),
        );
    });
    bench.send(
        &worker,
        RESERVE,
        encode_queue_reserve_wait(selector, 30, 1, 300),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut answers = Vec::new();
    while answers.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        bench.sweep(1);
        answers.extend(worker.frames().iter().map(receive_response_message_count));
    }
    answers
}

#[test]
fn should_answer_a_waiting_exact_reserve_after_one_failed_dead_letter_write() {
    // Arrange
    let selector = ROUTE;

    // Act
    let answers = answers_behind_an_oversized_message(selector);

    // Assert
    assert_eq!(answers, [1]);
}

#[test]
fn should_answer_a_waiting_wildcard_reserve_after_one_failed_dead_letter_write() {
    // Arrange
    let selector = ANY;

    // Act
    let answers = answers_behind_an_oversized_message(selector);

    // Assert
    assert_eq!(answers, [1]);
}
