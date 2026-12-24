//! Counts, ages and metrics cover stored messages, each in one state.

use super::client_bench::*;
use super::*;
use crate::domain::{QueueActor, QueueAdminSnapshot};
use crate::testkit::clock::MockClock;

fn clocked_actor(state: &QueueFamilyState, key: &QueueKey, clock: &MockClock) -> QueueActor {
    QueueActor::with_clock(
        key.family,
        key.clone(),
        state.store.clone(),
        Box::new(clock.clone()),
        None,
        state.dedup_store.clone(),
    )
}

#[test]
fn should_keep_reporting_pending_messages_of_an_untouched_queue() {
    // Arrange
    let bench = Bench::new();
    let producer = bench.client(2);
    for _ in 0..10 {
        bench.call(&producer, ENQUEUE, encode_queue_send(ROUTE, b"x"));
    }
    assert_eq!(bench.sink.counts().pending, 10);

    // Act
    force_actor_idle(&bench.sink, ROUTE, bench.family);
    bench.sweep(1);

    // Assert
    assert!(bench.sink.actors_are_empty_for_tests());
    assert_eq!(bench.sink.counts().pending, 10, "all ten are still stored");
}

#[test]
fn should_report_stored_messages_after_a_restart_before_anyone_uses_the_queue() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let before = Bench::on(store.clone());
    let producer = before.client(2);
    before.call(&producer, ENQUEUE, encode_queue_send(ROUTE, b"now"));
    before.call(
        &producer,
        ENQUEUE,
        encode_queue_send_with_delay(ROUTE, b"later", 600),
    );
    drop(before);
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    let counts = Bench::on(store).sink.counts();

    // Assert
    assert_eq!((counts.ready, counts.delayed, counts.pending), (1, 1, 2));
    assert!(counts.oldest_stored_ready_age_seconds >= 1);
    assert!(counts.oldest_stored_waiting_age_seconds >= 1);
}

#[test]
fn should_keep_the_backlog_age_after_a_reload() {
    // Arrange
    let bench = Bench::new();
    let key = bench.key(ROUTE);

    // Act
    let (before, after) = bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let clock = MockClock::new();
            let mut actor = clocked_actor(state, &key, &clock);
            actor.handle_send_batch(&vec![(Bytes::from_static(b"x"), None); 5]);
            clock.advance(Duration::from_secs(3_600));
            let before = actor.admin_snapshot().oldest_message_age_seconds;
            drop(actor);
            let reloaded = clocked_actor(state, &key, &clock);
            (before, reloaded.admin_snapshot().oldest_message_age_seconds)
        });

    // Assert
    assert_eq!(before, 3_600);
    assert_eq!(after, before, "the same message is still the oldest");
}

fn snapshot_after(
    use_queue: impl FnOnce(&mut QueueActor, &MockClock) + Send + 'static,
) -> QueueAdminSnapshot {
    let bench = Bench::new();
    let key = bench.key(ROUTE);
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let clock = MockClock::new();
            let mut actor = clocked_actor(state, &key, &clock);
            use_queue(&mut actor, &clock);
            actor.admin_snapshot()
        })
}

#[test]
fn should_not_count_leased_messages_as_backlog_age() {
    // Arrange
    let lease_for_two_hours = |actor: &mut QueueActor, clock: &MockClock| {
        actor.handle_send(Bytes::from_static(b"x"), None);
        let _ = actor.handle_receive_for_session(7, 7_200, Some(1));
        clock.advance(Duration::from_secs(3_600));
    };

    // Act
    let snapshot = snapshot_after(lease_for_two_hours);

    // Assert
    assert_eq!(snapshot.messages_ready + snapshot.messages_delayed, 0);
    assert_eq!(snapshot.oldest_backlog_age_seconds, 0, "nothing is waiting");
    assert_eq!(
        snapshot.backlog_age_buckets,
        crate::control::admin::QueueAgeBuckets::default()
    );
}

#[test]
fn should_count_a_matured_delayed_message_once_after_recovery() {
    // Arrange
    let bench = Bench::new();
    let clock = bench.install_clocked_actor(ROUTE);
    let producer = bench.client(2);
    bench.call(
        &producer,
        ENQUEUE,
        encode_queue_send_with_delay(ROUTE, b"later", 5),
    );
    clock.advance(Duration::from_secs(6));
    let key = bench.key(ROUTE);

    // Act
    let (snapshot, left) = bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            let mut actor = clocked_actor(state, &key, &clock);
            let snapshot = actor.admin_snapshot();
            let crate::domain::QueueResponse::Received { messages } =
                actor.handle_receive_for_session(7, 30, Some(1))
            else {
                panic!("the matured message is ready");
            };
            actor.handle_ack_for_session(7, messages[0].id, messages[0].token);
            drop(actor);
            let left = clocked_actor(state, &key, &clock)
                .admin_snapshot()
                .messages_total;
            (snapshot, left)
        });

    // Assert
    assert_eq!(
        (
            snapshot.messages_ready,
            snapshot.messages_delayed,
            snapshot.messages_total
        ),
        (1, 0, 1),
        "ready, delayed, total"
    );
    assert_eq!(left, 0, "completing it leaves no delayed row");
}

/// Count one request with a fresh collector: failure, success, enqueue.
fn counted(message: u16, body: Bytes, prepare: impl FnOnce() + Send + 'static) -> (u16, [u64; 3]) {
    let bench = Bench::new();
    let client = bench.client(2);
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let metrics = crate::domain::QueueMetrics::new(collector.clone());
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            state.metrics = Some(metrics);
            prepare();
        });
    let reply = bench.call(&client, message, body);
    let counts = [
        "fitz_queue_failure_total",
        "fitz_queue_success_total",
        "fitz_queue_enqueue_total",
    ]
    .map(|name| collector.counter_get(name));
    (error_code(&reply), counts)
}

#[test]
fn should_count_an_enqueue_that_timed_out_as_a_failure() {
    // Arrange
    let time_out = || {
        crate::domain::actor::recovery_store::QueueStore::fail_next_commit_for_tests(
            cntryl_midge::MidgeError::Timeout("commit".into()),
        );
    };

    // Act
    let (code, counts) = counted(ENQUEUE, encode_queue_send(ROUTE, b"work"), time_out);

    // Assert
    assert_eq!(code, crate::wire::error_codes::queue::ERR_TIMEOUT);
    assert_eq!(counts, [1, 0, 0], "failure, success, enqueue");
}

#[test]
fn should_count_a_rejected_subscription_pattern_as_a_failure() {
    // Arrange
    let body = encode_queue_watch("queue://acme/jo*/emails");

    // Act
    let (code, counts) = counted(SUBSCRIBE, body, || {});

    // Assert
    assert_eq!(code, 4003);
    assert_eq!(counts, [1, 0, 0], "failure, success, enqueue");
}

#[test]
fn should_count_a_reached_subscription_limit_as_a_failure() {
    // Arrange
    let response = crate::domain::QueueResponse::SubscriptionLimit;

    // Act
    let is_failure = QueueFamilyState::queue_response_is_failure(&response);

    // Assert
    assert!(is_failure);
}
