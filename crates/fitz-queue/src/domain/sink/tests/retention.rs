use super::client_bench::*;
use super::*;
use crate::domain::{retention::QueueRetention, QueueActor};
use crate::testkit::clock::MockClock;

/// More than one request and the sweep before it clean up together.
const EXPIRED_BACKLOG: usize = 400;
const FIRST_LIVE_ID: u64 = EXPIRED_BACKLOG as u64 + 1;

#[test]
fn should_notify_a_watcher_after_an_empty_reserve_leaves_recovered_ready_heads() {
    // Arrange
    let (sink, family, mailbox) = parked_reserve_with_expired_backlog(true);
    let frames = mailbox.clone();
    sink.inspect_family_for_tests(family, move |state| {
        state.reservation_book.remove_session(17);
        let source = RouteAddress::new(family, Route::new("inbox://session/17"));
        let destination = RouteAddress::new(family, Route::new("queue://inbound"));
        let watch = FrameContext::new(
            17,
            ChannelId::Sub,
            MessageType::new(207),
            encode_queue_watch("queue://acme/jobs/expiry"),
            family,
        );
        state
            .deliver_envelope(&Envelope::from_route(
                source.clone(),
                destination.clone(),
                watch,
            ))
            .unwrap();
        while frames.receiver().try_recv().is_ok() {}
        let reserve = FrameContext::new(
            17,
            ChannelId::Sub,
            MessageType::new(202),
            encode_queue_reserve("queue://acme/jobs/expiry", 30, 1),
            family,
        );
        state
            .deliver_envelope(&Envelope::from_route(source, destination, reserve))
            .unwrap();
        let response = loop {
            let frame = receive_queue_frame(&frames, "empty bounded reserve");
            if frame.msg_type.as_u16() == 202 {
                break frame;
            }
        };
        assert_eq!(response.payload.as_ref(), &[0, 0, 0, 0, 0]);
        while frames.receiver().try_recv().is_ok() {}
    });

    // Act
    clean_up_expired_backlog(&sink, family);

    // Assert
    let notification = receive_queue_frame(&mailbox, "availability after bounded cleanup");
    assert_eq!(notification.msg_type.as_u16(), 209);
}

fn clean_up_expired_backlog(sink: &QueueDomain, family: RouteFamily) {
    for pass in 1..=8 {
        sink.inspect_family_for_tests(family, move |state| {
            state.sweep_idle_actors_at(Instant::now() + Duration::from_secs(pass));
        });
    }
}

fn parked_reserve_with_expired_backlog(cold: bool) -> (QueueDomain, RouteFamily, Arc<Mailbox>) {
    let family = RouteFamily::new(1);
    let route = "queue://acme/jobs/expiry";
    let router = Arc::new(Router::new());
    let mailbox = Arc::new(Mailbox::new(4));
    let inbox = RouteAddress::new(family, Route::new("inbox://session/17"));
    router.register(inbox.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    sink.inspect_family_for_tests(family, move |state| {
        let clock = MockClock::new();
        let key = QueueKey::from_route(family, &Route::new(route)).unwrap();
        let mut actor = QueueActor::with_clock(
            family,
            key.clone(),
            state.store.clone(),
            Box::new(clock.clone()),
            None,
            state.dedup_store.clone(),
        )
        .with_retention(QueueRetention {
            message_seconds: Some(3_600),
            dlq_seconds: None,
        });
        actor.handle_send_batch(&vec![(Bytes::new(), None); EXPIRED_BACKLOG]);
        actor.handle_send_with_ttl(
            Bytes::from_static(b"live"),
            None,
            std::num::NonZeroU32::new(2),
        );
        clock.advance(Duration::from_secs(3_601));
        if cold {
            drop(actor);
            actor = QueueActor::with_clock(
                family,
                key.clone(),
                state.store.clone(),
                Box::new(clock),
                None,
                state.dedup_store.clone(),
            );
        }
        state.actor_registry.insert_for_tests(&key, actor);
        state.settle_arrivals(Instant::now());
        let request = FrameContext::new(
            17,
            ChannelId::Sub,
            MessageType::new(202),
            encode_queue_reserve_wait(route, 30, 1, 30),
            family,
        );
        state
            .deliver_envelope(&Envelope::from_route(
                inbox,
                RouteAddress::new(family, Route::new("queue://inbound")),
                request,
            ))
            .unwrap();
        assert_eq!(state.reservation_book.pending_count(), 1);
    });

    (sink, family, mailbox)
}

#[test]
fn should_wake_a_parked_reserve_after_expired_ready_heads_are_cleaned() {
    // Arrange
    let (sink, family, mailbox) = parked_reserve_with_expired_backlog(false);

    // Act
    clean_up_expired_backlog(&sink, family);
    let pending =
        sink.inspect_family_for_tests(family, |state| state.reservation_book.pending_count());

    // Assert
    assert_eq!(pending, 0);
    let response = receive_queue_frame(&mailbox, "woken reserve");
    assert_eq!(receive_response_first_message(&response).0, FIRST_LIVE_ID);
}

#[test]
fn should_wake_a_parked_reserve_behind_recovered_expired_heads() {
    // Arrange
    let (sink, family, mailbox) = parked_reserve_with_expired_backlog(true);

    // Act
    clean_up_expired_backlog(&sink, family);
    let pending =
        sink.inspect_family_for_tests(family, |state| state.reservation_book.pending_count());

    // Assert
    assert_eq!(pending, 0);
    let response = receive_queue_frame(&mailbox, "woken reserve");
    assert_eq!(receive_response_first_message(&response).0, FIRST_LIVE_ID);
}

/// After a restart, a queue is loaded, left alone and unloaded before its ten
/// messages expire.
fn unloaded_backlog_that_expired() -> Bench {
    let left = Duration::from_secs(3);
    let one_hour_without_left = Duration::from_secs(60 * 60 - 3);
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let family = RouteFamily::new(1);
    let mut writer = QueueActor::with_clock(
        family,
        QueueKey::from_route(family, &Route::new(ROUTE)).expect("queue key"),
        store.clone(),
        Box::new(LateClock(one_hour_without_left)),
        None,
        crate::utils::idempotency::default_dedup_store(),
    );
    for _ in 0..10 {
        let one_hour = std::num::NonZeroU32::new(1);
        writer.handle_send_with_ttl(Bytes::from_static(b"old"), None, one_hour);
    }
    let written = Instant::now();
    drop(writer);

    let bench = Bench::on(store);
    let client = bench.client(2);
    // No message has this ID, so this only loads the queue.
    bench.call(&client, COMPLETE, encode_queue_ack(ROUTE, 999_999, 1));
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);
    bench.sweep(2);
    assert!(bench.sink.actors_are_empty_for_tests());
    assert_eq!(bench.sink.counts().ready, 10);

    std::thread::sleep((written + left + Duration::from_millis(100)) - Instant::now());
    bench.sweep(20);
    bench
}

#[test]
fn should_stop_counting_expired_messages_of_a_queue_that_left_memory() {
    // Arrange
    let expired = 0;

    // Act
    let bench = unloaded_backlog_that_expired();

    // Assert
    assert_eq!(bench.sink.counts().ready, expired);
}

#[test]
fn should_not_announce_a_queue_whose_messages_expired_after_it_left_memory() {
    // Arrange
    let bench = unloaded_backlog_that_expired();
    let watcher = bench.client(4);

    // Act
    bench.send(&watcher, SUBSCRIBE, encode_queue_watch(ANY));
    bench.sweep(3);

    // Assert
    assert_eq!(watcher.notified_routes(), Vec::<String>::new());
}

/// Loading a queue does not tell which of its ready messages have expired.
#[test]
fn should_finish_the_cleanup_of_expired_messages_when_the_queue_leaves_memory() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let bench = Bench::on(store.clone());
    let mut writer = QueueActor::with_clock(
        bench.family,
        bench.key(ROUTE),
        store,
        Box::new(LateClock(Duration::from_hours(2))),
        None,
        crate::utils::idempotency::default_dedup_store(),
    );
    for _ in 0..100 {
        let one_hour = std::num::NonZeroU32::new(1);
        writer.handle_send_with_ttl(Bytes::from_static(b"old"), None, one_hour);
    }
    drop(writer);
    let client = bench.client(2);
    // No message has this ID, so this only loads the queue.
    bench.call(&client, COMPLETE, encode_queue_ack(ROUTE, 999_999, 1));
    let loaded = bench.sink.counts().ready;
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);

    // Act
    bench.sweep(20);

    // Assert
    assert!(
        loaded > 32,
        "{loaded} messages are more than one pass removes"
    );
    assert_eq!(bench.sink.counts().ready, 0);
}
