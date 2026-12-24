//! A family that does not answer must not be counted as empty.

use super::routing_watch_and_admin::{
    encode_queue_send, new_queue_domain_sink, receive_queue_frame,
};
use super::*;

#[test]
fn should_not_report_an_empty_queue_while_its_family_is_busy() {
    // Arrange
    let family = RouteFamily::new(1);
    let router = Arc::new(Router::new());
    let sink = Arc::new(new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1, 2]),
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
    ));
    let inbox = RouteAddress::new(family, Route::new("inbox://session/2"));
    let mailbox = Arc::new(Mailbox::new(16));
    router.register(inbox.clone(), mailbox.clone());
    sink.deliver(Envelope::from_route(
        inbox,
        RouteAddress::new(family, Route::new("queue://inbound")),
        FrameContext::new(
            2,
            ChannelId::Pub,
            MessageType::new(200),
            encode_queue_send("queue://acme/jobs/emails", b"x"),
            family,
        ),
    ))
    .expect("send a queue message");
    receive_queue_frame(&mailbox, "send reply");
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(1);
    let blocked_sink = sink.clone();
    let blocked = std::thread::spawn(move || {
        blocked_sink.inspect_family_for_tests(family, move |_| {
            entered_tx.send(()).expect("report the block");
            release_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("release the family");
        });
    });
    entered_rx.recv().expect("family is busy");

    // Act
    let pending = sink.counts().pending;
    release_tx.send(()).expect("release the family");

    // Assert
    blocked.join().expect("blocked inspection");
    assert_eq!(pending, 1);
}

#[test]
fn should_count_stored_messages_after_a_restart_before_any_command() {
    // Arrange
    let family = RouteFamily::new(1);
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let router = Arc::new(Router::new());
    let first = new_queue_domain_sink(
        store.clone(),
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
    );
    let inbox = RouteAddress::new(family, Route::new("inbox://session/2"));
    let mailbox = Arc::new(Mailbox::new(16));
    router.register(inbox.clone(), mailbox.clone());
    first
        .deliver(Envelope::from_route(
            inbox,
            RouteAddress::new(family, Route::new("queue://inbound")),
            FrameContext::new(
                2,
                ChannelId::Pub,
                MessageType::new(200),
                encode_queue_send("queue://acme/jobs/emails", b"x"),
                family,
            ),
        ))
        .expect("send a queue message");
    receive_queue_frame(&mailbox, "send reply");
    drop(first);

    // Act
    let restarted = new_queue_domain_sink(
        store,
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );

    // Assert
    assert_eq!(restarted.counts().pending, 1);
}
