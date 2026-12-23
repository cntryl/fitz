//! Who gets a publish, and what a publisher that asked for an answer is told.

use super::fixture::{job_for, wait_until, Fixture, ROUTE};
use super::*;
use crate::domain::sink::delivery_worker::{NoticeDeliveryWorker, NOTICE_BACKLOG_DELIVERIES};
use std::sync::atomic::{AtomicUsize, Ordering};

const BUSY: u16 = crate::wire::error_codes::notice::ERR_BUSY;

struct CountingSink(AtomicUsize);

impl MailboxSink for CountingSink {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

/// A session that accepts nothing until the returned sender is dropped.
fn blocked_session() -> (
    Arc<BlockingSink>,
    crossbeam_channel::Receiver<()>,
    impl Drop,
) {
    let (entered_tx, entered_rx) = crossbeam_channel::unbounded();
    let (release_tx, release_rx) = crossbeam_channel::unbounded::<()>();
    let sink = BlockingSink {
        entered: entered_tx,
        release: release_rx,
    };
    (Arc::new(sink), entered_rx, release_tx)
}

#[test]
fn should_reach_every_subscriber_of_a_very_large_audience() {
    // Arrange
    const SESSIONS: usize = 10_000;
    let fixture = Fixture::new();
    let audience = Arc::new(CountingSink(AtomicUsize::new(0)));
    for session in 0..SESSIONS {
        let session = 100 + u64::try_from(session).expect("session id");
        let _ = fixture.subscribe(session, ROUTE);
        fixture.connect(session, audience.clone());
    }

    // Act
    let answer = fixture.publish_acknowledged(ROUTE);
    let delivered = || audience.0.load(Ordering::Relaxed);
    wait_until("every attempt", || {
        delivered() + usize::try_from(fixture.dropped()).expect("drops") >= SESSIONS
    });

    // Assert
    assert_eq!(answer, Ok(()));
    assert_eq!((delivered(), fixture.dropped()), (SESSIONS, 0));
}

#[test]
fn should_answer_busy_when_no_subscriber_gets_an_acknowledged_publish() {
    // Arrange
    let fixture = Fixture::new();
    for session in [7, 8] {
        let _ = fixture.subscribe(session, ROUTE);
    }
    let (blocked, entered, release) = blocked_session();
    fixture.connect(7, blocked.clone());
    fixture.connect(8, blocked);
    fixture.publish(ROUTE, b"event");
    let first = entered.recv_timeout(Duration::from_secs(10));
    first.expect("the first delivery blocks");
    let _ = (0..NOTICE_BACKLOG_DELIVERIES)
        .take_while(|_| fixture.publish_acknowledged(ROUTE).is_ok())
        .count();
    let dropped_before = fixture.dropped();

    // Act
    let answer = fixture.publish_acknowledged(ROUTE);
    let dropped = fixture.dropped() - dropped_before;
    drop(release);
    wait_until("room in the backlog", || {
        fixture.publish_acknowledged(ROUTE).is_ok()
    });

    // Assert
    assert_eq!(answer, Err(BUSY));
    assert_eq!(dropped, 2, "one for each subscriber");
}

/// A retry would send the message again to the subscriber that has it.
#[test]
fn should_answer_success_when_only_some_subscribers_get_a_publish() {
    // Arrange
    let fixture = Fixture::new();
    let _ = fixture.subscribe(7, ROUTE);
    fixture.connect(7, Arc::new(FailingSink));
    let (healthy, _) = fixture.subscribe(8, ROUTE);

    // Act
    let answer = fixture.publish_acknowledged(ROUTE);
    let delivery = healthy.receiver().recv_timeout(Duration::from_secs(10));
    wait_until("the failed delivery", || fixture.dropped() > 0);

    // Assert
    assert_eq!(answer, Ok(()));
    assert!(delivery.is_ok());
    assert_eq!(fixture.dropped(), 1);
}

#[test]
fn should_answer_success_when_nobody_subscribes_to_an_acknowledged_publish() {
    // Arrange
    let fixture = Fixture::new();
    let _ = fixture.subscribe(7, "notice://acme/app/other");

    // Act
    let answer = fixture.publish_acknowledged(ROUTE);

    // Assert
    assert_eq!(answer, Ok(()));
    assert_eq!(fixture.dropped(), 0);
}

/// One publish is in progress, and the worker is blocked in it.
#[test]
fn should_refuse_a_publish_when_the_backlog_is_full() {
    // Arrange
    let family = RouteFamily::new(1);
    let address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let accepted_until_refused = |deliveries: usize, bytes: usize| {
        let router = Arc::new(Router::new());
        let (blocked, entered, release) = blocked_session();
        router.register(address.clone(), blocked);
        let worker = NoticeDeliveryWorker::spawn(router, family, None).expect("worker");
        let payload = Bytes::from(vec![0; bytes]);
        assert!(worker.accept(job_for(&address, 1, &payload)));
        entered
            .recv_timeout(Duration::from_secs(10))
            .expect("first delivery");
        let accepted = (0..100_000)
            .take_while(|_| worker.accept(job_for(&address, deliveries, &payload)))
            .count();
        drop(release);
        accepted
    };

    // Act
    let small = accepted_until_refused(NOTICE_BACKLOG_DELIVERIES / 4, 0);
    let oversized = accepted_until_refused(NOTICE_BACKLOG_DELIVERIES + 1, 0);
    let heavy = accepted_until_refused(1, 1024 * 1024);

    // Assert
    assert_eq!(small, 4);
    assert_eq!(oversized, 1, "an audience above the bound is still served");
    assert_eq!(heavy, 64);
}
