//! Who gets a publish, and what a publisher that asked for an answer is told.

use super::fixture::{job_for, wait_until, Fixture, ROUTE};
use super::*;
use crate::domain::sink::backlog::NoticeBacklog;
use crate::domain::sink::delivery_worker::NoticeDeliveryWorker;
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
pub(super) fn blocked_session() -> (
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
    let answer = fixture.publish_acknowledged(ROUTE, b"event");
    let delivered = || audience.0.load(Ordering::Relaxed);
    wait_until("every attempt", || {
        delivered() + usize::try_from(fixture.dropped()).expect("drops") >= SESSIONS
    });

    // Assert
    assert_eq!(answer, Ok(()));
    assert_eq!((delivered(), fixture.dropped()), (SESSIONS, 0));
}

/// The delivery thread is held up while the whole burst arrives.
#[test]
fn should_deliver_a_whole_burst_to_healthy_subscribers() {
    const SESSIONS: usize = 100;
    const PUBLISHES: usize = 1_000;

    // Arrange
    let fixture = Fixture::new();
    let audience = Arc::new(CountingSink(AtomicUsize::new(0)));
    for session in 100..200 {
        let _ = fixture.subscribe(session, ROUTE);
        fixture.connect(session, audience.clone());
    }
    let (blocked, entered, release) = blocked_session();
    let _ = fixture.subscribe(7, "notice://acme/app/blocked");
    fixture.connect(7, blocked);
    fixture.publish("notice://acme/app/blocked", b"event");
    let in_progress = entered.recv_timeout(Duration::from_secs(10));
    in_progress.expect("the first delivery blocks");

    // Act
    for _ in 0..PUBLISHES {
        fixture.publish(ROUTE, b"event");
    }
    drop(release);
    let delivered = || audience.0.load(Ordering::Relaxed);
    wait_until("every attempt", || {
        delivered() + usize::try_from(fixture.dropped()).expect("drops") >= SESSIONS * PUBLISHES
    });

    // Assert
    assert_eq!((delivered(), fixture.dropped()), (SESSIONS * PUBLISHES, 0));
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
    let large = vec![0; 1024 * 1024];
    let _ = (0..100)
        .take_while(|_| fixture.publish_acknowledged(ROUTE, &large).is_ok())
        .count();
    let dropped_before = fixture.dropped();

    // Act
    let answer = fixture.publish_acknowledged(ROUTE, b"event");
    let dropped = fixture.dropped() - dropped_before;
    drop(release);
    wait_until("room in the backlog", || {
        fixture.publish_acknowledged(ROUTE, b"event").is_ok()
    });

    // Assert
    assert_eq!(answer, Err(BUSY));
    assert_eq!(dropped, 2, "one for each subscriber");
}

/// The route's count and the family's follow the same rule.
#[test]
fn should_not_count_a_refused_publish_for_its_route() {
    // Arrange
    let fixture = Fixture::new();
    let _ = fixture.subscribe(7, ROUTE);
    let (blocked, entered, _release) = blocked_session();
    fixture.connect(7, blocked);
    fixture.publish(ROUTE, b"event");
    let first = entered.recv_timeout(Duration::from_secs(10));
    first.expect("the first delivery blocks");
    let large = vec![0; 1024 * 1024];
    let _ = (0..100)
        .take_while(|_| fixture.publish_acknowledged(ROUTE, &large).is_ok())
        .count();
    let accepted = fixture.admin.publish_totals(None);

    // Act
    let answer = fixture.publish_acknowledged(ROUTE, b"event");

    // Assert
    assert_eq!(answer, Err(BUSY));
    assert_eq!(
        fixture.admin.notice_routes(None)[0].publishes_total,
        accepted
    );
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
    let answer = fixture.publish_acknowledged(ROUTE, b"event");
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
    let answer = fixture.publish_acknowledged(ROUTE, b"event");

    // Assert
    assert_eq!(answer, Ok(()));
    assert_eq!(fixture.dropped(), 0);
}

#[test]
fn should_refuse_a_publish_when_the_backlog_is_full() {
    const MIB: usize = 1024 * 1024;

    // Arrange
    let family = RouteFamily::new(1);
    let address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let accepted = |publishes: &[(usize, usize)]| {
        let router = Arc::new(Router::new());
        let (blocked, entered, _release) = blocked_session();
        router.register(address.clone(), blocked);
        let backlog = NoticeBacklog::new(Arc::default());
        let worker = NoticeDeliveryWorker::spawn(router, family, backlog, None).expect("worker");
        assert!(worker.accept(job_for(&address, 1, &Bytes::new())));
        let in_progress = entered.recv_timeout(Duration::from_secs(10));
        in_progress.expect("the first delivery blocks");
        let answers = publishes.iter().map(|(deliveries, bytes)| {
            worker.accept(job_for(
                &address,
                *deliveries,
                &Bytes::from(vec![0; *bytes]),
            ))
        });
        answers.collect::<Vec<_>>()
    };

    // Act
    let small = accepted(&[(1, 63 * MIB), (1, 0), (1, 0)]);
    let many_bytes = accepted(&[(1, 32 * MIB), (1, 32 * MIB), (1, 0)]);
    let many_deliveries = accepted(&[(1, 63 * MIB), (MIB / size_of::<usize>(), 0), (1, 0)]);
    let oversized = accepted(&[(1, 65 * MIB), (1, 0)]);

    // Assert
    assert_eq!(small, [true, true, true]);
    assert_eq!(many_bytes, [true, true, false]);
    assert_eq!(many_deliveries, [true, true, false]);
    assert_eq!(oversized, [true, false], "nothing waited before it");
}

/// The number of families does not matter, only how many of them are busy.
#[test]
fn should_accept_a_large_burst_of_a_quiet_family_when_a_busy_one_holds_all_it_can() {
    const FAMILIES: u32 = 64;

    // Arrange
    let mut fixture = Fixture::with_families(FAMILIES);
    let (blocked, entered, _release) = blocked_session();
    let large = vec![0; 1024 * 1024];
    let mut accepted_while_blocked = |family| {
        fixture.family = RouteFamily::new(family);
        let _ = fixture.subscribe(7, ROUTE);
        fixture.connect(7, blocked.clone());
        fixture.publish(ROUTE, b"event");
        let in_progress = entered.recv_timeout(Duration::from_secs(10));
        in_progress.expect("the first delivery blocks");
        (0..100)
            .take_while(|_| fixture.publish_acknowledged(ROUTE, &large).is_ok())
            .count()
    };

    // Act
    let accepted = [1, FAMILIES].map(&mut accepted_while_blocked);

    // Assert
    assert_eq!(accepted, [64, 32]);
}

/// The frame counts against the transport budget of its session until nothing
/// refers to it any more.
#[test]
fn should_release_the_incoming_frame_while_a_publish_waits() {
    struct Frame {
        bytes: &'static [u8],
        _reservation: Arc<()>,
    }

    impl AsRef<[u8]> for Frame {
        fn as_ref(&self) -> &[u8] {
            self.bytes
        }
    }

    // Arrange
    let family = RouteFamily::new(1);
    let address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let router = Arc::new(Router::new());
    let (blocked, entered, _release) = blocked_session();
    router.register(address.clone(), blocked);
    let backlog = NoticeBacklog::new(Arc::default());
    let worker = NoticeDeliveryWorker::spawn(router, family, backlog, None).expect("worker");
    assert!(worker.accept(job_for(&address, 1, &Bytes::new())));
    let in_progress = entered.recv_timeout(Duration::from_secs(10));
    in_progress.expect("the first delivery blocks");
    let reservation = Arc::new(());
    let frame = Bytes::from_owner(Frame {
        bytes: b"event trace",
        _reservation: reservation.clone(),
    });

    // Act
    let job = job_for(&address, 1, &frame.slice(..5)).with_trace_context(Some(&frame.slice(6..)));
    drop(frame);
    let accepted = worker.accept(job);

    // Assert
    assert!(accepted);
    assert_eq!(Arc::strong_count(&reservation), 1);
}
