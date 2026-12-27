//! What one full or slow session costs itself and the others.

use super::fixture::{job_for, wait_until, Fixture};
use super::*;
use crate::domain::sink::backlog::NoticeBacklog;
use crate::domain::sink::delivery_worker::{deliver_job, NoticeDeliveryWorker};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn should_retry_after_one_overlapping_target_accepted_a_message() {
    // Arrange
    use crate::control::admin::SubscriptionRecord;
    use crate::domain::sink::delivery_worker::NoticeDeliveryJob;
    use crate::domain::sink::model::{NoticeDeliveryTarget, NoticeSubscriber};
    let router = Router::new();
    let address = RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/7"));
    let session = Session::new(|attempt| matches!(attempt, 1 | 4));
    router.register(address.clone(), session.clone());
    let subscriber = Arc::new(NoticeSubscriber::new(7, address));
    let target = |id, route| {
        Arc::new(NoticeDeliveryTarget::new(
            id,
            subscriber.clone(),
            Arc::new(SubscriptionRecord::new(id, 1, 7, route)),
        ))
    };
    let job = NoticeDeliveryJob::new(
        vec![target(1, HEALTHY), target(2, "notice://acme/healthy/*")],
        Route::new(HEALTHY),
        Bytes::new(),
    );

    let next = NoticeDeliveryJob::new(vec![target(1, HEALTHY)], Route::new(HEALTHY), Bytes::new());

    // Act
    deliver_job(&router, &job, Duration::ZERO, || false, None);
    let after_first = session.attempts();
    deliver_job(&router, &next, Duration::ZERO, || false, None);

    // Assert
    assert_eq!(after_first, 3);
    assert_eq!(session.attempts(), 5);
}

const STALLED: &str = "notice://acme/stalled/events";
const HEALTHY: &str = "notice://acme/healthy/events";
const FULL: DeliveryError = DeliveryError::MailboxFull {
    capacity: 1,
    current_len: 1,
};

/// A session whose answer to each attempt is a function of the attempts so far.
struct Session<F> {
    attempts: AtomicUsize,
    accepts: F,
}

impl<F: Fn(usize) -> bool> Session<F> {
    fn new(accepts: F) -> Arc<Self> {
        Arc::new(Self {
            attempts: AtomicUsize::new(0),
            accepts,
        })
    }

    fn attempts(&self) -> usize {
        self.attempts.load(Ordering::Relaxed)
    }
}

impl<F: Fn(usize) -> bool + Send + Sync> MailboxSink for Session<F> {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        let attempt = self.attempts.fetch_add(1, Ordering::Relaxed);
        if (self.accepts)(attempt) {
            Ok(())
        } else {
            Err(FULL)
        }
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

/// Publishes to all `routes` once a millisecond and returns how many messages
/// session 8 accepted, once the backlog has drained.
fn healthy_deliveries(fixture: &Fixture, routes: &[String], publishes: usize) -> usize {
    let healthy = Session::new(|_| true);
    let _ = fixture.subscribe(8, HEALTHY);
    fixture.connect(8, healthy.clone());
    for _ in 0..publishes {
        for route in routes {
            fixture.publish(route, b"event");
        }
        fixture.publish(HEALTHY, b"event");
        std::thread::sleep(Duration::from_millis(1));
    }
    let marker = Session::new(|_| true);
    let _ = fixture.subscribe(99, "notice://acme/marker/last");
    fixture.connect(99, marker.clone());
    fixture.publish("notice://acme/marker/last", b"event");
    wait_until("the backlog to drain", || marker.attempts() == 1);
    healthy.attempts()
}

#[test]
fn should_deliver_to_a_healthy_subscriber_while_another_session_is_stalled() {
    // Arrange
    let fixture = Fixture::new();
    let stalled = Session::new(|_| false);
    let _ = fixture.subscribe(7, STALLED);
    fixture.connect(7, stalled.clone());

    // Act
    let received = healthy_deliveries(&fixture, &[STALLED.to_owned()], 400);

    // Assert
    assert_eq!(received, 400);
    assert!(stalled.attempts() >= 400, "still offered every message");
    assert_eq!(fixture.dropped(), 400, "only the stalled session lost any");
}

/// Each slow session accepts one message in ten milliseconds, so every one of
/// them keeps going from full to accepting and back.
#[test]
fn should_deliver_to_a_healthy_subscriber_while_many_sessions_read_slowly() {
    // Arrange
    let fixture = Fixture::new();
    let routes = (20..36).map(|session| {
        let route = format!("notice://acme/slow/{session}");
        let _ = fixture.subscribe(session, &route);
        let next_read = Mutex::new(Instant::now());
        let slow = Session::new(move |_| {
            let mut next_read = next_read.lock();
            let accepts = Instant::now() >= *next_read;
            if accepts {
                *next_read = Instant::now() + Duration::from_millis(10);
            }
            accepts
        });
        fixture.connect(session, slow);
        route
    });
    let routes = routes.collect::<Vec<_>>();

    // Act
    let received = healthy_deliveries(&fixture, &routes, 200);

    // Assert
    assert_eq!(received, 200);
}

#[test]
fn should_deliver_when_a_subscriber_is_full_for_a_moment() {
    // Arrange
    let fixture = Fixture::new();
    let (_inbox, id) = fixture.subscribe(7, HEALTHY);
    let first_attempt = Mutex::new(None);
    let session = Session::new(move |_| {
        let mut first_attempt = first_attempt.lock();
        first_attempt.get_or_insert_with(Instant::now).elapsed() > Duration::from_millis(1)
    });
    fixture.connect(7, session.clone());

    // Act
    fixture.publish(HEALTHY, b"event");
    let received = || fixture.admin.notice_subscriptions(None, None)[0].notifications_received;
    wait_until("an outcome", || received() + fixture.dropped() == 1);

    // Assert
    assert_eq!((id, received()), (1, 1));
    assert!(session.attempts() > 1);
}

#[test]
fn should_wait_once_for_a_stalled_session_until_it_accepts_again() {
    // Arrange
    let router = Router::new();
    let address = RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/7"));
    let is_reading = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reading = is_reading.clone();
    let session = Session::new(move |_| reading.load(Ordering::Relaxed));
    router.register(address.clone(), session.clone());
    let job = job_for(&address, 1, &Bytes::new());
    let attempts_for_one_publish = || {
        let before = session.attempts();
        deliver_job(&router, &job, Duration::from_millis(5), || true, None);
        session.attempts() - before
    };

    // Act
    let first = attempts_for_one_publish();
    let while_stalled = attempts_for_one_publish();
    is_reading.store(true, Ordering::Relaxed);
    let when_reading = attempts_for_one_publish();
    is_reading.store(false, Ordering::Relaxed);
    let full_again = attempts_for_one_publish();

    // Assert
    assert!(first > 1, "waited for a session that was not full before");
    assert_eq!(while_stalled, 1);
    assert_eq!(when_reading, 1);
    assert!(full_again > 1, "waits again after the session accepted one");
}

#[test]
fn should_stop_waiting_after_a_second_attempt_when_publishes_queue_up() {
    // Arrange
    let router = Router::new();
    let address = RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/7"));
    let session = Session::new(|_| false);
    router.register(address.clone(), session.clone());
    let job = job_for(&address, 1, &Bytes::new());

    // Act
    deliver_job(&router, &job, Duration::from_mins(1), || false, None);

    // Assert
    assert_eq!(session.attempts(), 2);
}

/// 100 publishes wait, each for a full session that was not known to be
/// stalled, so none of the first ones may keep the others waiting.
#[test]
fn should_give_each_full_session_two_attempts_when_many_publishes_wait() {
    // Arrange
    let family = RouteFamily::new(1);
    let router = Arc::new(Router::new());
    let address = |session| RouteAddress::new(family, Route::new(format!("inbox://{session}")));
    let (entered, blocked) = crossbeam_channel::unbounded();
    let (hold, release) = crossbeam_channel::unbounded();
    router.register(address(0), Arc::new(BlockingSink { entered, release }));
    let sessions = (1..=100).map(|number| {
        let session = Session::new(|_| false);
        router.register(address(number), session.clone());
        session
    });
    let sessions = sessions.collect::<Vec<_>>();
    let backlog = NoticeBacklog::new(Arc::default());
    let worker = NoticeDeliveryWorker::spawn(router, family, backlog, None).expect("worker");
    let publish = |number| worker.accept(job_for(&address(number), 1, &Bytes::new()));
    assert!(publish(0));
    let in_progress = blocked.recv_timeout(Duration::from_secs(10));
    in_progress.expect("the first delivery blocks");

    // Act
    let accepted = (1..=100).all(publish);
    drop(hold);
    wait_until("the last publish", || sessions[99].attempts() > 0);

    // Assert
    assert!(accepted);
    let attempts = sessions.iter().map(|session| session.attempts());
    assert_eq!(attempts.take(30).collect::<Vec<_>>(), [2; 30]);
}

/// Every third message meets a full mailbox and is delivered late.
#[test]
fn should_keep_publish_order_when_some_deliveries_are_retried() {
    struct Reader(Mutex<Vec<u8>>, AtomicUsize);

    impl MailboxSink for Reader {
        fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
            if self.1.fetch_add(1, Ordering::Relaxed).is_multiple_of(3) {
                return Err(FULL);
            }
            let frame = envelope.payload::<FrameContext>().expect("notification");
            let number = *frame.payload.last().expect("published payload");
            self.0.lock().push(number);
            Ok(())
        }

        fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
            self.deliver(envelope)
        }
    }

    // Arrange
    let fixture = Fixture::new();
    let _ = fixture.subscribe(7, HEALTHY);
    let reader = Arc::new(Reader(Mutex::new(Vec::new()), AtomicUsize::new(0)));
    fixture.connect(7, reader.clone());

    // Act
    for number in 0..200 {
        fixture.publish(HEALTHY, &[number]);
    }
    wait_until("all messages", || reader.0.lock().len() == 200);

    // Assert
    assert_eq!(*reader.0.lock(), (0..200).collect::<Vec<u8>>());
    assert_eq!(fixture.dropped(), 0);
}
