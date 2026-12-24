//! The room for waiting publishes is counted once for all families, and none of
//! it may get lost or be used twice.

use super::fan_out::blocked_session;
use super::fixture::{job_for, wait_until, Fixture, ROUTE};
use super::*;
use crate::domain::sink::backlog::NoticeBacklog;
use crate::domain::sink::delivery_worker::NoticeDeliveryWorker;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Barrier;

const MIB: usize = 1024 * 1024;

#[test]
fn should_give_the_last_room_to_one_family_when_two_want_it() {
    const ROUNDS: usize = 5_000;

    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let family = || NoticeBacklog::new(broker_bytes.clone(), 4);
    let (first, second, third) = (family(), family(), family());
    // The first two have used more than their 16 MiB, and one byte is left.
    let _used = [
        first.reserve(24 * MIB).expect("room"),
        second.reserve(24 * MIB).expect("room"),
        third.reserve(16 * MIB - 1).expect("room"),
    ];
    let turn = Barrier::new(2);
    let wants_last_room = |backlog: Arc<NoticeBacklog>| {
        let rounds = (0..ROUNDS).map(|_| {
            turn.wait();
            let room = backlog.reserve(1);
            turn.wait();
            room.is_some()
        });
        rounds.collect::<Vec<_>>()
    };

    // Act
    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(|| wants_last_room(first.clone()));
        let second = scope.spawn(|| wants_last_room(second.clone()));
        (first.join().expect("first"), second.join().expect("second"))
    });

    // Assert
    let winners = first.iter().zip(&second);
    let single = winners.filter(|(first, second)| first != second).count();
    assert_eq!(single, ROUNDS);
}

/// What a family used earlier does not count against its share, and a publish
/// that is larger than the share still gets in when nothing else waits.
#[test]
fn should_accept_the_next_publish_of_an_emptied_family_when_the_broker_is_full() {
    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let family = || NoticeBacklog::new(broker_bytes.clone(), 64);
    let (busy, quiet) = (family(), family());
    let _used = busy.reserve(64 * MIB).expect("room");

    // Act
    let accepted = [0; 3].map(|_| {
        let first = quiet.reserve(2 * MIB);
        let second = quiet.reserve(1);
        (first.is_some(), second.is_some())
    });

    // Assert
    assert_eq!(accepted, [(true, false); 3]);
}

/// Every publish waits behind a delivery that blocks until the end is prepared.
#[test]
fn should_give_all_room_back_however_waiting_publishes_end() {
    // Arrange
    type End = fn(&Fixture);
    let ends: [(&str, End); 4] = [
        ("delivered", |_| {}),
        ("dropped", |fixture| {
            fixture.connect(8, Arc::new(FailingSink));
        }),
        ("subscriber disconnected", |fixture| {
            let cleanup = fitz_core::runtime::SessionCleanup { session_id: 8 };
            let notice = RouteAddress::new(fixture.family, Route::new("notice://cleanup"));
            let cleanup = Envelope::new(notice, cleanup);
            let answer = fixture.sink.deliver_high_priority(cleanup);
            answer.expect("cleanup handled");
        }),
        ("family failed", |fixture| {
            fixture.sink.panic_family_for_tests(fixture.family);
            wait_until("the family to fail", || {
                !fixture.sink.is_family_running(fixture.family)
            });
        }),
    ];

    for (name, end) in ends {
        let fixture = Fixture::new();
        let waiting_bytes = || fixture.sink.config.waiting_bytes.load(Ordering::Relaxed);
        let (blocked, entered, release) = blocked_session();
        let _ = fixture.subscribe(7, "notice://acme/app/blocked");
        fixture.connect(7, blocked);
        fixture.publish("notice://acme/app/blocked", b"event");
        let in_progress = entered.recv_timeout(Duration::from_secs(10));
        in_progress.expect("the first delivery blocks");
        let _inbox = fixture.subscribe(8, ROUTE);
        for _ in 0..10 {
            let accepted = fixture.publish_acknowledged(ROUTE, &[0; 1024]);
            assert_eq!(accepted, Ok(()));
        }
        assert!(waiting_bytes() > 10 * 1024, "{name}");

        // Act
        end(&fixture);
        drop(release);

        // Assert
        wait_until(name, || waiting_bytes() == 0);
    }
}

#[test]
fn should_give_all_room_back_when_the_delivery_thread_dies() {
    /// The router catches a panic in a delivery, but not one in the drop of a
    /// session that has just left.
    struct LeavingSession {
        blocked: Arc<BlockingSink>,
        router: Arc<Router>,
        address: RouteAddress,
    }

    impl MailboxSink for LeavingSession {
        fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
            let result = self.blocked.deliver(envelope);
            self.router.unregister(&self.address);
            result
        }

        fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
            self.deliver(envelope)
        }
    }

    impl Drop for LeavingSession {
        fn drop(&mut self) {
            panic!("injected panic on the delivery thread");
        }
    }

    // Arrange
    let family = RouteFamily::new(1);
    let address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let router = Arc::new(Router::new());
    let (blocked, entered, release) = blocked_session();
    let session = LeavingSession {
        blocked,
        router: router.clone(),
        address: address.clone(),
    };
    router.register(address.clone(), Arc::new(session));
    let waiting_bytes = Arc::new(AtomicUsize::new(0));
    let backlog = NoticeBacklog::new(waiting_bytes.clone(), 1);
    let worker = NoticeDeliveryWorker::spawn(router, family, backlog, None).expect("worker");
    let publish = || worker.accept(job_for(&address, 1, &Bytes::from_static(b"event")));
    assert!(publish());
    let in_progress = entered.recv_timeout(Duration::from_secs(10));
    in_progress.expect("the first delivery blocks");
    assert!((0..10).all(|_| publish()));
    assert!(waiting_bytes.load(Ordering::Relaxed) > 0);

    // Act
    drop(release);
    wait_until("the thread to die", || !publish());

    // Assert
    wait_until("the room", || waiting_bytes.load(Ordering::Relaxed) == 0);
}
