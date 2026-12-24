//! The room for waiting publishes is counted once for all families, and none of
//! it may get lost or be used twice.

use super::fan_out::blocked_session;
use super::fixture::{job_for, wait_until, Fixture, ROUTE};
use super::*;
use crate::domain::sink::backlog::NoticeBacklog;
use crate::domain::sink::delivery_worker::NoticeDeliveryWorker;
use std::sync::atomic::{AtomicUsize, Ordering};

const MIB: usize = 1024 * 1024;

#[test]
fn should_give_the_last_room_to_one_family_when_two_want_it() {
    const ROUNDS: usize = 5_000;

    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let family = || NoticeBacklog::new(broker_bytes.clone());
    let (first, second, third) = (family(), family(), family());
    // One byte more is free than each of the first two holds.
    let _used = [
        first.reserve(32 * MIB).expect("room"),
        second.reserve(32 * MIB).expect("room"),
        third.reserve(32 * MIB - 1).expect("room"),
    ];
    // Threads that wake up from a real wait would start too far apart.
    let arrived = AtomicUsize::new(0);
    let meet = |times: usize| {
        arrived.fetch_add(1, Ordering::SeqCst);
        while arrived.load(Ordering::SeqCst) < 2 * times {
            std::thread::yield_now();
        }
    };
    let wants_last_room = |backlog: Arc<NoticeBacklog>| {
        let rounds = (0..ROUNDS).map(|round| {
            meet(2 * round + 1);
            let room = backlog.reserve(1);
            meet(2 * round + 2);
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

/// Each family may hold as much as it leaves free. When the others hold
/// everything, it still gets one large publish at a time.
#[test]
fn should_leave_half_of_the_free_room_when_a_family_takes_all_it_can() {
    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let families = [0; 10].map(|_| NoticeBacklog::new(broker_bytes.clone()));

    // Act
    let rooms = families.map(|family| {
        let rooms = std::iter::from_fn(|| family.reserve(MIB));
        rooms.collect::<Vec<_>>()
    });

    // Assert
    let taken = rooms.each_ref().map(Vec::len);
    assert_eq!(taken, [64, 32, 16, 8, 4, 2, 1, 1, 1, 1]);
}

/// The first family holds half of all room when the others start to publish. From
/// then on, all of them publish as much as they can and deliver at the same speed.
#[test]
fn should_give_busy_families_equal_parts_when_one_of_them_was_first() {
    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let mut families = [0; 3].map(|_| {
        let backlog = NoticeBacklog::new(broker_bytes.clone());
        (backlog, std::collections::VecDeque::new())
    });

    // Act
    for _ in 0..64 {
        for (backlog, waiting) in &mut families {
            waiting.pop_front();
            waiting.extend(std::iter::from_fn(|| backlog.reserve(MIB)));
        }
    }

    // Assert
    let held = families.each_ref().map(|(_, waiting)| waiting.len());
    assert_eq!(held, [32, 32, 32]);
}

/// What a family used earlier does not count against it, and a publish of any
/// size gets in when nothing else of the family waits.
#[test]
fn should_accept_the_next_publish_of_an_emptied_family_when_the_broker_is_full() {
    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let family = || NoticeBacklog::new(broker_bytes.clone());
    let (busy, quiet) = (family(), family());
    let _used = busy.reserve(128 * MIB).expect("room");

    // Act
    let accepted = [0; 3].map(|_| {
        let first = quiet.reserve(2 * MIB);
        let second = quiet.reserve(1);
        (first.is_some(), second.is_some())
    });

    // Assert
    assert_eq!(accepted, [(true, false); 3]);
}

#[test]
fn should_accept_small_publishes_of_a_quiet_family_when_the_broker_is_full() {
    // Arrange
    let broker_bytes = Arc::new(AtomicUsize::new(0));
    let family = || NoticeBacklog::new(broker_bytes.clone());
    let (busy, quiet) = (family(), family());
    let _used = busy.reserve(128 * MIB).expect("room");

    // Act
    let rooms = std::iter::from_fn(|| quiet.reserve(1024)).collect::<Vec<_>>();

    // Assert
    assert_eq!(rooms.len(), 64);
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
    let backlog = NoticeBacklog::new(waiting_bytes.clone());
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
