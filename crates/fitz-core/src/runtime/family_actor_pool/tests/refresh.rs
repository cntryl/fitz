//! One refresh waits for everybody who asks, and nobody shares one that began.

use super::jobs::{job_runtime, occupy, Job, LOST};
use super::*;
use std::time::Instant;

/// A value that anybody changes, and the copy that refreshes publish.
#[derive(Default)]
struct Rows {
    confirmed: AtomicU64,
    published: AtomicU64,
}

/// A refresh command that calls `midway` between the read and the publication.
fn publish(
    rows: &Arc<Rows>,
    midway: impl FnOnce() + Send + 'static,
) -> impl FnOnce(RefreshTicket) -> Job {
    let rows = rows.clone();
    move |ticket| {
        Box::new(move || {
            ticket.run(|| {
                let seen = rows.confirmed.load(Ordering::SeqCst);
                midway();
                rows.published.store(seen, Ordering::SeqCst);
            });
        })
    }
}

#[test]
fn should_keep_one_refresh_waiting_when_many_requests_ask_a_stalled_family() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let rows = Arc::new(Rows::default());
    let release = occupy(&runtime, family(1), || ());

    // Act
    let replies: Vec<_> = (0..1_000)
        .map(|_| runtime.request_refresh(family(1), publish(&rows, || ())))
        .collect();
    let waiting = runtime.ingress().queued_len(family(1));
    release.send(()).expect("worker waits");
    let deadline = Instant::now() + LOST;
    let answered = replies
        .iter()
        .filter(|reply| reply.as_ref().is_ok_and(|reply| reply.wait_until(deadline)))
        .count();

    // Assert
    assert_eq!((waiting, answered), (1, 1_000));
}

#[test]
fn should_refresh_again_when_a_request_arrives_after_the_refresh_began() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let rows = Arc::new(Rows::default());
    let (began_tx, began_rx) = bounded(1);
    let (release_tx, release_rx) = bounded(1);
    let midway = move || {
        began_tx.send(()).expect("test waits");
        release_rx.recv().expect("release the refresh");
    };
    let first = runtime
        .request_refresh(family(1), publish(&rows, midway))
        .expect("first refresh");
    began_rx.recv().expect("refresh began");
    rows.confirmed.store(7, Ordering::SeqCst);

    // Act
    let second = runtime
        .request_refresh(family(1), publish(&rows, || ()))
        .expect("second refresh");
    release_tx.send(()).expect("refresh waits");
    let answered = [first, second].map(|reply| reply.wait_until(Instant::now() + LOST));

    // Assert
    assert_eq!(answered, [true, true]);
    assert_eq!(rows.published.load(Ordering::SeqCst), 7);
}

#[test]
fn should_ask_again_after_a_refresh_that_was_refused() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let rows = Arc::new(Rows::default());
    let release = occupy(&runtime, family(1), || ());
    let fill = || runtime.try_enqueue(family(1), FamilyActorLane::Control, Box::new(|| ()));
    while fill().is_ok() {}
    let refused = runtime
        .request_refresh(family(1), publish(&rows, || ()))
        .err();
    release.send(()).expect("worker waits");
    while runtime.ingress().queued_len(family(1)) > 0 {
        thread::yield_now();
    }

    // Act
    let answered = runtime
        .request_refresh(family(1), publish(&rows, || ()))
        .is_ok_and(|reply| reply.wait_until(Instant::now() + LOST));

    // Assert
    assert_eq!(refused, Some(FamilyActorEnqueueError::ControlLaneFull));
    assert!(answered, "the refused refresh must not be shared");
}

#[test]
fn should_not_wait_for_a_refresh_that_a_failed_family_discarded() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let rows = Arc::new(Rows::default());
    let release = occupy(&runtime, family(1), || panic!("injected handler panic"));
    let reply = runtime
        .request_refresh(family(1), publish(&rows, || ()))
        .expect("refresh");
    let deadline = Instant::now() + LOST;

    // Act
    release.send(()).expect("worker waits");
    let answered = reply.wait_until(deadline);

    // Assert
    assert!(!answered);
    assert!(Instant::now() < deadline, "waited for a discarded refresh");
}

#[test]
fn should_publish_what_was_confirmed_before_each_request_when_requests_race() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let rows = Arc::new(Rows::default());
    let ask = || {
        let confirmed = rows.confirmed.fetch_add(1, Ordering::SeqCst) + 1;
        let answered = runtime
            .request_refresh(family(1), publish(&rows, thread::yield_now))
            .is_ok_and(|reply| reply.wait_until(Instant::now() + LOST));
        answered && rows.published.load(Ordering::SeqCst) >= confirmed
    };

    // Act
    let current = thread::scope(|scope| {
        let askers = [(); 4].map(|()| scope.spawn(|| (0..500).filter(|_| ask()).count()));
        askers.map(|asker| asker.join().expect("asker"))
    });

    // Assert
    assert_eq!(current, [500; 4]);
}
