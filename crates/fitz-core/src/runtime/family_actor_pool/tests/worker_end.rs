//! Nobody waits for an answer from a worker that has ended.

use super::jobs::{job_runtime, occupy, Job, LOST};
use super::*;
use crossbeam_channel::{Sender, TryRecvError};
use std::sync::Barrier;
use std::time::Instant;

const LANES: [FamilyActorLane; 2] = [FamilyActorLane::Normal, FamilyActorLane::Control];

/// A request that answers when it runs.
fn request() -> (Job, Receiver<()>) {
    let (reply_tx, reply_rx) = bounded(1);
    let job = Box::new(move || {
        let _ = reply_tx.send(());
    });
    (job, reply_rx)
}

fn wait_in_both_lanes(
    runtime: &FamilyActorPoolRuntime<Job>,
    family: RouteFamily,
) -> [Receiver<()>; 2] {
    LANES.map(|lane| {
        let (job, reply) = request();
        runtime.try_enqueue(family, lane, job).expect("accepted");
        reply
    })
}

#[test]
fn should_answer_waiting_requests_when_the_last_family_fails() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let release = occupy(&runtime, family(1), || panic!("injected handler panic"));
    let replies = wait_in_both_lanes(&runtime, family(1));

    // Act
    release.send(()).expect("worker waits");
    let answers = replies.map(|reply| reply.recv_timeout(LOST));

    // Assert
    assert_eq!(answers, [Err(RecvTimeoutError::Disconnected); 2]);
}

#[test]
fn should_answer_waiting_requests_when_the_pool_stops_behind_a_busy_handler() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let release = occupy(&runtime, family(1), || ());
    let replies = wait_in_both_lanes(&runtime, family(1));

    // Act
    let answers = thread::scope(|scope| {
        scope.spawn(|| runtime.stop());
        let answers = replies.map(|reply| reply.recv_timeout(LOST));
        release.send(()).expect("worker waits");
        answers
    });

    // Assert
    assert_eq!(answers, [Err(RecvTimeoutError::Disconnected); 2]);
}

#[test]
fn should_answer_waiting_requests_before_the_family_states_end() {
    // Arrange
    struct SlowEnd(Receiver<()>);
    impl Drop for SlowEnd {
        fn drop(&mut self) {
            let _ = self.0.recv();
        }
    }
    let pool = FamilyActorPool::new(&[family(1)]).expect("pool");
    let active = Arc::new(AtomicBool::new(true));
    let (end_tx, end_rx) = bounded(1);
    let runtime = FamilyActorPoolRuntime::spawn(
        pool,
        active,
        move |_| SlowEnd(end_rx.clone()),
        |_, _, _, job: Job| job(),
    );
    let release = occupy(&runtime, family(1), || panic!("injected handler panic"));
    let replies = wait_in_both_lanes(&runtime, family(1));

    // Act
    release.send(()).expect("worker waits");
    let answers = replies.map(|reply| reply.recv_timeout(LOST));
    drop(end_tx);

    // Assert
    assert_eq!(answers, [Err(RecvTimeoutError::Disconnected); 2]);
}

/// The sender looked at the mailbox before the worker ended, and adds its
/// request after the worker emptied it.
#[test]
fn should_not_leave_a_request_behind_that_arrives_after_the_worker_ended() {
    // Arrange
    let mut pool = FamilyActorPool::<Sender<()>>::new(&[family(1)]).expect("pool");
    let ingress = pool.ingress();
    drop(pool.take_shard(0).expect("shard"));

    // Act
    let answers = LANES.map(|lane| {
        let (reply_tx, reply_rx) = bounded::<()>(1);
        ingress.senders[&1].push(lane, reply_tx).expect("added");
        reply_rx.try_recv()
    });

    // Assert
    assert_eq!(answers, [Err(TryRecvError::Disconnected); 2]);
}

#[test]
fn should_refuse_a_request_when_the_worker_has_ended() {
    // Arrange
    let mut pool = FamilyActorPool::<u64>::new(&[family(1)]).expect("pool");
    let ingress = pool.ingress();
    drop(pool.take_shard(0).expect("shard"));

    // Act
    let answers = LANES.map(|lane| ingress.try_enqueue(family(1), lane, 1));

    // Assert
    assert_eq!(answers, [Err(FamilyActorEnqueueError::ActorStopped); 2]);
}

/// Send until the family refuses, and return what waits for an answer.
fn send_until_stopped(
    runtime: &FamilyActorPoolRuntime<Job>,
    family: RouteFamily,
    lane: FamilyActorLane,
) -> Vec<Receiver<()>> {
    let mut accepted = Vec::new();
    loop {
        let (job, reply) = request();
        match runtime.try_enqueue(family, lane, job) {
            Ok(()) => accepted.push(reply),
            Err(FamilyActorEnqueueError::ActorStopped) => return accepted,
            Err(_) => thread::yield_now(),
        }
    }
}

fn fail_every_family(runtime: &FamilyActorPoolRuntime<Job>) {
    for family in runtime.ingress().families() {
        let fail = || -> Job { Box::new(|| panic!("injected handler panic")) };
        while runtime.try_enqueue(family, FamilyActorLane::Control, fail())
            == Err(FamilyActorEnqueueError::ControlLaneFull)
        {
            thread::yield_now();
        }
    }
}

#[test]
fn should_answer_every_accepted_request_when_senders_race_with_the_end() {
    // Arrange
    let families = [family(1), family(2)];
    let ends = [FamilyActorPoolRuntime::stop, fail_every_family];
    let mut lost = 0;

    // Act
    for end in ends.into_iter().cycle().take(20) {
        let runtime = job_runtime(&families);
        let start = Barrier::new(5);
        let replies = thread::scope(|scope| {
            let senders = [0, 1, 2, 3].map(|sender| {
                let (runtime, start) = (&runtime, &start);
                scope.spawn(move || {
                    start.wait();
                    send_until_stopped(runtime, families[sender % 2], LANES[sender / 2])
                })
            });
            start.wait();
            end(&runtime);
            senders.map(|sender| sender.join().expect("sender"))
        });
        let deadline = Instant::now() + LOST;
        lost += replies
            .iter()
            .flatten()
            .filter(|reply| reply.recv_deadline(deadline) == Err(RecvTimeoutError::Timeout))
            .count();
    }

    // Assert
    assert_eq!(lost, 0);
}
