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

const ENDS: [fn(&FamilyActorPoolRuntime<Job>); 2] =
    [FamilyActorPoolRuntime::stop, fail_every_family];

/// What became of the requests in each lane of two families, in their order,
/// when a sender for each lane races with `end`.
fn race_with(end: fn(&FamilyActorPoolRuntime<Job>)) -> Vec<Vec<Result<(), RecvTimeoutError>>> {
    let families = [family(1), family(2)];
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
    let answers = |lane: Vec<Receiver<()>>| {
        let answers = lane.iter().map(|reply| reply.recv_deadline(deadline));
        answers.collect()
    };
    replies.into_iter().map(answers).collect()
}

#[test]
fn should_answer_every_accepted_request_when_senders_race_with_the_end() {
    // Arrange
    let ends = ENDS.into_iter().cycle().take(20);

    // Act
    let lanes: Vec<_> = ends.flat_map(race_with).collect();

    // Assert
    let lost = Err(RecvTimeoutError::Timeout);
    assert!(lanes.iter().flatten().all(|answer| *answer != lost));
}

#[test]
fn should_run_nothing_after_a_dropped_request_when_senders_race_with_the_end() {
    // Arrange
    let ends = ENDS.into_iter().cycle().take(20);

    // Act
    let lanes: Vec<_> = ends.flat_map(race_with).collect();

    // Assert
    let ran_in_order =
        |lane: &Vec<_>| lane.is_sorted_by_key(|answer: &Result<_, _>| answer.is_err());
    assert!(lanes.iter().all(ran_in_order));
}

/// Dropping it tells that this has begun, and waits until it may end.
struct SlowDrop(Sender<()>, Receiver<()>);

impl Drop for SlowDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
        let _ = self.1.recv();
    }
}

/// `stop` has dropped the first request of a lane and not yet the others, when
/// a worker that looked whether the pool runs before `stop` takes the next. It
/// meets one of them when it looks at the lanes, and one when it waits.
#[test]
fn should_take_nothing_after_a_dropped_request_when_a_worker_is_late() {
    // Arrange
    let mut pool = FamilyActorPool::<Option<SlowDrop>>::new(&[family(1)]).expect("pool");
    let ingress = pool.ingress();
    let mut shard = pool.take_shard(0).expect("shard");
    let (dropping_tx, dropping_rx) = bounded(1);
    let (end_tx, end_rx) = bounded(1);
    let first = Some(SlowDrop(dropping_tx, end_rx));
    for message in [first, None, None] {
        ingress
            .try_enqueue(family(1), FamilyActorLane::Normal, message)
            .expect("accepted");
    }

    // Act
    let taken = thread::scope(|scope| {
        scope.spawn(|| ingress.close_all());
        dropping_rx.recv().expect("the first is dropped");
        let taken = shard.recv_timeout(Duration::ZERO);
        end_tx.send(()).expect("the drop waits");
        taken
    });

    // Assert
    assert!(taken.is_err());
}
