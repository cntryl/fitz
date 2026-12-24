//! Admin reads of a family that hangs leave its control lane open.

use super::jobs::{job_runtime, occupy, Job, LOST};
use super::*;
use crate::runtime::family_actor_pool::reads::MAX_ADMIN_READS;
use crossbeam_channel::Receiver;

fn read(runtime: &FamilyActorPoolRuntime<Job>) -> Result<Receiver<u8>, FamilyActorEnqueueError> {
    runtime.request_read(family(1), |reply| Box::new(move || reply.send(7)))
}

#[test]
fn should_refuse_further_reads_when_a_few_wait_for_a_stalled_family() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let release = occupy(&runtime, family(1), || ());

    // Act
    let reads: Vec<_> = (0..1_000).map(|_| read(&runtime)).collect();
    let waiting = runtime.ingress().queued_len(family(1));
    release.send(()).expect("worker waits");

    // Assert
    let (taken, refused): (Vec<_>, Vec<_>) = reads.into_iter().partition(Result::is_ok);
    let answers = taken
        .into_iter()
        .flatten()
        .map(|read| read.recv_timeout(LOST));
    assert_eq!(answers.collect::<Vec<_>>(), [Ok(7); MAX_ADMIN_READS]);
    assert_eq!(waiting, MAX_ADMIN_READS);
    assert!(refused
        .into_iter()
        .all(|read| read.err() == Some(FamilyActorEnqueueError::TooManyReads)));
}

#[test]
fn should_take_as_many_reads_again_when_the_earlier_ones_are_answered() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let answer_all = || {
        let reads: Vec<_> = (0..MAX_ADMIN_READS).map(|_| read(&runtime)).collect();
        let answers = reads.into_iter().map(|read| Ok(read?.recv_timeout(LOST)));
        answers.collect::<Result<Vec<_>, FamilyActorEnqueueError>>()
    };

    // Act
    let rounds: Vec<_> = (0..100).map(|_| answer_all()).collect();

    // Assert
    assert_eq!(rounds, vec![Ok(vec![Ok(7); MAX_ADMIN_READS]); 100]);
}

#[test]
fn should_not_count_a_read_that_the_full_lane_refused() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let _release = occupy(&runtime, family(1), || ());
    let fill = || runtime.try_enqueue(family(1), FamilyActorLane::Control, Box::new(|| ()));
    while fill().is_ok() {}

    // Act
    let refused: Vec<_> = (0..=MAX_ADMIN_READS)
        .map(|_| read(&runtime).err())
        .collect();

    // Assert
    assert!(refused
        .iter()
        .all(|error| *error == Some(FamilyActorEnqueueError::ControlLaneFull)));
}

/// An answer that nobody takes. Its end is the moment of the answer.
struct Unwanted<'a>(&'a dyn Fn());

impl Drop for Unwanted<'_> {
    fn drop(&mut self) {
        (self.0)();
    }
}

#[test]
fn should_take_the_next_read_when_an_answer_arrives() {
    // Arrange
    let runtime = job_runtime(&[family(1)]);
    let next = std::cell::Cell::new(None);
    let ask_again = || next.set(Some(read(&runtime).map(|_| ())));
    let (reply_tx, replies) = crossbeam_channel::unbounded();
    for _ in 0..MAX_ADMIN_READS {
        let read = runtime.request_read(family(1), |reply| {
            reply_tx.send(reply).expect("test waits");
            Box::new(|| ())
        });
        drop(read.expect("accepted"));
    }

    // Act
    let reply = replies.recv().expect("reply");
    reply.send(Unwanted(&ask_again));

    // Assert
    assert_eq!(next.get(), Some(Ok(())));
}
