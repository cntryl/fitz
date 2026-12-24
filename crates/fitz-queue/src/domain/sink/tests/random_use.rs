//! Random use of a broker, compared with a simple model of its promises.
//!
//! The model knows every message and who holds it. It fails when a message is
//! lost or delivered twice, when a worker waits or gets an empty answer
//! although a message is ready, when a wildcard RESERVE passes over a queue
//! again and again, when a subscriber is not told about a message, and when the
//! counts and listings do not fit the messages.
//!
//! Each seed gives the same sequence of operations. A failure prints its seed
//! and the last operations. `FITZ_QUEUE_RANDOM_SEEDS` sets how many seeds each
//! test tries.

mod checks;
mod model;
mod operations;
mod world;

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use world::World;

const THREADS: usize = 4;

#[derive(Clone, Copy)]
struct Plan {
    seeds: u64,
    queues: usize,
    operations: usize,
    /// After this many operations, storage works and nothing is unfinished.
    rest_after: usize,
    /// More messages arrive than the workers take, and all workers use
    /// wildcards, so many answers are full before they reach every queue.
    overloaded: bool,
    /// Now and then storage does not confirm a commit. It has applied it, or
    /// applies it later or never.
    unconfirmed_commits: bool,
    /// Storage is stuck most of the time, so that the whole family closes.
    long_closures: bool,
    max_attempts: Option<NonZeroU32>,
}

const FEW_QUEUES: Plan = Plan {
    seeds: 6,
    queues: 5,
    operations: 400,
    rest_after: 40,
    overloaded: false,
    unconfirmed_commits: false,
    long_closures: false,
    max_attempts: None,
};

/// Returns how many messages were delivered.
fn run(plan: Plan) -> usize {
    let seeds = std::env::var("FITZ_QUEUE_RANDOM_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(plan.seeds);
    let next_seed = AtomicU64::new(1);
    let delivered = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| loop {
                let seed = next_seed.fetch_add(1, Ordering::Relaxed);
                if seed > seeds {
                    break;
                }
                delivered.fetch_add(World::new(seed, plan).run(), Ordering::Relaxed);
            });
        }
    });
    delivered.into_inner()
}

#[test]
fn should_keep_every_promise_under_random_use_of_a_few_queues() {
    // Arrange
    let plan = FEW_QUEUES;

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}

#[test]
fn should_keep_every_promise_under_random_use_while_answers_are_full() {
    // Arrange
    let plan = Plan {
        seeds: 8,
        overloaded: true,
        ..FEW_QUEUES
    };

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}

#[test]
fn should_keep_every_promise_under_random_use_of_many_queues() {
    // Arrange
    let plan = Plan {
        seeds: 2,
        queues: 120,
        operations: 800,
        ..FEW_QUEUES
    };

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}

#[test]
fn should_keep_every_promise_under_random_use_with_unconfirmed_commits() {
    // Arrange
    let plan = Plan {
        seeds: 6,
        operations: 200,
        unconfirmed_commits: true,
        ..FEW_QUEUES
    };

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}

#[test]
fn should_keep_every_promise_under_random_use_while_a_family_closes() {
    // Arrange
    let plan = Plan {
        seeds: 4,
        queues: 120,
        operations: 2_400,
        rest_after: 600,
        unconfirmed_commits: true,
        long_closures: true,
        ..FEW_QUEUES
    };

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}

#[test]
fn should_keep_every_promise_under_random_use_with_unconfirmed_dead_letters() {
    // Arrange
    let plan = Plan {
        seeds: 6,
        operations: 200,
        unconfirmed_commits: true,
        max_attempts: NonZeroU32::new(3),
        ..FEW_QUEUES
    };

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}

#[test]
fn should_keep_every_promise_under_random_use_with_an_attempt_limit() {
    // Arrange
    let plan = Plan {
        seeds: 4,
        max_attempts: NonZeroU32::new(3),
        ..FEW_QUEUES
    };

    // Act
    let delivered = run(plan);

    // Assert
    assert!(delivered > 0);
}
