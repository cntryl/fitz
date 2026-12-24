//! When to read queues again that could not be read.

use super::model::QUEUE_LOAD_RETRY_INTERVAL;
use crate::domain::QueueKey;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How much longer than a failed attempt the pause after it is.
const PAUSE_FACTOR: u32 = 10;
/// Storage can work again during a pause, so this is also the longest time
/// until a queue is read after that.
const LONGEST_PAUSE: Duration = Duration::from_secs(10);

/// The queues of one family that could not be read. They take turns.
///
/// The family serves nobody during an attempt, and an attempt can take long.
/// So there is one pause for all of these queues after each attempt that
/// failed, however many they are. An attempt that worked causes no pause: when
/// storage works again, the queues are read one after the other.
#[derive(Default)]
pub(super) struct LoadRetries {
    turns: HashMap<Arc<QueueKey>, Turn>,
    order: BTreeMap<u64, Arc<QueueKey>>,
    last_number: u64,
    pause: Option<Pause>,
}

struct Turn {
    number: u64,
    /// A sweep failed to read this queue, not only a request.
    has_failed: bool,
}

struct Pause {
    until: Instant,
    /// Storage may be at fault, so queues that never failed wait too.
    for_new_queues: bool,
}

impl LoadRetries {
    /// Whether a queue may be read that did not fail before.
    pub(super) fn may_read_new(&self, now: Instant) -> bool {
        self.pause
            .as_ref()
            .is_none_or(|pause| !pause.for_new_queues || pause.until <= now)
    }

    /// The queue that has its turn, unless there is a pause.
    pub(super) fn next(
        &self,
        now: Instant,
        can_be_read: impl Fn(&QueueKey) -> bool,
    ) -> Option<&Arc<QueueKey>> {
        if self.pause.as_ref().is_some_and(|pause| now < pause.until) {
            return None;
        }
        self.order.values().find(|key| can_be_read(key))
    }

    pub(super) fn contains(&self, key: &QueueKey) -> bool {
        self.turns.contains_key(key)
    }

    /// A request found that this queue cannot be read. Requests cause no pause,
    /// or a client that asks again and again would hold back all other queues.
    pub(super) fn add(&mut self, key: &Arc<QueueKey>) {
        if !self.contains(key) {
            self.insert(key.clone(), false);
        }
    }

    /// A sweep failed to read this queue, which took `took`. The queue goes
    /// behind all others, so one that is damaged for good delays each of them
    /// by one pause at most.
    pub(super) fn failed(&mut self, key: &QueueKey, now: Instant, took: Duration) {
        let (key, had_failed) = match self.remove(key) {
            Some((key, turn)) => (key, turn.has_failed),
            None => (Arc::new(key.clone()), false),
        };
        self.insert(key, true);
        let pause = took
            .saturating_mul(PAUSE_FACTOR)
            .max(QUEUE_LOAD_RETRY_INTERVAL);
        // A new queue can fail while the others still pause.
        let earlier = self.pause.as_ref().map_or(now, |pause| pause.until);
        self.pause = Some(Pause {
            until: (earlier.max(now) + pause).min(now + LONGEST_PAUSE),
            for_new_queues: !had_failed,
        });
    }

    /// This queue could be read. If it had failed, storage works again, and the
    /// others do not have to wait any longer.
    pub(super) fn succeeded(&mut self, key: &QueueKey) {
        if self.remove(key).is_some() {
            self.pause = None;
        }
    }

    fn insert(&mut self, key: Arc<QueueKey>, has_failed: bool) {
        self.last_number += 1;
        let turn = Turn {
            number: self.last_number,
            has_failed,
        };
        self.turns.insert(key.clone(), turn);
        self.order.insert(self.last_number, key);
    }

    fn remove(&mut self, key: &QueueKey) -> Option<(Arc<QueueKey>, Turn)> {
        let (key, turn) = self.turns.remove_entry(key)?;
        self.order.remove(&turn.number);
        Some((key, turn))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fitz_core::runtime::routing::{Route, RouteFamily};

    fn key(queue: usize) -> QueueKey {
        let route = Route::new(format!("queue://acme/jobs/q{queue}"));
        QueueKey::from_route(RouteFamily::new(1), &route).expect("queue key")
    }

    /// Each of these queues failed once, the last one at `now`.
    fn failed_queues(queues: usize, now: Instant, took: Duration) -> LoadRetries {
        let mut retries = LoadRetries::default();
        for queue in 0..queues {
            retries.failed(&key(queue), now, took);
        }
        retries
    }

    fn next(retries: &LoadRetries, now: Instant) -> Option<QueueKey> {
        retries.next(now, |_| true).map(|key| key.as_ref().clone())
    }

    /// The time until the next turn after an attempt that took `took`.
    fn pause_after(took: Duration) -> Duration {
        let now = Instant::now();
        let retries = failed_queues(1, now, took);
        let pause = retries.pause.as_ref().expect("a pause").until - now;
        assert!(next(&retries, now + pause / 2).is_none());
        assert!(next(&retries, now + pause).is_some());
        pause
    }

    #[test]
    fn should_pause_ten_times_as_long_as_the_attempt_took() {
        // Arrange
        let attempts = [1, 500, 60_000].map(Duration::from_millis);

        // Act
        let pauses = attempts.map(pause_after);

        // Assert
        assert_eq!(pauses, [1, 5, 10].map(Duration::from_secs));
    }

    #[test]
    fn should_read_all_queues_without_a_pause_when_one_can_be_read_again() {
        // Arrange
        let now = Instant::now();
        let mut retries = failed_queues(1_000, now, Duration::from_secs(1));
        let during_the_pause = next(&retries, now);

        // Act
        retries.succeeded(&key(7));
        let mut read = 0;
        while let Some(key) = next(&retries, now) {
            retries.succeeded(&key);
            read += 1;
        }

        // Assert
        assert_eq!((during_the_pause, read), (None, 999));
    }

    /// The first queue has just joined two that failed very often.
    #[test]
    fn should_not_read_a_damaged_queue_twice_before_the_others() {
        // Arrange
        let now = Instant::now();
        let mut retries = LoadRetries::default();
        for attempt in 0..200 {
            retries.failed(&key(1 + attempt % 2), now, Duration::ZERO);
        }
        retries.failed(&key(0), now, Duration::ZERO);

        // Act
        let mut now = now;
        let order = [(); 4].map(|()| {
            now += LONGEST_PAUSE;
            let key = next(&retries, now).expect("a queue");
            retries.failed(&key, now, Duration::ZERO);
            key
        });

        // Assert
        assert_eq!(order, [key(1), key(2), key(0), key(1)]);
    }

    /// A new queue is read while a damaged one has its pause.
    #[test]
    fn should_add_up_the_pauses_of_two_attempts() {
        // Arrange
        let now = Instant::now();
        let took = Duration::from_millis(200);
        let mut retries = failed_queues(1, now, took);
        let now = now + LONGEST_PAUSE;
        retries.failed(&key(0), now, took);

        // Act
        retries.failed(&key(1), now, took);

        // Assert
        assert!(next(&retries, now + Duration::from_secs(3)).is_none());
        assert!(next(&retries, now + Duration::from_secs(4)).is_some());
    }

    #[test]
    fn should_hold_back_new_queues_only_after_a_first_failure() {
        // Arrange
        let now = Instant::now();
        let mut retries = failed_queues(1, now, Duration::ZERO);
        let after_the_first = retries.may_read_new(now);

        // Act
        retries.failed(&key(0), now, Duration::ZERO);

        // Assert
        assert!(!after_the_first);
        assert!(retries.may_read_new(now));
    }

    #[test]
    fn should_keep_the_pause_when_a_queue_that_never_failed_is_read() {
        // Arrange
        let now = Instant::now();
        let mut retries = failed_queues(1, now, Duration::ZERO);

        // Act
        retries.succeeded(&key(1));

        // Assert
        assert_eq!(next(&retries, now), None);
    }

    #[test]
    fn should_not_pause_when_a_request_cannot_read_a_queue() {
        // Arrange
        let now = Instant::now();
        let mut retries = LoadRetries::default();

        // Act
        for _ in 0..100 {
            retries.add(&Arc::new(key(0)));
        }

        // Assert
        assert_eq!(next(&retries, now), Some(key(0)));
        assert!(retries.may_read_new(now));
    }

    #[test]
    fn should_leave_most_of_the_time_to_requests_when_no_queue_can_be_read() {
        // Arrange
        let took = Duration::from_millis(500);
        let start = Instant::now();
        let mut retries = failed_queues(100, start, took);
        let (mut now, mut busy) = (start, Duration::ZERO);

        // Act
        while now < start + Duration::from_secs(1_000) {
            if let Some(key) = next(&retries, now) {
                now += took;
                busy += took;
                retries.failed(&key, now, took);
            }
            now += Duration::from_millis(50);
        }

        // Assert
        assert!(busy < (now - start) / 10, "{busy:?} of {:?}", now - start);
    }
}
