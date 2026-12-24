//! When to try again to read queues that could not be read.

use super::model::QUEUE_LOAD_RETRY_INTERVAL;
use std::time::{Duration, Instant};

/// How much longer than the attempts the pauses between them are.
const PAUSE_FACTOR: u32 = 10;

/// One schedule for all queues of a family. An attempt can take long, and the
/// family serves nobody meanwhile. Each attempt therefore moves the next ones
/// back by ten times its own duration, so that all of them together take about
/// a tenth of the time at most, however many queues cannot be read.
#[derive(Default)]
pub(super) struct LoadRetries {
    next_at: Option<Instant>,
}

impl LoadRetries {
    /// When to read a queue again after an attempt that took `took` and failed
    /// at `now`.
    pub(super) fn schedule(&mut self, now: Instant, took: Duration) -> Instant {
        let next_at = self.next_at.map_or(now, |at| at.max(now)) + took * PAUSE_FACTOR;
        self.next_at = Some(next_at);
        next_at.max(now + QUEUE_LOAD_RETRY_INTERVAL)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_pause_longer_after_a_long_attempt() {
        // Arrange
        let mut retries = LoadRetries::default();
        let now = Instant::now();

        // Act
        let retry_at = retries.schedule(now, Duration::from_secs(2));

        // Assert
        assert_eq!(retry_at, now + Duration::from_secs(20));
    }

    #[test]
    fn should_try_again_after_one_second_when_attempts_are_short() {
        // Arrange
        let mut retries = LoadRetries::default();
        let now = Instant::now();

        // Act
        let retry_at = [(); 3].map(|()| retries.schedule(now, Duration::from_millis(10)));

        // Assert
        assert_eq!(retry_at, [now + Duration::from_secs(1); 3]);
    }

    /// 100 queues that take 100 milliseconds each would fill the whole time if
    /// each of them was tried again after a second.
    #[test]
    fn should_leave_most_of_the_time_to_requests_when_many_queues_cannot_be_read() {
        // Arrange
        let mut retries = LoadRetries::default();
        let took = Duration::from_millis(100);
        let start = Instant::now();
        let mut now = start;
        let mut due = vec![start; 100];
        let mut busy = Duration::ZERO;

        // Act
        while now < start + Duration::from_secs(1_000) {
            let next = due.iter_mut().min().expect("a queue");
            now = now.max(*next) + took;
            busy += took;
            *next = retries.schedule(now, took);
        }

        // Assert
        assert!(busy < (now - start) / 8, "{busy:?} of {:?}", now - start);
    }
}
