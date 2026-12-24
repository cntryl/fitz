//! How often a pattern was published to, in bounded memory.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

pub(super) struct PublishActivity {
    publishes_total: u64,
    recent_publishes: VecDeque<(Instant, usize)>,
}

impl PublishActivity {
    pub(super) fn new() -> Self {
        Self {
            publishes_total: 0,
            recent_publishes: VecDeque::new(),
        }
    }

    pub(super) fn record_publish(&mut self, now: Instant) {
        self.prune_recent_publishes(now);
        self.publishes_total = self.publishes_total.saturating_add(1);
        if let Some((bucket_at, count)) = self.recent_publishes.back_mut() {
            if now.saturating_duration_since(*bucket_at) < Duration::from_secs(1) {
                *count = count.saturating_add(1);
                return;
            }
        }
        self.recent_publishes.push_back((now, 1));
    }

    pub(super) fn publishes_total(&self) -> u64 {
        self.publishes_total
    }

    pub(super) fn publishes_per_minute(&mut self, now: Instant) -> f64 {
        self.prune_recent_publishes(now);
        let recent_count = self
            .recent_publishes
            .iter()
            .fold(0_usize, |total, (_, count)| total.saturating_add(*count));
        usize_to_f64(recent_count)
    }

    fn prune_recent_publishes(&mut self, now: Instant) {
        while let Some((oldest, _)) = self.recent_publishes.front().copied() {
            if now.saturating_duration_since(oldest) <= Duration::from_mins(1) {
                break;
            }
            self.recent_publishes.pop_front();
        }
    }
}

fn usize_to_f64(value: usize) -> f64 {
    f64::from(u32::try_from(value).unwrap_or(u32::MAX))
}

#[cfg(test)]
mod tests {
    use super::PublishActivity;
    use std::time::{Duration, Instant};

    #[test]
    fn should_aggregate_recent_publishes_into_second_buckets() {
        // Arrange
        let start = Instant::now();
        let mut activity = PublishActivity::new();

        // Act
        activity.record_publish(start);
        activity.record_publish(start + Duration::from_millis(500));

        // Assert
        assert_eq!(activity.recent_publishes.len(), 1);
        assert!(
            (activity.publishes_per_minute(start + Duration::from_millis(500)) - 2.0).abs()
                < f64::EPSILON
        );
    }

    #[test]
    fn should_bound_recent_publish_buckets_to_the_rolling_window() {
        // Arrange
        let start = Instant::now();
        let mut activity = PublishActivity::new();

        // Act
        for second in 0..=120 {
            activity.record_publish(start + Duration::from_secs(second));
        }

        // Assert
        assert!(activity.recent_publishes.len() <= 61);
        assert!(
            (activity.publishes_per_minute(start + Duration::from_secs(120)) - 61.0).abs()
                < f64::EPSILON
        );
    }

    #[test]
    fn should_report_no_recent_publishes_when_publishing_stopped_a_minute_ago() {
        // Arrange
        let start = Instant::now();
        let mut activity = PublishActivity::new();
        activity.record_publish(start);

        // Act
        let rate = activity.publishes_per_minute(start + Duration::from_secs(61));

        // Assert
        assert!(rate.abs() < f64::EPSILON);
        assert_eq!(activity.publishes_total(), 1);
    }
}
