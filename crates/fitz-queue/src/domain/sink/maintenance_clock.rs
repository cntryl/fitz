//! Deadlines for Queue's broker-local maintenance work.

use super::model::{QUEUE_DEDUP_SWEEP_INTERVAL, QUEUE_IDLE_SWEEP_INTERVAL};
use std::time::Instant;

pub(super) struct QueueMaintenanceClock {
    next_idle_sweep_at: Instant,
    next_dedup_sweep_at: Instant,
}

impl QueueMaintenanceClock {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            next_idle_sweep_at: now,
            next_dedup_sweep_at: now,
        }
    }

    pub(super) fn idle_sweep_due(&mut self, now: Instant) -> bool {
        if now < self.next_idle_sweep_at {
            return false;
        }
        self.next_idle_sweep_at = now + QUEUE_IDLE_SWEEP_INTERVAL;
        true
    }

    pub(super) fn dedup_sweep_due(&mut self, now: Instant) -> bool {
        if now < self.next_dedup_sweep_at {
            return false;
        }
        self.next_dedup_sweep_at = now + QUEUE_DEDUP_SWEEP_INTERVAL;
        true
    }

    #[cfg(test)]
    pub(super) fn set_next_dedup_sweep_at(&mut self, now: Instant) {
        self.next_dedup_sweep_at = now;
    }
}
