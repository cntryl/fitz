//! Enqueue times of the oldest messages in queues that are only stored.

use crate::domain::actor::stored_summary::StoredQueueSummary;
use std::collections::BTreeMap;

/// Kept up to date with every stored queue, because a family can have many of
/// them and answers no command while it reads them all.
#[derive(Default)]
pub(super) struct StoredAges {
    ready: Times,
    waiting: Times,
}

impl StoredAges {
    pub(super) fn add(&mut self, summary: &StoredQueueSummary) {
        self.ready.add(summary.oldest_ready_at_ms);
        self.waiting.add(summary.oldest_waiting_at_ms);
    }

    pub(super) fn remove(&mut self, summary: &StoredQueueSummary) {
        self.ready.remove(summary.oldest_ready_at_ms);
        self.waiting.remove(summary.oldest_waiting_at_ms);
    }

    /// The oldest ready and the oldest waiting message.
    pub(super) fn oldest_at_ms(&self) -> (Option<u64>, Option<u64>) {
        (self.ready.oldest(), self.waiting.oldest())
    }
}

/// How many queues have each time.
#[derive(Default)]
struct Times(BTreeMap<u64, usize>);

impl Times {
    fn add(&mut self, at_ms: Option<u64>) {
        if let Some(at_ms) = at_ms {
            *self.0.entry(at_ms).or_default() += 1;
        }
    }

    fn remove(&mut self, at_ms: Option<u64>) {
        let Some(at_ms) = at_ms else {
            return;
        };
        if let Some(queues) = self.0.get_mut(&at_ms) {
            *queues -= 1;
            if *queues == 0 {
                self.0.remove(&at_ms);
            }
        }
    }

    fn oldest(&self) -> Option<u64> {
        self.0.first_key_value().map(|(at_ms, _)| *at_ms)
    }
}
