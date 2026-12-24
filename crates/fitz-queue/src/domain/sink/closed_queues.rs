//! Queues that take no requests, because storage may still apply a write that
//! it did not confirm.
//!
//! The maintenance thread waits for storage. The next sweep of the family then
//! reads the queues again and opens them.

use crate::domain::QueueKey;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

/// Most queues that one family closes separately. While there are more, the
/// whole family is closed, so that no further write can go unconfirmed.
const MAX_CLOSED_QUEUES: usize = 64;

#[derive(Default)]
pub(super) struct ClosedQueues(HashMap<Arc<QueueKey>, Closing>);

struct Closing {
    /// Storage has to settle the unconfirmed writes up to this number.
    write: u64,
    /// The queue could not be read again. Try once more at this time.
    retry_at: Option<Instant>,
}

impl ClosedQueues {
    pub(super) fn close(&mut self, key: Arc<QueueKey>, write: u64) {
        let is_new = self.0.get(&key).is_none_or(|closing| closing.write < write);
        if is_new {
            tracing::warn!(
                domain = "queue",
                queue = ?key,
                "Storage did not confirm a queue write; the queue is closed until storage settles it"
            );
            let retry_at = None;
            self.0.insert(key, Closing { write, retry_at });
        }
    }

    pub(super) fn open(&mut self, key: &QueueKey) {
        self.0.remove(key);
    }

    pub(super) fn retry_at(&mut self, key: &QueueKey, at: Instant) {
        if let Some(closing) = self.0.get_mut(key) {
            closing.retry_at = Some(at);
        }
    }

    pub(super) fn contains(&self, key: &QueueKey) -> bool {
        self.0.contains_key(key)
    }

    pub(super) fn is_whole_family(&self) -> bool {
        self.0.len() > MAX_CLOSED_QUEUES
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &Arc<QueueKey>> {
        self.0.keys()
    }

    /// Queues that can be read again, once storage has settled the unconfirmed
    /// writes up to `settled`.
    pub(super) fn settled(&self, settled: u64, now: Instant) -> Vec<Arc<QueueKey>> {
        let is_settled = |closing: &Closing| {
            closing.write <= settled && closing.retry_at.is_none_or(|at| at <= now)
        };
        self.0
            .iter()
            .filter(|(_, closing)| is_settled(closing))
            .map(|(key, _)| key.clone())
            .collect()
    }
}
