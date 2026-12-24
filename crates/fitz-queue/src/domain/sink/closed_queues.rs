//! Queues that take no requests, because storage may still apply a write that
//! it did not confirm.
//!
//! The maintenance thread waits for storage. The next sweep of the family then
//! reads the queues again and opens them.

use crate::domain::QueueKey;
use std::collections::HashMap;
use std::sync::Arc;

/// Most queues that one family closes separately. While there are more, the
/// whole family is closed, so that no further write can go unconfirmed.
const MAX_CLOSED_QUEUES: usize = 64;

/// Storage has to settle the unconfirmed writes up to the number of a queue.
#[derive(Default)]
pub(super) struct ClosedQueues(HashMap<Arc<QueueKey>, u64>);

impl ClosedQueues {
    pub(super) fn close(&mut self, key: Arc<QueueKey>, write: u64) {
        let is_new = self.0.get(&key).is_none_or(|earlier| *earlier < write);
        if is_new {
            tracing::warn!(
                domain = "queue",
                queue = ?key,
                "Storage did not confirm a queue write; the queue is closed until storage settles it"
            );
            self.0.insert(key, write);
        }
    }

    pub(super) fn open(&mut self, key: &QueueKey) {
        self.0.remove(key);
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

    /// Whether this queue can be read again, once storage has settled the
    /// unconfirmed writes up to `settled`.
    pub(super) fn is_settled(&self, key: &QueueKey, settled: u64) -> bool {
        self.0.get(key).is_some_and(|write| *write <= settled)
    }
}
