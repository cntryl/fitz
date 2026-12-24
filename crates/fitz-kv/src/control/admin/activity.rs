//! Live figures of open transactions.

use super::model::KvTransaction;
use parking_lot::Mutex;
use std::time::Instant;

/// What an open transaction has done so far. Its session actor updates this and
/// admins read it, so showing a transaction costs its operations nothing more.
#[derive(Debug)]
pub(crate) struct KvTransactionActivity(Mutex<Progress>);

#[derive(Debug, Clone, Copy)]
struct Progress {
    operations: usize,
    last_request_finished: Instant,
}

impl KvTransactionActivity {
    pub(crate) fn started_now() -> Self {
        Self(Mutex::new(Progress {
            operations: 0,
            last_request_finished: Instant::now(),
        }))
    }

    /// Record that a request for this transaction was answered.
    pub(crate) fn finish_request(&self, ran_operation: bool) {
        let mut progress = self.0.lock();
        progress.operations += usize::from(ran_operation);
        progress.last_request_finished = Instant::now();
    }

    /// How long the client had been quiet at `now`. A client is waiting for the
    /// broker, not quiet, until its last request is answered.
    pub(crate) fn idle_for(&self, now: Instant) -> std::time::Duration {
        now.saturating_duration_since(self.0.lock().last_request_finished)
    }

    pub(super) fn apply_to(&self, row: &mut KvTransaction) {
        let progress = *self.0.lock();
        row.operations_count = progress.operations;
        row.idle_seconds = progress.last_request_finished.elapsed().as_secs();
    }

    #[cfg(test)]
    pub(crate) fn age_for_tests(&self, by: std::time::Duration) {
        let mut progress = self.0.lock();
        progress.last_request_finished = progress
            .last_request_finished
            .checked_sub(by)
            .expect("test clock supports the requested age");
    }
}
