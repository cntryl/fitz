//! Test storage that does not confirm a commit, or applies it too late, and
//! settles it on request.

use cntryl_midge::{MidgeError, MidgeResult, Transaction};
use fitz_storage::domains::WritePolicy;
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Default)]
pub(crate) struct LateWrites(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    next: Option<Unconfirmed>,
    /// Commits that are confirmed before that one.
    confirmed_before: usize,
    is_stuck: bool,
    queued: Vec<(Transaction, WritePolicy)>,
    before_next: Option<Box<dyn FnOnce() + Send>>,
    room_limit: Option<Duration>,
}

/// What happens to a commit whose outcome is reported as unknown.
enum Unconfirmed {
    Applied,
    Queued,
}

impl LateWrites {
    /// Queue the next commit and answer that its outcome is unknown.
    pub(crate) fn delay_next(&self) {
        self.0.lock().next = Some(Unconfirmed::Queued);
    }

    /// The same for the commit after `confirmed` others.
    pub(crate) fn delay_after(&self, confirmed: usize) {
        self.delay_next();
        self.0.lock().confirmed_before = confirmed;
    }

    /// Apply the next commit and answer that its outcome is unknown.
    pub(crate) fn lose_next_answer(&self) {
        self.0.lock().next = Some(Unconfirmed::Applied);
    }

    /// From now on, no commit waits longer than this for room in storage.
    pub(crate) fn limit_wait_for_room(&self, limit: Duration) {
        self.0.lock().room_limit = Some(limit);
    }

    pub(super) fn room_within(&self, asked: Duration) -> Duration {
        self.0
            .lock()
            .room_limit
            .map_or(asked, |limit| limit.min(asked))
    }

    /// Do something before the next commit is submitted.
    pub(crate) fn before_next(&self, action: impl FnOnce() + Send + 'static) {
        self.0.lock().before_next = Some(Box::new(action));
    }

    /// From now on, every commit is queued and none is settled.
    pub(crate) fn get_stuck(&self) {
        self.0.lock().is_stuck = true;
    }

    /// From now on, every commit is confirmed again.
    pub(crate) fn recover(&self) {
        let mut state = self.0.lock();
        state.is_stuck = false;
        state.next = None;
        state.confirmed_before = 0;
    }

    pub(crate) fn queued(&self) -> usize {
        self.0.lock().queued.len()
    }

    /// Apply the queued commits now, before anybody waits for them.
    pub(crate) fn land(&self) {
        for (transaction, policy) in std::mem::take(&mut self.0.lock().queued) {
            // Storage can still reject a commit that it applies late.
            let _ = transaction.commit(policy.into());
        }
    }

    /// Reject the queued commits. They never land.
    pub(crate) fn reject(&self) {
        self.0.lock().queued.clear();
    }

    /// Hand the transaction back to commit it, unless it has to be late.
    pub(super) fn submit(
        &self,
        transaction: Transaction,
        policy: WritePolicy,
    ) -> MidgeResult<Transaction> {
        let mut state = self.0.lock();
        if let Some(action) = state.before_next.take() {
            action();
        }
        if state.confirmed_before > 0 && !state.is_stuck {
            state.confirmed_before -= 1;
            return Ok(transaction);
        }
        match state.next.take() {
            _ if state.is_stuck => state.queued.push((transaction, policy)),
            Some(Unconfirmed::Queued) => state.queued.push((transaction, policy)),
            Some(Unconfirmed::Applied) => transaction.commit(policy.into()).map(drop)?,
            None => return Ok(transaction),
        }
        Err(MidgeError::OutcomeUnknown("no answer in time".into()))
    }

    pub(super) fn settle(&self) -> MidgeResult<()> {
        if self.0.lock().is_stuck {
            return Err(MidgeError::Timeout("barrier still queued".into()));
        }
        self.land();
        Ok(())
    }
}
