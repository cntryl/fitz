//! Test storage that answers a commit too late, and settles it on request.

use cntryl_midge::{MidgeError, MidgeResult, Transaction, WriteOptions};
use parking_lot::Mutex;
use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct LateWrites(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    is_stuck: bool,
    queued: Vec<(Transaction, WriteOptions)>,
}

impl LateWrites {
    /// From now on, commits are queued and their answers time out.
    pub(crate) fn get_stuck(&self) {
        self.0.lock().is_stuck = true;
    }

    /// Work normally again. The next settling applies what is still queued.
    pub(crate) fn recover(&self) {
        self.0.lock().is_stuck = false;
    }

    /// Let the queued commits fail instead of applying them.
    pub(crate) fn reject_queued(&self) {
        self.0.lock().queued.clear();
    }

    /// Hand the transaction back to commit it, unless storage is stuck.
    pub(super) fn submit(
        &self,
        transaction: Transaction,
        options: WriteOptions,
    ) -> MidgeResult<Transaction> {
        let mut state = self.0.lock();
        if state.is_stuck {
            state.queued.push((transaction, options));
            return Err(MidgeError::OutcomeUnknown("commit still queued".into()));
        }
        Ok(transaction)
    }

    pub(super) fn settle(&self) -> MidgeResult<()> {
        let mut state = self.0.lock();
        if state.is_stuck {
            return Err(MidgeError::Timeout("barrier still queued".into()));
        }
        for (transaction, options) in state.queued.drain(..) {
            transaction.commit(options)?;
        }
        Ok(())
    }
}
