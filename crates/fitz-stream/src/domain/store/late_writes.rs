//! Test storage that gets stuck: it queues commits and answers too late.

use cntryl_midge::{MidgeError, MidgeResult, Transaction, WriteOptions};
use std::cell::RefCell;

#[derive(Default)]
struct State {
    /// Healthy commits left before storage gets stuck.
    stuck_after: Option<usize>,
    queued: Vec<(Transaction, WriteOptions)>,
}

std::thread_local! {
    static STATE: RefCell<State> = RefCell::default();
}

/// After so many more commits of this thread, queue them and let their answers
/// time out.
pub(in crate::domain) fn get_stuck_after(commits: usize) {
    STATE.with_borrow_mut(|state| state.stuck_after = Some(commits));
}

/// Work normally again. The next commit runs behind the queued ones, as in the
/// engine.
pub(in crate::domain) fn recover() {
    STATE.with_borrow_mut(|state| state.stuck_after = None);
}

/// Let the queued commits fail instead of applying them.
pub(in crate::domain) fn reject_queued() {
    STATE.with_borrow_mut(|state| state.queued.clear());
}

pub(super) fn commit(transaction: Transaction, options: WriteOptions) -> MidgeResult<()> {
    STATE.with_borrow_mut(|state| {
        match &mut state.stuck_after {
            Some(0) => {
                state.queued.push((transaction, options));
                return Err(MidgeError::Timeout("commit still queued".into()));
            }
            Some(healthy) => *healthy -= 1,
            None => {}
        }
        for (queued, options) in state.queued.drain(..) {
            // The engine answers nobody any more, whether it applies or not.
            let _ = queued.commit(options);
        }
        transaction.commit(options)
    })
}
