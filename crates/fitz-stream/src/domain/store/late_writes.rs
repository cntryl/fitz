//! Test storage that gets stuck: it queues commits and answers too late.

use cntryl_midge::{MidgeError, MidgeResult, Transaction, WriteOptions};
use std::cell::RefCell;
use std::time::Duration;

#[derive(Default)]
pub(in crate::domain) struct State {
    /// Healthy commits left before storage gets stuck.
    stuck_after: Option<usize>,
    /// How long a commit waits for storage that is stuck.
    timeout: Duration,
    queued: Vec<(Transaction, WriteOptions)>,
}

std::thread_local! {
    pub(super) static STATE: RefCell<State> = RefCell::default();
}

/// After so many more commits of this thread, queue them and let their answers
/// time out.
pub(in crate::domain) fn get_stuck_after(commits: usize) {
    STATE.with_borrow_mut(|state| state.stuck_after = Some(commits));
}

/// Get stuck now, and let every commit wait for `timeout`.
pub(in crate::domain) fn get_stuck_for(timeout: Duration) {
    get_stuck_after(0);
    STATE.with_borrow_mut(|state| state.timeout = timeout);
}

/// How many commits have waited in vain since storage got stuck.
pub(in crate::domain) fn waits() -> usize {
    STATE.with_borrow(|state| state.queued.len())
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
    STATE
        .with_borrow_mut(|state| {
            match &mut state.stuck_after {
                Some(0) => {
                    std::thread::sleep(state.timeout);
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
        .map(drop)
}
