//! Commits that storage may keep until it has room for them.

use super::{KvError, KvStore, KvTransaction};
use cntryl_midge::{CommitHandle, MidgeError};
use fitz_storage::domains::WritePolicy;
use fitz_storage::storage::write_admission::{is_commit_refusal, is_passing_stall};
use std::time::{Duration, Instant};

/// Longest a write waits for storage memory while the rest of its family waits
/// behind it. The request that would free the memory may be one of those.
///
/// Storage with room answers at once, but only after the work it is doing, so a
/// much shorter limit would take slow storage for full storage.
pub(crate) const ADMISSION_PROBE: Duration = Duration::from_millis(100);

/// The limit that the broker sets for other storage requests too.
pub(super) const ANSWER_LIMIT: Duration = Duration::from_mins(1);

/// Runs right before the next commit with writes reaches storage, and says
/// whether storage has room for it.
#[cfg(test)]
pub(crate) type AdmissionHook = Box<dyn FnOnce(u32, Duration) -> cntryl_midge::MidgeResult<bool>>;

#[cfg(test)]
std::thread_local! {
    static ADMISSION_HOOK: std::cell::RefCell<Option<AdmissionHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) struct AdmissionHookGuard;

#[cfg(test)]
impl Drop for AdmissionHookGuard {
    fn drop(&mut self) {
        ADMISSION_HOOK.with(|hook| hook.borrow_mut().take());
    }
}

#[cfg(test)]
pub(crate) fn inject_admission(hook: AdmissionHook) -> AdmissionHookGuard {
    ADMISSION_HOOK.with(|pending| {
        assert!(pending.borrow().is_none());
        *pending.borrow_mut() = Some(hook);
    });
    AdmissionHookGuard
}

#[cfg(test)]
fn injected_answer(family: u32, budget: Duration) -> cntryl_midge::MidgeResult<()> {
    use cntryl_midge::{WriteStall, WriteStallReason};
    let hook = ADMISSION_HOOK.with(|hook| hook.borrow_mut().take());
    if hook.map_or(Ok(true), |hook| hook(family, budget))? {
        return Ok(());
    }
    let full = WriteStall::new(WriteStallReason::MemtableMemory, "no room".to_string());
    Err(full.with_family(family).into())
}

/// A commit that storage finishes whether or not anyone waits for it.
pub(crate) struct SubmittedCommit {
    handle: CommitHandle,
    family: u32,
    answer_by: Instant,
    #[cfg(test)]
    gate: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
}

impl SubmittedCommit {
    /// The outcome, or `None` when storage has not answered within `limit`.
    ///
    /// The errors are those of [`KvTransaction::commit`].
    pub(crate) fn wait_for(&mut self, limit: Duration) -> Option<Result<(), KvError>> {
        let answer = self.handle.wait(limit)?;
        Some(
            answer
                .map(drop)
                .map_err(|error| submission_error(&error, self.family)),
        )
    }

    /// Call `notify` once when storage has answered, on a thread of storage.
    pub(crate) fn on_answer(&self, notify: impl FnOnce() + Send + 'static) {
        #[cfg(test)]
        if let Some(gate) = self.gate.clone() {
            let hold_back = move || {
                gate();
                notify();
            };
            self.handle.on_answer(move || {
                std::thread::spawn(hold_back);
            });
            return;
        }
        self.handle.on_answer(notify);
    }

    /// Whether storage had long enough to answer.
    pub(crate) fn is_overdue(&self, now: Instant) -> bool {
        now >= self.answer_by
    }

    /// Wait for the outcome. It is unknown when storage takes too long.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`KvTransaction::commit`].
    pub(crate) fn wait(self) -> Result<(), KvError> {
        let limit = self.answer_by.saturating_duration_since(Instant::now());
        self.outcome_within(limit)
    }

    /// The outcome, which is unknown when storage has not answered yet.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`KvTransaction::commit`].
    pub(crate) fn outcome(self) -> Result<(), KvError> {
        self.outcome_within(Duration::ZERO)
    }

    fn outcome_within(mut self, limit: Duration) -> Result<(), KvError> {
        self.wait_for(limit).unwrap_or_else(|| {
            let late =
                KvError::BackendError("storage did not answer the commit in time".to_string());
            Err(KvError::OutcomeUnknown(Box::new(late)))
        })
    }
}

impl KvTransaction {
    /// Commit unless storage has no room for the writes right now.
    ///
    /// # Errors
    ///
    /// Returns [`KvError::Busy`] when storage has no memory for it. Only
    /// [`KvError::OutcomeUnknown`] means that the commit may still be applied.
    pub(crate) fn commit(self, policy: WritePolicy) -> Result<(), KvError> {
        self.commit_within(policy, ADMISSION_PROBE)
    }

    /// Like [`Self::commit`], but give storage `budget` to make room.
    pub(crate) fn commit_within(
        self,
        policy: WritePolicy,
        budget: Duration,
    ) -> Result<(), KvError> {
        self.submit(policy, budget)?.wait()
    }

    /// Hand the writes to storage, which keeps them for up to `budget` until it
    /// has room. Commits of one family are applied in the order of submission.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::commit`].
    pub(crate) fn submit(
        self,
        policy: WritePolicy,
        budget: Duration,
    ) -> Result<SubmittedCommit, KvError> {
        let family = self.family;
        let options = cntryl_midge::WriteOptions::from(policy);
        let answer_by = Instant::now() + budget + self.store.answer_limit;
        #[cfg(test)]
        if self.has_writes {
            injected_answer(family, budget).map_err(|error| submission_error(&error, family))?;
        }
        #[cfg(test)]
        if let Some(observer) = &self.store.commit_observer {
            observer.lock().push(options);
        }
        #[cfg(not(test))]
        let transaction = Ok::<_, MidgeError>(self.inner);
        #[cfg(test)]
        let transaction = self.store.late_writes.submit(self.inner, options);
        let handle = transaction
            .and_then(|inner| inner.submit(options.with_admission_timeout(budget)))
            .map_err(|error| submission_error(&error, family))?;
        Ok(SubmittedCommit {
            handle,
            family,
            answer_by,
            #[cfg(test)]
            gate: self.store.commit_gate.clone(),
        })
    }
}

/// What the failure of a submitted commit says about its writes.
///
/// Closing a resource for a moment is harmless, but reopening it too early
/// loses writes, so everything but a refusal counts as an unknown outcome.
pub(super) fn submission_error(error: &MidgeError, family: u32) -> KvError {
    if is_passing_stall(error, family) {
        KvError::Busy(error.to_string())
    } else if is_commit_refusal(error) {
        KvStore::map_error(error)
    } else {
        KvError::OutcomeUnknown(Box::new(KvStore::map_error(error)))
    }
}
