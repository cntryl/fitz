//! Whether storage takes a write now. A write that it turns away was never
//! submitted, so nothing of it can apply later.

use super::{KvError, KvStore, KvTransaction};
use fitz_storage::domains::WritePolicy;
use fitz_storage::storage::write_admission::{
    is_l0_admission_rejection, is_memory_admission_rejection,
};
use std::time::Duration;

/// Longest a write waits for storage memory while the rest of its family waits
/// behind it. The request that would free the memory may be one of those.
///
/// Storage with room answers at once, but only after the work it is doing, so a
/// much shorter limit would take slow storage for full storage.
pub(crate) const ADMISSION_PROBE: Duration = Duration::from_millis(100);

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

impl KvStore {
    /// Whether storage has room for writes in `family` within `budget`.
    ///
    /// # Errors
    ///
    /// Returns the storage error when it cannot tell.
    pub(crate) fn has_write_room(&self, family: u32, budget: Duration) -> Result<bool, KvError> {
        #[cfg(test)]
        let injected = ADMISSION_HOOK.with(|hook| hook.borrow_mut().take());
        #[cfg(test)]
        if let Some(hook) = injected {
            return hook(family, budget).map_err(|error| Self::map_error(&error));
        }
        self.engine
            .wait_for_write_stall_clear(family, budget)
            .map_err(|error| Self::map_error(&error))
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
        if self.is_admitted(budget)? {
            self.submit(policy)
        } else {
            Err(KvError::Busy(
                "storage has no memory for this write".to_string(),
            ))
        }
    }

    pub(crate) fn is_admitted(&self, budget: Duration) -> Result<bool, KvError> {
        if !self.has_writes() {
            return Ok(true);
        }
        self.store.has_write_room(self.family, budget)
    }

    /// Hand the writes to storage, which can still turn them away unapplied.
    pub(crate) fn submit(self, policy: WritePolicy) -> Result<(), KvError> {
        let options = policy.into();
        #[cfg(test)]
        if let Some(observer) = &self.store.commit_observer {
            observer.lock().push(options);
        }
        #[cfg(not(test))]
        let committed = self.inner.commit(options);
        #[cfg(test)]
        let committed = self
            .store
            .late_writes
            .submit(self.inner, options)
            .and_then(|inner| inner.commit(options));
        committed.map_err(|error| submission_error(&error, self.family))
    }
}

/// What the failure of a submitted commit says about its writes.
///
/// Midge reports every failure after a commit may have reached its log as
/// `OutcomeUnknown`. The other errors listed here are its refusals, which leave
/// nothing behind. Any further one counts as unknown too: closing a resource
/// for a moment is harmless, but reopening it too early loses writes.
pub(super) fn submission_error(error: &cntryl_midge::MidgeError, family: u32) -> KvError {
    use cntryl_midge::MidgeError;

    match error {
        error
            if is_l0_admission_rejection(error, family)
                || is_memory_admission_rejection(error, family) =>
        {
            KvError::Busy(error.to_string())
        }
        MidgeError::WriteConflict(_)
        | MidgeError::Aborted(_)
        | MidgeError::InvalidArgument(_)
        | MidgeError::ResourceLimit(_)
        | MidgeError::NoSpace(_)
        | MidgeError::WriteStall(_)
        | MidgeError::Busy(_)
        | MidgeError::Fenced(_) => KvStore::map_error(error),
        _ => KvError::OutcomeUnknown(Box::new(KvStore::map_error(error))),
    }
}
