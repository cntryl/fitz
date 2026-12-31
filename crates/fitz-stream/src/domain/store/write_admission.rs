use super::{
    family_to_storage_partition, PromotionTransactionFailure, StreamStore, StreamWriteMode,
};
use fitz_storage::storage::write_admission::{is_commit_refusal, is_transaction_size_rejection};
use std::time::{Duration, Instant};

#[cfg(test)]
use std::sync::atomic::Ordering;

/// Starts the error of a commit whose events may have been stored, after the
/// timeout prefix if there is one.
const COMMIT_OUTCOME_UNKNOWN: &str = "Stream commit outcome is unknown: ";

/// Whether the events of a failed commit may have been stored.
pub(in crate::domain) fn commit_outcome_is_unknown(error: &str) -> bool {
    error
        .strip_prefix(crate::domain::protocol::ERR_STREAM_TIMEOUT)
        .unwrap_or(error)
        .starts_with(COMMIT_OUTCOME_UNKNOWN)
}

/// One storage operation's budget for waiting out Midge write pressure.
pub(super) struct StreamWriteAdmission {
    family: u32,
    deadline: Instant,
    expired: fn(u32) -> String,
}

/// Whether Midge rejected the write before WAL submission, so that rebuilding
/// and retrying it cannot apply it twice.
fn is_pre_wal_rejection(error: &cntryl_midge::MidgeError, family: u32) -> bool {
    use fitz_storage::storage::write_admission as rejections;

    rejections::is_l0_admission_rejection(error, family)
        || rejections::is_memory_admission_rejection(error, family)
}

impl StreamWriteAdmission {
    pub(super) fn new(family: u64) -> Self {
        let budget = Duration::from_secs(30);
        #[cfg(test)]
        let budget = ADMISSION_BUDGET
            .with(std::cell::Cell::get)
            .unwrap_or(budget);
        Self {
            family: family_to_storage_partition(family),
            deadline: Instant::now() + budget,
            expired: |family| {
                format!(
                    "Stream storage admission remained stalled for its 30-second budget \
                     in route family {family}"
                )
            },
        }
    }

    /// A budget that also ends at the DROP request's deadline, if there is one.
    pub(super) fn within_drop(family: u64, drop_deadline: Option<Instant>) -> Self {
        let admission = Self::new(family);
        match drop_deadline {
            Some(deadline) => Self {
                deadline: admission.deadline.min(deadline),
                expired: |_| super::drop_mutation::timeout(),
                ..admission
            },
            None => admission,
        }
    }

    pub(super) fn is_rejection(&self, error: &cntryl_midge::MidgeError) -> bool {
        is_pre_wal_rejection(error, self.family)
    }

    /// Wait until Midge admits writes again, within the original budget.
    pub(super) fn wait_after_rejection(
        &self,
        storage: &fitz_storage::storage::FitzStorageEngine,
    ) -> Result<(), String> {
        // Pending flush slots can briefly outlive the write-stall hint.
        // Yield to storage work without restarting the admission budget.
        std::thread::sleep(
            self.deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(1)),
        );
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero()
            || !storage
                .wait_for_write_stall_clear(self.family, remaining)
                .map_err(|error| format!("Stream storage admission failed: {error:?}"))?
            || Instant::now() >= self.deadline
        {
            return Err((self.expired)(self.family));
        }
        Ok(())
    }
}

#[cfg(test)]
std::thread_local! {
    static ADMISSION_BUDGET: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
    static COMMIT_OUTCOMES: std::cell::RefCell<std::collections::VecDeque<Option<cntryl_midge::MidgeError>>> = const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
    static COMMIT_OUTCOMES_AFTER_APPLY: std::cell::RefCell<std::collections::VecDeque<Option<cntryl_midge::MidgeError>>> = const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
    static WORKER_HOOK: std::cell::RefCell<Option<WorkerHook>> = const { std::cell::RefCell::new(None) };
    static COMMIT_HOOK: std::cell::RefCell<Option<CommitHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
type WorkerHook = Box<
    dyn FnOnce(
            cntryl_midge::Transaction,
            cntryl_midge::WriteOptions,
        ) -> cntryl_midge::MidgeResult<()>
        + Send,
>;

#[cfg(test)]
pub(in crate::domain) fn inject_worker_hook(hook: WorkerHook) {
    WORKER_HOOK.set(Some(hook));
}

/// Carry simulated engine state with the family across storage turns.
#[cfg(test)]
pub(in crate::domain) struct Faults {
    late: super::late_writes::State,
    before: std::collections::VecDeque<Option<cntryl_midge::MidgeError>>,
    after: std::collections::VecDeque<Option<cntryl_midge::MidgeError>>,
    hook: Option<WorkerHook>,
}

#[cfg(test)]
impl Faults {
    pub(in crate::domain) fn take() -> Self {
        Self {
            late: super::late_writes::STATE.take(),
            before: COMMIT_OUTCOMES.take(),
            after: COMMIT_OUTCOMES_AFTER_APPLY.take(),
            hook: WORKER_HOOK.take(),
        }
    }
    pub(in crate::domain) fn install(self) {
        super::late_writes::STATE.set(self.late);
        COMMIT_OUTCOMES.set(self.before);
        COMMIT_OUTCOMES_AFTER_APPLY.set(self.after);
        WORKER_HOOK.set(self.hook);
    }
}

#[cfg(test)]
type CommitHook = Box<
    dyn FnOnce(
        cntryl_midge::Transaction,
        cntryl_midge::WriteOptions,
    ) -> cntryl_midge::MidgeResult<()>,
>;

#[cfg(test)]
pub(in crate::domain) struct CommitHookGuard;

#[cfg(test)]
impl Drop for CommitHookGuard {
    fn drop(&mut self) {
        COMMIT_HOOK.with(|hook| hook.borrow_mut().take());
    }
}

#[cfg(test)]
pub(in crate::domain) fn inject_commit_hook(hook: CommitHook) -> CommitHookGuard {
    COMMIT_HOOK.with(|pending| {
        assert!(pending.borrow().is_none());
        *pending.borrow_mut() = Some(hook);
    });
    CommitHookGuard
}

#[cfg(test)]
pub(super) struct AdmissionBudgetGuard;

#[cfg(test)]
impl Drop for AdmissionBudgetGuard {
    fn drop(&mut self) {
        ADMISSION_BUDGET.with(|budget| budget.set(None));
    }
}

#[cfg(test)]
pub(super) fn override_admission_budget(budget: Duration) -> AdmissionBudgetGuard {
    ADMISSION_BUDGET.with(|current| {
        assert!(current.get().is_none());
        current.set(Some(budget));
    });
    AdmissionBudgetGuard
}

#[cfg(test)]
pub(in crate::domain) struct CommitOutcomesGuard;

#[cfg(test)]
impl Drop for CommitOutcomesGuard {
    fn drop(&mut self) {
        COMMIT_OUTCOMES.with(|outcomes| outcomes.borrow_mut().clear());
    }
}

#[cfg(test)]
pub(in crate::domain) fn inject_commit_outcomes(
    outcomes: impl IntoIterator<Item = Option<cntryl_midge::MidgeError>>,
) -> CommitOutcomesGuard {
    COMMIT_OUTCOMES.with(|pending| {
        assert!(pending.borrow().is_empty());
        pending.borrow_mut().extend(outcomes);
    });
    CommitOutcomesGuard
}

#[cfg(test)]
pub(in crate::domain) struct CommitOutcomesAfterApplyGuard;

#[cfg(test)]
impl Drop for CommitOutcomesAfterApplyGuard {
    fn drop(&mut self) {
        COMMIT_OUTCOMES_AFTER_APPLY.with(|outcomes| outcomes.borrow_mut().clear());
    }
}

#[cfg(test)]
pub(in crate::domain) fn inject_commit_outcomes_after_apply(
    outcomes: impl IntoIterator<Item = Option<cntryl_midge::MidgeError>>,
) -> CommitOutcomesAfterApplyGuard {
    COMMIT_OUTCOMES_AFTER_APPLY.with(|pending| {
        assert!(pending.borrow().is_empty());
        pending.borrow_mut().extend(outcomes);
    });
    CommitOutcomesAfterApplyGuard
}

impl StreamStore {
    pub(super) fn commit_storage_transaction(
        transaction: cntryl_midge::Transaction,
        options: cntryl_midge::WriteOptions,
    ) -> cntryl_midge::MidgeResult<()> {
        #[cfg(test)]
        if let Some(hook) = WORKER_HOOK.take() {
            return hook(transaction, options);
        }
        #[cfg(test)]
        if let Some(hook) = COMMIT_HOOK.with(|pending| pending.borrow_mut().take()) {
            return hook(transaction, options);
        }
        #[cfg(test)]
        if let Some(Some(error)) =
            COMMIT_OUTCOMES.with(|outcomes| outcomes.borrow_mut().pop_front())
        {
            return Err(error);
        }
        let result = Self::submit(transaction, options);

        #[cfg(test)]
        if result.is_ok() {
            if let Some(error) = Self::report_commit_outcome_after_apply() {
                return Err(error);
            }
        }

        result
    }

    /// Hand a transaction to storage, which can apply it after its answer has
    /// timed out.
    pub(super) fn submit(
        transaction: cntryl_midge::Transaction,
        options: cntryl_midge::WriteOptions,
    ) -> cntryl_midge::MidgeResult<()> {
        #[cfg(test)]
        return super::late_writes::commit(transaction, options);
        #[cfg(not(test))]
        transaction.commit(options)
    }
}

#[cfg(test)]
impl StreamStore {
    fn report_commit_outcome_after_apply() -> Option<cntryl_midge::MidgeError> {
        COMMIT_OUTCOMES_AFTER_APPLY.with(|outcomes| outcomes.borrow_mut().pop_front().flatten())
    }
}

impl StreamStore {
    pub(super) fn commit_promotion_frontier_tx(
        &self,
        txn: cntryl_midge::Transaction,
        family: u64,
        mode: StreamWriteMode,
    ) -> Result<(), PromotionTransactionFailure> {
        let write_options = match mode {
            StreamWriteMode::Sync => self.sync_write_options,
            StreamWriteMode::Buffered => self.buffered_write_options,
        };
        #[cfg(test)]
        {
            self.promotion_frontier_commits
                .fetch_add(1, Ordering::AcqRel);
            let delay_ms = self
                .delay_next_promotion_frontier_commit_ms
                .swap(0, Ordering::AcqRel);
            std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            let should_fail = self
                .fail_next_promotion_frontier_commit
                .swap(false, Ordering::AcqRel);

            if should_fail {
                return Err(PromotionTransactionFailure::Other(
                    "Injected stream commit failure".to_string(),
                ));
            }
            if self
                .fence_next_promotion_frontier_commit
                .swap(false, Ordering::AcqRel)
            {
                self.advance_family_writer_epoch(family)
                    .map_err(PromotionTransactionFailure::Other)?;
                return Err(PromotionTransactionFailure::WriteConflict);
            }
            if self
                .conflict_next_promotion_frontier_commit
                .swap(false, Ordering::AcqRel)
            {
                return Err(PromotionTransactionFailure::WriteConflict);
            }
        }
        #[cfg(feature = "benchkit")]
        let timing = crate::commit_timing::before_sync(&self.db);
        #[cfg(feature = "test-support")]
        let started = std::time::Instant::now();
        let committed = Self::commit_storage_transaction(txn, write_options);
        #[cfg(feature = "test-support")]
        if committed.is_ok() {
            crate::testkit::persistence::applied(&self.db, started);
        }
        #[cfg(feature = "benchkit")]
        crate::commit_timing::after_sync(timing, &self.db, family);
        committed.map_err(|error| match error {
            cntryl_midge::MidgeError::WriteConflict(_) => {
                PromotionTransactionFailure::WriteConflict
            }
            other if is_pre_wal_rejection(&other, family_to_storage_partition(family)) => {
                PromotionTransactionFailure::AdmissionRejected
            }
            other if is_transaction_size_rejection(&other) => {
                PromotionTransactionFailure::TooLarge(format!("midge commit error: {other:?}"))
            }
            other if is_commit_refusal(&other) => {
                PromotionTransactionFailure::Other(format!("midge commit error: {other:?}"))
            }
            error => {
                let prefix = if matches!(&error, cntryl_midge::MidgeError::Timeout(_)) {
                    crate::domain::protocol::ERR_STREAM_TIMEOUT
                } else {
                    ""
                };
                PromotionTransactionFailure::Ambiguous(format!(
                    "{prefix}{COMMIT_OUTCOME_UNKNOWN}{error:?}"
                ))
            }
        })?;

        Ok(())
    }
}
