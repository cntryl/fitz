//! Actor-owned mutation retries require Midge's pre-WAL L0 admission rejection.

use super::recovery_store::{QueueStoreError, QueueTransaction, QueueTransactionMode};
use super::{QueueActor, QueueCommit};
use std::time::{Duration, Instant};

pub(super) enum QueueMutationError {
    Preparation(String),
    Storage {
        message: String,
        timed_out: bool,
    },
    /// Nothing was started, because storage may still apply an earlier write.
    Unsettled,
}

impl QueueMutationError {
    pub(super) fn with_context(self, context: &str) -> Self {
        match self {
            Self::Preparation(message) => Self::Preparation(format!("{context}: {message}")),
            Self::Storage { message, timed_out } => Self::Storage {
                message: format!("{context}: {message}"),
                timed_out,
            },
            Self::Unsettled => Self::Unsettled,
        }
    }

    pub(super) fn into_response(self) -> crate::domain::QueueResponse {
        match self {
            Self::Preparation(message)
            | Self::Storage {
                message,
                timed_out: false,
            } => crate::domain::QueueResponse::Error { message },
            Self::Storage {
                message,
                timed_out: true,
            } => crate::domain::QueueResponse::Timeout { message },
            Self::Unsettled => crate::domain::QueueResponse::Unsettled,
        }
    }
}

impl std::fmt::Display for QueueMutationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Preparation(message) | Self::Storage { message, .. } => {
                formatter.write_str(message)
            }
            Self::Unsettled => formatter.write_str(crate::domain::protocol::UNSETTLED_WRITE),
        }
    }
}

impl From<String> for QueueMutationError {
    fn from(message: String) -> Self {
        Self::Preparation(message)
    }
}

impl From<QueueStoreError> for QueueMutationError {
    fn from(error: QueueStoreError) -> Self {
        if error.is_unsettled() {
            return Self::Unsettled;
        }
        let timed_out = error.is_timeout();
        Self::Storage {
            message: error.to_string(),
            timed_out,
        }
    }
}

impl QueueActor {
    pub(super) fn commit_ack_with_admission_retry(
        &self,
        prepare: impl FnMut(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), QueueMutationError> {
        self.commit_ack_with_admission_budget(Duration::from_secs(30), prepare)
    }

    pub(super) fn commit_ack_with_admission_budget(
        &self,
        budget: Duration,
        mut prepare: impl FnMut(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), QueueMutationError> {
        let txn = super::ack_timing::measure(true, super::ack_timing::Phase::Preparation, || {
            let mut txn = self.begin_mutation_transaction()?;
            prepare(&mut txn)?;
            Ok::<_, QueueMutationError>(txn)
        })?;
        self.commit_prepared_with_admission_budget(txn, QueueCommit::Ack, budget, prepare)
    }

    pub(super) fn commit_prepared_with_admission_retry(
        &self,
        txn: QueueTransaction,
        commit: QueueCommit,
        prepare: impl FnMut(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), QueueMutationError> {
        self.commit_prepared_with_admission_budget(txn, commit, Duration::from_secs(30), prepare)
    }

    fn begin_mutation_transaction(&self) -> Result<QueueTransaction, QueueMutationError> {
        self.persistence
            .store
            .begin(self.queue_key.family.id(), QueueTransactionMode::ReadWrite)
            .map_err(|error| {
                QueueMutationError::from(error)
                    .with_context("Failed to begin queue mutation transaction")
            })
    }

    fn commit_prepared_with_admission_budget(
        &self,
        mut txn: QueueTransaction,
        commit: QueueCommit,
        budget: Duration,
        mut prepare: impl FnMut(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), QueueMutationError> {
        let deadline = Instant::now() + budget;
        let mut with_trace_contexts = self.may_have_trace_contexts;
        loop {
            match Self::commit_transaction_with_pressure_wait(
                txn,
                commit,
                deadline.saturating_duration_since(Instant::now()),
            ) {
                Ok(()) => return Ok(()),
                // They are optional, and the message may fit without them.
                Err(error) if error.is_too_large() && with_trace_contexts => {
                    with_trace_contexts = false;
                }
                Err(error)
                    if error.is_l0_admission_rejection(self.queue_key.family.id())
                        && Instant::now() < deadline =>
                {
                    // The actor owns this queue's mutation plan. Midge rejected it
                    // before WAL submission, so restaging cannot duplicate the write.
                    // Admission is checked again within the original wait budget.
                    fitz_core::observability::counter_inc(
                        crate::domain::metrics::METRIC_L0_ADMISSION_RETRIES_TOTAL,
                    );
                }
                Err(error) => {
                    if error.is_unsettled()
                        && matches!(commit, QueueCommit::Ack | QueueCommit::Enqueue)
                    {
                        if let Some(activity) = &self.activity {
                            activity.interrupt();
                        }
                    }
                    if error.is_admission_pressure(self.queue_key.family.id())
                        && Instant::now() >= deadline
                    {
                        fitz_core::observability::counter_inc(
                            crate::domain::metrics::METRIC_ADMISSION_BUDGET_EXHAUSTED_TOTAL,
                        );
                    }
                    return Err(QueueMutationError::from(error));
                }
            }
            txn = super::ack_timing::measure(
                matches!(commit, QueueCommit::Ack),
                super::ack_timing::Phase::Preparation,
                || {
                    let mut txn = self.begin_mutation_transaction()?;
                    if !with_trace_contexts {
                        txn.leave_out_trace_contexts();
                    }
                    prepare(&mut txn)?;
                    Ok::<_, QueueMutationError>(txn)
                },
            )?;
        }
    }

    /// Repeat a mutation without trace contexts, if storage found it too large.
    /// Any other `error` stays.
    pub(super) fn retry_without_trace_contexts(
        &self,
        error: &QueueStoreError,
        commit: QueueCommit,
        prepare: impl FnOnce(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), String> {
        if !error.is_too_large() || !self.may_have_trace_contexts {
            return Err(format!("{error:?}"));
        }
        let mut txn = self
            .begin_mutation_transaction()
            .map_err(|error| error.to_string())?;
        txn.leave_out_trace_contexts();
        prepare(&mut txn)?;
        Self::commit_transaction(txn, commit).map_err(|error| format!("{error:?}"))
    }
}
