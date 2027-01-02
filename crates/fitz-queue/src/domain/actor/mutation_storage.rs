//! Commits of client requests, which storage keeps until it has room.

use super::recovery_store::{QueueStoreError, QueueTransaction, QueueTransactionMode};
use super::{QueueActor, QueueCommit};
use std::time::{Duration, Instant};

/// How long a client request waits until storage has room.
const ADMISSION_BUDGET: Duration = Duration::from_secs(30);

pub(super) enum QueueMutationError {
    Preparation(String),
    Storage {
        message: String,
        timed_out: bool,
        /// Storage never accepts a transaction of this size.
        too_large: bool,
    },
    /// Nothing was started, because storage may still apply an earlier write.
    Unsettled,
}

impl QueueMutationError {
    pub(super) fn with_context(self, context: &str) -> Self {
        match self {
            Self::Preparation(message) => Self::Preparation(format!("{context}: {message}")),
            Self::Storage {
                message,
                timed_out,
                too_large,
            } => Self::Storage {
                message: format!("{context}: {message}"),
                timed_out,
                too_large,
            },
            Self::Unsettled => Self::Unsettled,
        }
    }

    pub(super) fn is_too_large(&self) -> bool {
        matches!(
            self,
            Self::Storage {
                too_large: true,
                ..
            }
        )
    }

    pub(super) fn into_response(self) -> crate::domain::QueueResponse {
        match self {
            Self::Preparation(message)
            | Self::Storage {
                message,
                timed_out: false,
                ..
            } => crate::domain::QueueResponse::Error { message },
            Self::Storage {
                message,
                timed_out: true,
                ..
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
        let too_large = error.is_too_large();
        Self::Storage {
            message: error.to_string(),
            timed_out,
            too_large,
        }
    }
}

impl QueueActor {
    pub(super) fn commit_ack(
        &self,
        prepare: impl FnMut(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), QueueMutationError> {
        self.commit_ack_with_admission_budget(ADMISSION_BUDGET, prepare)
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

    pub(super) fn commit_prepared(
        &self,
        txn: QueueTransaction,
        commit: QueueCommit,
        prepare: impl FnMut(&mut QueueTransaction) -> Result<(), String>,
    ) -> Result<(), QueueMutationError> {
        self.commit_prepared_with_admission_budget(txn, commit, ADMISSION_BUDGET, prepare)
    }

    /// Commit everything in `txn`, or nothing.
    pub(super) fn commit_whole(
        &self,
        txn: QueueTransaction,
        commit: QueueCommit,
    ) -> Result<(), QueueMutationError> {
        Self::commit_transaction_with_pressure_wait(txn, commit, ADMISSION_BUDGET)
            .map_err(|error| self.failed_mutation(error, commit))
    }

    pub(super) fn begin_mutation_transaction(
        &self,
    ) -> Result<QueueTransaction, QueueMutationError> {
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
                Err(error) => return Err(self.failed_mutation(error, commit)),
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

    /// Note why a commit failed.
    fn failed_mutation(&self, error: QueueStoreError, commit: QueueCommit) -> QueueMutationError {
        if error.is_unsettled() && matches!(commit, QueueCommit::Ack | QueueCommit::Enqueue) {
            if let Some(activity) = &self.activity {
                activity.interrupt();
            }
        }
        if error.is_admission_pressure(self.queue_key.family.id()) {
            fitz_core::observability::counter_inc(
                crate::domain::metrics::METRIC_ADMISSION_BUDGET_EXHAUSTED_TOTAL,
            );
        }
        QueueMutationError::from(error)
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

#[cfg(test)]
mod tests {
    use super::{QueueMutationError, QueueStoreError};
    use crate::domain::QueueResponse;

    #[test]
    fn should_preserve_timeout_when_queue_storage_fails_before_commit() {
        // Arrange
        let error = QueueStoreError::from_midge(cntryl_midge::MidgeError::Timeout(
            "begin deadline elapsed".to_string(),
        ));

        // Act
        let response = QueueMutationError::from(error)
            .with_context("Failed to begin transaction")
            .into_response();

        // Assert
        assert!(matches!(response, QueueResponse::Timeout { .. }));
    }
}
