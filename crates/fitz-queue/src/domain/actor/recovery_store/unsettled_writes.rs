//! Writes that storage may still apply after it failed to confirm them.
//!
//! Storage keeps a write in its queue when its answer is late. A queue that
//! was read again without that write would overwrite it or never deliver it.
//! The queue therefore writes nothing more until storage has applied or
//! rejected the late write.

use super::{QueueStore, QueueStoreError};
use cntryl_midge::{MidgeResult, Transaction, WriteOptions};
use fitz_storage::domains::WritePolicy;
use fitz_storage::storage::write_admission::is_commit_refusal;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Submits the writes of one queue and remembers the last unconfirmed one.
#[derive(Clone, Default)]
pub(super) struct WriteTracker {
    family: Arc<FamilyWrites>,
    /// The number of this queue's unconfirmed write, or zero.
    unsettled: Arc<AtomicU64>,
    #[cfg(test)]
    late_writes: super::late_writes::LateWrites,
}

/// The unconfirmed writes of one family, numbered in the order of submission.
/// Shared by the family's thread, which submits them, and the maintenance
/// thread, which waits for storage to settle them.
#[derive(Default)]
struct FamilyWrites {
    last: AtomicU64,
    /// Storage has applied or rejected the writes up to this number.
    settled: AtomicU64,
}

impl FamilyWrites {
    /// Returns the number of the new unconfirmed write.
    fn add(&self) -> u64 {
        self.last.fetch_add(1, Ordering::AcqRel) + 1
    }
}

impl WriteTracker {
    pub(super) fn for_family(&self) -> Self {
        Self {
            family: Arc::default(),
            ..self.for_queue()
        }
    }

    pub(super) fn for_queue(&self) -> Self {
        Self {
            unsettled: Arc::default(),
            ..self.clone()
        }
    }

    /// Storage keeps the commit for up to `room_within` if it has no room.
    /// Unless it refused a failed commit, it can still apply it.
    pub(super) fn commit(
        &self,
        transaction: Transaction,
        policy: WritePolicy,
        room_within: Duration,
    ) -> MidgeResult<()> {
        let committed = self.submit(transaction, policy, room_within);
        if matches!(&committed, Err(error) if !is_commit_refusal(error)) {
            self.unsettled.store(self.family.add(), Ordering::Release);
        }
        committed
    }

    #[cfg(not(test))]
    #[allow(clippy::unused_self)]
    fn submit(
        &self,
        transaction: Transaction,
        policy: WritePolicy,
        room_within: Duration,
    ) -> MidgeResult<()> {
        transaction
            .commit(WriteOptions::from(policy).with_admission_timeout(room_within))
            .map(drop)
    }

    #[cfg(test)]
    fn submit(
        &self,
        transaction: Transaction,
        policy: WritePolicy,
        room_within: Duration,
    ) -> MidgeResult<()> {
        if let Some(error) =
            super::NEXT_COMMIT_ERRORS.with_borrow_mut(std::collections::VecDeque::pop_front)
        {
            return Err(error);
        }
        if let Some(action) = super::DURING_NEXT_COMMIT.take() {
            action();
        }
        let room_within = self.late_writes.room_within(room_within);
        let transaction = self.late_writes.submit(transaction, policy)?;
        transaction.commit(WriteOptions::from(policy).with_admission_timeout(room_within))?;
        let lost = super::NEXT_COMMIT_ERROR_AFTER_APPLY.with(|cell| cell.borrow_mut().take());
        lost.map_or(Ok(()), Err)
    }
}

impl QueueStore {
    /// The number of this queue's write that storage did not confirm.
    pub(crate) fn unsettled_write(&self) -> Option<u64> {
        Some(self.writes.unsettled.load(Ordering::Acquire)).filter(|number| *number > 0)
    }

    /// The last unconfirmed write of the family.
    pub(crate) fn last_unsettled_write(&self) -> u64 {
        self.writes.family.last.load(Ordering::Acquire)
    }

    /// Storage has applied or rejected the family's writes up to this number.
    pub(crate) fn settled_writes(&self) -> u64 {
        self.writes.family.settled.load(Ordering::Acquire)
    }

    /// Wait until storage has applied or rejected all unconfirmed writes that
    /// the family has submitted so far. Returns whether there were any.
    ///
    /// This blocks while storage is stuck, so it must not run on a family's
    /// thread or together with other maintenance.
    pub(crate) fn settle_unknown_writes(&self, family: u32) -> Result<bool, QueueStoreError> {
        let last = self.last_unsettled_write();
        if last <= self.settled_writes() {
            return Ok(false);
        }
        self.wait_for_earlier_writes(family)
            .map_err(QueueStoreError::from_midge)?;
        self.writes.family.settled.fetch_max(last, Ordering::AcqRel);
        Ok(true)
    }

    fn wait_for_earlier_writes(&self, family: u32) -> MidgeResult<()> {
        #[cfg(test)]
        self.writes.late_writes.settle()?;
        self.engine.settle_commits(family)
    }

    /// Act as if storage did not confirm a write of the family.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn add_unsettled_write_for_tests(&self) {
        self.writes.family.add();
    }

    #[cfg(test)]
    pub(crate) fn late_writes(&self) -> &super::late_writes::LateWrites {
        &self.writes.late_writes
    }
}
