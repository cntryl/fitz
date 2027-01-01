//! Midge write rejections that prove the write never took effect.

use cntryl_midge::{MidgeError, ResourceLimitReason, WriteStallReason};

/// Whether `family` had no free L0 slot. Compaction frees one.
#[must_use]
pub fn is_l0_admission_rejection(error: &MidgeError, family: u32) -> bool {
    matches!(error, MidgeError::WriteStall(stall)
        if stall.reason() == WriteStallReason::L0Slots && stall.family() == Some(family))
}

/// Whether Midge refused a write to `family` for pressure that passes without
/// any help, such as a missing L0 slot or full memtable memory.
#[must_use]
pub fn is_passing_stall(error: &MidgeError, family: u32) -> bool {
    matches!(error, MidgeError::WriteStall(stall)
        if stall.reason().can_clear() && stall.family().is_none_or(|stalled| stalled == family))
}

/// Whether Midge refused a transaction for its size. The same transaction is
/// always refused, and smaller ones are not.
#[must_use]
pub fn is_transaction_size_rejection(error: &MidgeError) -> bool {
    matches!(error, MidgeError::ResourceLimit(limit)
        if matches!(limit.reason(), ResourceLimitReason::TransactionTooLarge { .. }))
}

/// Whether Midge refused a commit, so that none of its writes can ever apply.
///
/// Midge reports every failure after a commit may have reached its log as
/// `OutcomeUnknown`. Its own `is_definite_refusal` leaves out the errors added
/// here, because storage can also raise them outside a commit. Take any other
/// one for an unknown outcome too: settling a commit for nothing is harmless,
/// but missing a late one loses writes.
#[must_use]
pub fn is_commit_refusal(error: &MidgeError) -> bool {
    error.is_definite_refusal()
        || matches!(
            error,
            MidgeError::Aborted(_)
                | MidgeError::InvalidArgument(_)
                | MidgeError::NoSpace(_)
                | MidgeError::Fenced(_)
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions, WriteStall};

    const MEMTABLE_BYTES: usize = 1024 * 1024;

    fn commit_row(engine: &Engine, family: u32, bytes: usize) -> cntryl_midge::MidgeResult<()> {
        let mut txn = engine
            .begin_tx(family, TransactionMode::ReadWrite)
            .expect("begin write");
        txn.put(b"row".to_vec(), vec![7; bytes], None)
            .expect("stage row");
        txn.commit(WriteOptions::best_effort())
    }

    /// Two families whose memtables reach Midge's hard limit after one 3 MiB row.
    fn small_engine(directory: &tempfile::TempDir) -> Engine {
        let options = OpenOptions::local(directory.path())
            .with_memtable_size_limit(MEMTABLE_BYTES)
            .with_memtable_flush_threshold(MEMTABLE_BYTES)
            .build()
            .expect("build Midge options");
        let engine = Engine::open(options).expect("open Midge engine");
        for name in ["cf_1", "cf_2"] {
            engine
                .create_column_family(name)
                .expect("create column family");
        }
        engine
    }

    #[test]
    fn should_recognize_the_real_midge_memory_budget_rejection() {
        // Arrange
        let directory = tempfile::tempdir().expect("create Midge directory");
        let engine = small_engine(&directory);
        commit_row(&engine, 1, 3 * MEMTABLE_BYTES).expect("the write that causes pressure");

        // Act
        let rejection = commit_row(&engine, 1, 1).expect_err("the family is under pressure");

        // Assert
        assert!(is_passing_stall(&rejection, 1), "{rejection}");
        assert!(!is_passing_stall(&rejection, 2));
    }

    #[test]
    fn should_expect_only_a_stall_of_the_same_family_to_pass() {
        // Arrange
        let stall = |reason| WriteStall::new(reason, "stalled".to_string());
        let errors = [
            stall(WriteStallReason::MemtableMemory).with_family(1),
            stall(WriteStallReason::QueueFull),
            stall(WriteStallReason::MemtableMemory).with_family(10),
            stall(WriteStallReason::ShuttingDown),
        ]
        .map(MidgeError::from);

        // Act
        let passes = errors.map(|error| is_passing_stall(&error, 1));

        // Assert
        assert_eq!(passes, [true, true, false, false]);
    }

    #[test]
    fn should_recognize_the_real_midge_retired_memtable_rejection() {
        // Arrange
        let directory = tempfile::tempdir().expect("create Midge directory");
        let engine = small_engine(&directory);
        commit_row(&engine, 1, 3 * MEMTABLE_BYTES).expect("the write that causes pressure");
        let reader = engine
            .begin_tx(1, TransactionMode::ReadOnly)
            .expect("begin read");
        let mut rows = reader
            .scan(&cntryl_midge::Query::new())
            .expect("open a scan that holds the memtable");
        let family = engine
            .list_column_families()
            .expect("list column families")
            .into_iter()
            .find(|family| family.id() == 1)
            .expect("family 1 exists");
        engine.flush_cf(&family).expect("retire the held memtable");

        // Act
        let rejection = commit_row(&engine, 2, 1).expect_err("retired memory is still held");

        // Assert
        assert!(is_passing_stall(&rejection, 2), "{rejection}");
        assert!(rows.next().is_some(), "the scan outlives the rejection");
    }

    #[test]
    fn should_recognize_the_real_midge_transaction_size_rejection() {
        // Arrange: this budget replays at most 1 MiB per transaction.
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "prefix")
            .memory_budget(cntryl_midge::MemoryBudget::Bytes(16 * 1024 * 1024))
            .build()
            .expect("build Midge options");
        let engine = Engine::open(options).expect("open Midge engine");
        engine
            .create_column_family("cf_1")
            .expect("create column family");

        // Act
        let rejection = commit_row(&engine, 1, 2 * 1024 * 1024).expect_err("the row is too large");
        let smaller = commit_row(&engine, 1, 256 * 1024);

        // Assert
        assert!(is_transaction_size_rejection(&rejection), "{rejection}");
        assert!(rejection.is_definite_refusal());
        assert!(smaller.is_ok(), "{smaller:?}");
    }

    #[test]
    fn should_know_that_a_stopped_engine_did_not_store_a_commit() {
        // Arrange: an engine that stops without waiting for its transactions.
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::local(directory.path())
            .drop_transaction_wait_timeout(std::time::Duration::ZERO)
            .build()
            .expect("build Midge options");
        let engine = Engine::open(options.clone()).expect("open Midge engine");
        let family = engine
            .create_column_family("cf_1")
            .expect("create column family")
            .id();
        let mut txn = engine
            .begin_tx(family, TransactionMode::ReadWrite)
            .expect("begin write");
        txn.put(b"row".to_vec(), b"value".to_vec(), None)
            .expect("stage row");
        drop(engine);
        let successor = open_once_released(&options);

        // Act
        let rejection = txn
            .commit(WriteOptions::sync())
            .expect_err("the engine has stopped");

        // Assert
        let stored = successor
            .begin_tx(family, TransactionMode::ReadOnly)
            .expect("begin read")
            .get(b"row")
            .expect("read row");
        assert!(is_commit_refusal(&rejection), "{rejection}");
        assert_eq!(stored, None);
    }

    /// Open the database as soon as the engine before has given up its lease.
    fn open_once_released(options: &OpenOptions) -> Engine {
        let started = std::time::Instant::now();
        loop {
            match Engine::open(options.clone()) {
                Ok(engine) => return engine,
                Err(error) => assert!(
                    started.elapsed() < std::time::Duration::from_secs(60),
                    "{error}"
                ),
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}
