//! Midge write rejections that prove the write never took effect.
//!
//! Midge emits each rejection matched here before WAL submission. It exposes no
//! structured variant for them, so they are recognized by their exact wording.
//! Tests produce the real rejections, so a Midge rewording fails CI.

#[must_use]
pub fn is_l0_admission_rejection(error: &cntryl_midge::MidgeError, family: u32) -> bool {
    matches!(error, cntryl_midge::MidgeError::WriteStall(detail)
        if detail.starts_with(&format!("column family {family} has no free L0 slot (")))
}

/// Whether Midge rejected a write for passing pressure before WAL submission.
///
/// The first wording reports pressure that the family's previous write left
/// behind. Memory is the usual cause, but Midge can name others, or none when it
/// got no answer. The second reports flushed memtables that readers still hold.
#[must_use]
pub fn is_memory_admission_rejection(error: &cntryl_midge::MidgeError, family: u32) -> bool {
    matches!(error, cntryl_midge::MidgeError::WriteStall(detail)
        if detail
            .strip_prefix(&format!("write stalled for CF {family}"))
            .is_some_and(|causes| causes.is_empty() || causes.starts_with(" due to "))
            || detail == "memtable memory is held by retired generations")
}

/// Whether Midge refused a transaction for being larger than recovery could replay
/// with the engine's memory budget. The same transaction is always refused, and
/// smaller ones are not. Only cloud mode has this limit.
#[must_use]
pub fn is_transaction_size_rejection(error: &cntryl_midge::MidgeError) -> bool {
    matches!(error, cntryl_midge::MidgeError::ResourceLimit(detail)
        if detail.starts_with("transaction needs ")
            && detail.contains(" WAL replay bytes; recovery replays at most "))
}

/// Whether Midge refused a commit, so that none of its writes can ever apply.
///
/// Midge reports every failure after a commit may have reached its log as
/// `OutcomeUnknown`. The errors listed here are its refusals. Take any other
/// one for an unknown outcome too: settling a commit for nothing is harmless,
/// but missing a late one loses writes.
#[must_use]
pub fn is_commit_refusal(error: &cntryl_midge::MidgeError) -> bool {
    use cntryl_midge::MidgeError;

    matches!(
        error,
        MidgeError::WriteConflict(_)
            | MidgeError::Aborted(_)
            | MidgeError::InvalidArgument(_)
            | MidgeError::ResourceLimit(_)
            | MidgeError::NoSpace(_)
            | MidgeError::WriteStall(_)
            | MidgeError::Busy(_)
            | MidgeError::Fenced(_)
            | MidgeError::Closed(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};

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
        assert!(is_memory_admission_rejection(&rejection, 1), "{rejection}");
        assert!(!is_memory_admission_rejection(&rejection, 2));
    }

    #[test]
    fn should_match_ingest_stalls_of_the_exact_family_only() {
        // Arrange
        let stall = |detail: &str| cntryl_midge::MidgeError::WriteStall(detail.to_string());
        let own = [
            stall("write stalled for CF 1"),
            stall("write stalled for CF 1 due to memtable memory pressure, no free L0 slot"),
        ];
        let other = stall("write stalled for CF 10 due to memtable memory pressure");

        // Act
        let own_matched = own
            .iter()
            .all(|error| is_memory_admission_rejection(error, 1));
        let other_matched = is_memory_admission_rejection(&other, 1);

        // Assert
        assert!(own_matched);
        assert!(!other_matched);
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
        assert!(is_memory_admission_rejection(&rejection, 2), "{rejection}");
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
        assert!(is_commit_refusal(&rejection));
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

    #[test]
    fn should_not_take_passing_memory_pressure_for_the_transaction_size_limit() {
        // Arrange
        let pressure = cntryl_midge::MidgeError::ResourceLimit(
            "pending memtable growth requires 9 bytes with 8 of 8 bytes already reserved"
                .to_string(),
        );

        // Act
        let matched = is_transaction_size_rejection(&pressure);

        // Assert
        assert!(!matched);
    }

    #[test]
    fn should_accept_only_the_pinned_family_specific_pre_wal_rejection() {
        // Arrange
        let rejected = cntryl_midge::MidgeError::WriteStall(
            "column family 1 has no free L0 slot (15/14)".to_string(),
        );

        // Act
        let matched = is_l0_admission_rejection(&rejected, 1);
        let other_family = is_l0_admission_rejection(&rejected, 2);

        // Assert
        assert!(matched);
        assert!(!other_family);
    }

    #[test]
    fn should_reject_other_storage_errors_as_automatic_retry_authority() {
        // Arrange
        let errors = [
            cntryl_midge::MidgeError::Timeout(
                "column family 1 has no free L0 slot (15/14)".to_string(),
            ),
            cntryl_midge::MidgeError::WriteStall("cloud upload stalled".to_string()),
            cntryl_midge::MidgeError::WriteConflict("conflicting write".to_string()),
        ];

        // Act
        let retryable = errors
            .iter()
            .any(|error| is_l0_admission_rejection(error, 1));

        // Assert
        assert!(!retryable);
    }
}
