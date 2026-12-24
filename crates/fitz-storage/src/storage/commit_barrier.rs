//! Wait until every commit already submitted for a family is settled.

use super::FitzStorageEngine;
use crate::domains::WritePolicy;

impl FitzStorageEngine {
    /// Return once every commit already submitted for `family` has applied or
    /// been rejected, so that the next read is authoritative.
    ///
    /// A commit whose response timed out stays in the engine's queue and can
    /// apply later, and reads do not wait for it. Commits that the engine need
    /// not check run in submission order, so this one finishes after them. It can
    /// overtake one that waits for a check, such as a commit with an assertion,
    /// but the engine then checks that one again and rejects it, because it has
    /// timed out. An empty commit skips the queue, so this deletes `unread_key`,
    /// which must be a key that the caller's domain owns and nothing reads.
    ///
    /// This can block for as long as the engine takes to answer a commit.
    ///
    /// # Errors
    ///
    /// Returns an error when the barrier commit fails or its outcome is
    /// unknown. Earlier commits may then still be waiting.
    pub fn commit_barrier(
        &self,
        family: cntryl_midge::ColumnFamilyId,
        unread_key: Vec<u8>,
        write_policy: WritePolicy,
    ) -> cntryl_midge::MidgeResult<()> {
        let mut transaction = self.begin_tx(family, cntryl_midge::TransactionMode::ReadWrite)?;
        transaction.delete(unread_key)?;
        transaction.commit(write_policy.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::TransactionMode;

    #[test]
    fn should_submit_a_write_when_committing_a_barrier() {
        // Arrange: a commit without writes reports the current sequence.
        let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
        let storage = FitzStorageEngine::new(engine);
        let current_sequence = || {
            storage
                .begin_tx(1, TransactionMode::ReadWrite)
                .expect("begin empty commit")
                .commit_with_sequence(WritePolicy::Buffered.into())
                .expect("empty commit")
        };
        let before = current_sequence();

        // Act
        storage
            .commit_barrier(1, b"unread".to_vec(), WritePolicy::Buffered)
            .expect("barrier");

        // Assert
        assert!(
            current_sequence() > before,
            "a commit without writes would skip the engine's commit queue"
        );
    }

    /// Queue writes with `best_effort` into the families of all domains. Midge
    /// refuses a strict commit without writes until such rows are flushed.
    #[test]
    fn should_accept_a_strict_barrier_while_the_family_holds_unflushed_best_effort_rows() {
        // Arrange
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options =
            cntryl_midge::OpenOptions::cloud_simulated(directory.path(), "bucket", "prefix")
                .build()
                .expect("build Midge options");
        let engine = cntryl_midge::Engine::open(options).expect("open Midge engine");
        engine
            .create_column_family("cf_1")
            .expect("create column family");
        let storage = FitzStorageEngine::new(std::sync::Arc::new(engine));
        let mut queued = storage
            .begin_tx(1, TransactionMode::ReadWrite)
            .expect("begin write");
        queued
            .put(b"queued".to_vec(), b"row".to_vec(), None)
            .expect("stage row");
        queued
            .commit(cntryl_midge::WriteOptions::best_effort())
            .expect("commit row");

        // Act
        let result = storage.commit_barrier(1, b"unread".to_vec(), WritePolicy::CloudStrict);

        // Assert
        assert!(result.is_ok(), "{result:?}");
    }

    #[test]
    fn should_fail_the_barrier_for_an_unknown_family() {
        // Arrange
        let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
        let storage = FitzStorageEngine::new(engine);

        // Act
        let result = storage.commit_barrier(9, b"unread".to_vec(), WritePolicy::Buffered);

        // Assert
        assert!(result.is_err());
    }
}
