//! Wait until every commit already submitted for a family is settled.

use super::FitzStorageEngine;
use std::time::Duration;

/// How long to wait for storage that is stuck. The caller tries again later.
const SETTLE_TIMEOUT: Duration = Duration::from_mins(1);

impl FitzStorageEngine {
    /// Return once every commit already submitted for `family` has applied or
    /// been rejected, so that the next read is authoritative.
    ///
    /// A commit whose response timed out stays in the engine's queue and can
    /// apply later, and reads do not wait for it. This writes nothing and also
    /// works while writes are stalled.
    ///
    /// # Errors
    ///
    /// Returns an error when the family does not exist, when the engine can no
    /// longer write, or after a minute. Earlier commits may then still be
    /// waiting.
    pub fn settle_commits(
        &self,
        family: cntryl_midge::ColumnFamilyId,
    ) -> cntryl_midge::MidgeResult<()> {
        if self.inner.settle_commits(family, SETTLE_TIMEOUT)? {
            return Ok(());
        }
        Err(cntryl_midge::MidgeError::Timeout(format!(
            "earlier commits of family {family} are not settled after {SETTLE_TIMEOUT:?}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_fail_to_settle_an_unknown_family() {
        // Arrange
        let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
        let storage = FitzStorageEngine::new(engine);

        // Act
        let known = storage.settle_commits(1);
        let unknown = storage.settle_commits(9);

        // Assert
        assert!(known.is_ok());
        assert!(unknown.is_err());
    }
}
