//! How much memory cloud mode needs.
//!
//! With every flush, Midge also publishes its metadata to the cloud. For that it
//! reserves up to 32 times the size of the metadata from a fifth of the memory
//! budget, and the metadata can pass 1 MiB before Midge compacts it. When a budget
//! has no room for that, flushes fail. Midge 0.11.3 may then refuse all writes to
//! a route family until the broker restarts.

/// Leaves room for the metadata of every flush in the measurements that
/// `docs/operations/performance-tuning.md` lists.
pub const RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// What an operator has to know when cloud storage opens with this budget.
#[must_use]
pub fn cloud_memory_budget_warning(budget_bytes: usize) -> Option<String> {
    (budget_bytes < RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES).then(|| {
        format!(
            "The storage memory budget of {budget_bytes} bytes is small for cloud storage: \
             flushes can fail, and storage can then refuse writes until the broker restarts. \
             Set FITZ_STORAGE_MEMORY_BUDGET_BYTES to at least \
             {RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES}, or without it give the container twice that"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{
        Engine, MemoryBudget, MidgeError, OpenOptions, TransactionMode, WriteOptions,
    };

    /// Flush one row after the other, and return the first refusal. Midge records
    /// the keys of every flush in its metadata, so long keys make it grow fast: it
    /// passes 1 MiB and is compacted once within these flushes.
    fn first_refused_flush(budget_bytes: usize) -> Option<MidgeError> {
        const FLUSHES: usize = 8;
        const KEY_BYTES: usize = 16 * 1024;
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "prefix")
            .memory_budget(MemoryBudget::Bytes(budget_bytes))
            .build()
            .expect("build Midge options");
        let engine = Engine::open(options).expect("open Midge engine");
        let family = engine
            .create_column_family("cf_1")
            .expect("create column family");
        (0..FLUSHES).find_map(|flush| {
            let mut txn = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .expect("begin write");
            let mut key = format!("{flush:04}").into_bytes();
            key.resize(KEY_BYTES, b'x');
            txn.put(key, vec![7; 16], None).expect("stage row");
            txn.commit(WriteOptions::cloud_async()).expect("commit row");
            engine.flush_cf(&family).err()
        })
    }

    /// If this fails because a newer Midge accepts the flushes, the recommended
    /// budget can become smaller.
    #[test]
    fn should_refuse_a_flush_when_the_budget_has_no_room_for_the_cloud_metadata() {
        // Arrange
        let budget_bytes = 32 * 1024 * 1024;

        // Act
        let refused = first_refused_flush(budget_bytes);

        // Assert
        assert!(
            matches!(&refused, Some(MidgeError::ResourceLimit(detail))
                if detail.contains("metadata capture")),
            "{refused:?}"
        );
    }

    #[test]
    fn should_accept_the_same_flushes_with_the_recommended_budget() {
        // Arrange
        let budget_bytes = RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES;

        // Act
        let refused = first_refused_flush(budget_bytes);

        // Assert
        assert!(refused.is_none(), "{refused:?}");
    }

    #[test]
    fn should_warn_only_about_budgets_below_the_recommendation() {
        // Arrange
        let recommended = RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES;

        // Act
        let warnings = [recommended - 1, recommended].map(cloud_memory_budget_warning);

        // Assert
        let [Some(warning), None] = warnings else {
            panic!("{warnings:?}");
        };
        assert!(warning.contains("FITZ_STORAGE_MEMORY_BUDGET_BYTES"));
    }
}
