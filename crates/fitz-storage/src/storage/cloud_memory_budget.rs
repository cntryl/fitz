//! How much memory cloud mode needs.
//!
//! Long keys increase the cost of publishing metadata and reading file indexes.
//! A budget that allows writes can still be too small to reload schedules.

const RECOMMENDED_CLOUD_MEMORY_BUDGET_MIB: usize = 256;

/// Recommended starting point. `docs/operations/performance-tuning.md` lists
/// measurements for different key lengths and file counts.
pub const RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES: usize =
    RECOMMENDED_CLOUD_MEMORY_BUDGET_MIB * 1024 * 1024;

/// What an operator has to know when cloud storage opens with this budget.
#[must_use]
pub fn cloud_memory_budget_warning(budget_bytes: usize) -> Option<String> {
    (budget_bytes < RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES).then(|| {
        format!(
            "The storage memory budget of {budget_bytes} bytes is small for cloud storage: \
             writes can stall, and loading schedules on restart can fail. \
             Set FITZ_STORAGE_MEMORY_BUDGET_MIB to at least \
             {RECOMMENDED_CLOUD_MEMORY_BUDGET_MIB}, or give the container twice that amount with the setting unset"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{Engine, MemoryBudget, OpenOptions, TransactionMode, WriteOptions};

    /// Midge records the keys of every flush in its metadata, so long keys make it
    /// grow fast: it passes 1 MiB and is compacted once within these flushes.
    #[test]
    fn should_accept_flushes_beyond_a_metadata_compaction_with_the_recommended_budget() {
        // Arrange
        const FLUSHES: usize = 8;
        const KEY_BYTES: usize = 16 * 1024;
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "prefix")
            .memory_budget(MemoryBudget::Bytes(RECOMMENDED_CLOUD_MEMORY_BUDGET_BYTES))
            .build()
            .expect("build Midge options");
        let engine = Engine::open(options).expect("open Midge engine");
        let family = engine
            .create_column_family("cf_1")
            .expect("create column family");

        // Act
        let refused = (0..FLUSHES).find_map(|flush| {
            let mut txn = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .expect("begin write");
            let mut key = format!("{flush:04}").into_bytes();
            key.resize(KEY_BYTES, b'x');
            txn.put(key, vec![7; 16], None).expect("stage row");
            txn.commit(WriteOptions::cloud_async()).expect("commit row");
            engine.flush_cf(&family).err()
        });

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
        assert!(warning.contains("FITZ_STORAGE_MEMORY_BUDGET_MIB to at least 256"));
        assert!(warning.contains("restart"));
    }
}
