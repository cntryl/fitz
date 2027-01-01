//! Test utilities for Midge column family setup
//!
//! # Column Family Requirements
//!
//! **CRITICAL ARCHITECTURAL RULE:**
//! **ALL Fitz tests MUST use explicit column families (CF). The default CF (CF=0) is FORBIDDEN.**
//!
//! Midge (based on `RocksDB`) requires column families to be explicitly created
//! before use. Fitz enforces that every persisted domain maps `RouteFamily` -> `ColumnFamily`.
//!
//! # Required Pattern for Tests
//!
//! ```no_run
//! use fitz_storage::testkit::create_test_engine_with_cfs;
//!
//! // ✅ CORRECT - Explicit CF configuration
//! let engine = create_test_engine_with_cfs(vec![1, 2, 3]);
//! assert_eq!(std::sync::Arc::strong_count(&engine), 1);
//! ```
//!
//! # Why This Rule Exists
//!
//! 1. **Data isolation**: Each `RouteFamily` must have its own `ColumnFamily`
//! 2. **No silent mixing**: Default CF usage would violate isolation
//! 3. **Production parity**: Tests must match production behavior
//! 4. **Architectural invariant**: Explicit mapping is foundational to Fitz design

use super::scaled_test_timeout;
use cntryl_midge::{Engine, OpenOptions};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Shut down an exclusively owned test engine before its storage directory is removed.
///
/// # Panics
///
/// Panics if another owner still holds the engine or Midge cannot shut it down cleanly.
pub fn shutdown_test_engine(engine: Arc<Engine>) {
    shutdown_test_engine_with_timeout(engine, Duration::from_secs(2));
}

/// Shut down a test engine using the fixture's explicit cleanup budget.
///
/// `CloudBuffered` cleanup includes WAL publication, a final checkpoint, and fencing
/// cleanup. Cloud fixtures pass their built `OpenOptions::runtime_response_timeout`
/// so cleanup uses the configured I/O response budget.
///
/// # Panics
///
/// Panics if engine ownership is shared or cleanup exceeds the scaled budget.
pub fn shutdown_test_engine_with_timeout(engine: Arc<Engine>, timeout: Duration) {
    let mut engine = Arc::try_unwrap(engine).unwrap_or_else(|engine| {
        panic!(
            "Midge test shutdown blocked by {} engine references",
            Arc::strong_count(&engine)
        );
    });
    engine
        .shutdown(scaled_test_timeout(timeout))
        .expect("shutdown Midge test engine");
}

/// Create a test Midge engine with support for multiple column families.
///
/// Each call gets an isolated local-disk database path so test state does not
/// leak across engine instances in the same process.
///
/// # Parameters
///
/// * `cf_ids` - List of column family IDs to create (must not include 0)
///
/// # Panics
///
/// Panics if `cf_ids` contains 0 (the default/forbidden CF)
///
/// # Example
///
/// ```no_run
/// # use fitz_storage::testkit::create_test_engine_with_cfs;
/// // Create engine supporting CFs 1, 2, 3
/// let engine = create_test_engine_with_cfs(vec![1, 2, 3]);
/// ```
static ENGINE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Creates a test Midge engine with explicit non-zero column families.
///
/// # Panics
///
/// Panics if `cf_ids` contains 0 or if the test engine cannot be opened.
#[allow(clippy::needless_pass_by_value)]
pub fn create_test_engine_with_cfs(cf_ids: Vec<u32>) -> Arc<Engine> {
    validate_cf_ids(&cf_ids);

    let unique_id = ENGINE_COUNTER.fetch_add(1, Ordering::SeqCst);
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let db_path = PathBuf::from(format!(
        "target/tmp/fitz_test_engine_{}_{}_{}",
        std::process::id(),
        unique_id,
        timestamp
    ));
    let _ = std::fs::create_dir_all(&db_path);

    let options = OpenOptions::local(db_path)
        .build()
        .expect("Failed to build test engine options");
    open_engine_with_cfs(options, &cf_ids)
}

/// Creates a test Midge engine with explicit non-zero column families and no
/// disk I/O.
///
/// Use this for model tests that never reopen storage. Opening an on-disk
/// engine costs roughly 100 ms per call, which dominates property tests that
/// open one engine per generated case.
///
/// # Panics
///
/// Panics if `cf_ids` contains 0 or if the test engine cannot be opened.
#[must_use]
pub fn create_in_memory_test_engine_with_cfs(cf_ids: &[u32]) -> Arc<Engine> {
    validate_cf_ids(cf_ids);
    let options = OpenOptions::in_memory()
        .build()
        .expect("Failed to build in-memory test engine options");
    open_engine_with_cfs(options, cf_ids)
}

fn validate_cf_ids(cf_ids: &[u32]) {
    for cf_id in cf_ids {
        assert!(
            *cf_id != 0,
            "CRITICAL TEST VIOLATION: Attempted to create engine with default CF (CF=0). \
             All Fitz tests MUST use explicit non-zero column families. \
             This enforces the architectural rule: RouteFamily -> ColumnFamily mapping."
        );
    }
}

fn open_engine_with_cfs(options: cntryl_midge::OpenOptions, cf_ids: &[u32]) -> Arc<Engine> {
    let engine = Arc::new(Engine::open(options).expect("Failed to create test engine"));

    // Explicitly create each requested column family.
    // Midge assigns IDs sequentially starting from 1, so creating CFs in
    // order (1, 2, 3, ...) produces the expected CF IDs.
    for cf_id in cf_ids {
        let name = format!("cf_{cf_id}");
        let handle = engine
            .create_column_family(&name)
            .unwrap_or_else(|e| panic!("Failed to create column family {cf_id}: {e}"));
        assert_eq!(
            handle.id(),
            *cf_id,
            "Column family ID mismatch: expected {} but got {} for CF '{}'",
            cf_id,
            handle.id(),
            name
        );
    }

    engine
}
