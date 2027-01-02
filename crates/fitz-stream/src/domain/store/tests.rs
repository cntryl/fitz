use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

struct TestStreamClock {
    epoch_ms: AtomicU64,
}

impl TestStreamClock {
    fn new(epoch_ms: u64) -> Self {
        Self {
            epoch_ms: AtomicU64::new(epoch_ms),
        }
    }

    fn set(&self, epoch_ms: u64) {
        self.epoch_ms.store(epoch_ms, Ordering::Release);
    }
}

impl fitz_core::runtime::clock::Clock for TestStreamClock {
    fn now_instant(&self) -> std::time::Instant {
        std::time::Instant::now()
    }

    fn now_epoch_ms(&self) -> u64 {
        self.epoch_ms.load(Ordering::Acquire)
    }
}

/// The persistence that a commit asked for, without its wait for room.
fn durability(options: cntryl_midge::WriteOptions) -> cntryl_midge::WriteOptions {
    options.with_admission_timeout(std::time::Duration::ZERO)
}

fn drain_maintenance(store: &StreamStore, family: u64) -> StreamMaintenanceResult {
    let mut total = StreamMaintenanceResult::default();
    for _ in 0..128 {
        let slice = store
            .run_maintenance(family)
            .expect("run bounded Stream maintenance slice");
        total.buckets_compacted = total
            .buckets_compacted
            .saturating_add(slice.buckets_compacted);
        total.records_compacted = total
            .records_compacted
            .saturating_add(slice.records_compacted);
        total.bytes_examined = total.bytes_examined.saturating_add(slice.bytes_examined);
        if !store.has_pending_maintenance(family) {
            return total;
        }
    }
    panic!("Stream maintenance did not drain within the test slice bound");
}

mod adversarial_drop;
mod review_reclamation;
mod review_storage;
mod sessions_layout_and_watermarks;
use sessions_layout_and_watermarks::*;
mod batch_sync;
mod bounded_replay;
mod cloud_crash;
mod commit_lock_map;
mod commit_persistence;
mod compacted_locator_cache;
mod compaction_backlog;
mod drop_deadlines;
mod drop_reads;
mod drop_scope;
mod event_size;
mod filtered_payloads;
mod filters_ttl_and_metadata;
mod global_ordering;
mod global_recovery_and_filters;
mod group_commit;
mod maintenance_and_payloads;
mod memory_pressure;
mod model_based;
mod offsets_and_reads;
mod overflow_and_recovery;
mod payload_read_ahead;
mod power_loss;
mod single_event_sync;
mod trace_contexts;
mod ttl_cursor_regressions;

mod adversarial_drop_reads;
mod review_read_fences;
mod storage_admission;
