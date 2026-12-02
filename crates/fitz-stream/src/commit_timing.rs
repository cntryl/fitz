//! Per-request diagnostics for isolated Stream latency measurements.

use fitz_storage::storage::FitzStorageEngine;
use std::time::Instant;

pub(crate) fn start() -> Option<Instant> {
    tracing::enabled!(target: "fitz_stream::commit_timing", tracing::Level::DEBUG)
        .then(Instant::now)
}

pub(crate) fn mark_queued(
    mut envelope: fitz_core::runtime::Envelope,
) -> fitz_core::runtime::Envelope {
    if let Some(start) = start() {
        envelope.mark_queued(start);
    }
    envelope
}

pub(crate) fn finish(start: Option<Instant>, phase: &'static str, family: u64) {
    if let Some(start) = start {
        tracing::debug!(target: "fitz_stream::commit_timing", phase, family, elapsed_us = start.elapsed().as_micros(), "stream timing");
    }
}

pub(crate) fn before_sync(
    db: &FitzStorageEngine,
) -> Option<(cntryl_midge::RuntimeMetricsSnapshot, Instant)> {
    start()?;
    Some((db.benchmark_metrics().ok()?, Instant::now()))
}

pub(crate) fn after_sync(
    before: Option<(cntryl_midge::RuntimeMetricsSnapshot, Instant)>,
    db: &FitzStorageEngine,
    family: u64,
) {
    if let Some((before, started)) = before {
        let elapsed_us = started.elapsed().as_micros();
        if let Ok(after) = db.benchmark_metrics() {
            tracing::debug!(target: "fitz_stream::commit_timing", phase="event_commit", family, elapsed_us,
                wal_syncs=after.wal_fsync_count.saturating_sub(before.wal_fsync_count),
                wal_fsync_ns=after.wal_fsync_ns_total.saturating_sub(before.wal_fsync_ns_total),
                wal_queue_ns=after.wal_sync_phases.writer_queue_ns_total.saturating_sub(before.wal_sync_phases.writer_queue_ns_total),
                ledger_proof_ns=after.wal_sync_phases.ledger_proof_ns_total.saturating_sub(before.wal_sync_phases.ledger_proof_ns_total),
                "stream timing");
        }
    }
}
