use super::{distribution, Result};
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use serde_json::json;
use std::time::Instant;

pub fn run(count: usize, warmups: usize) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let cf = engine.create_column_family("stream-control")?;
    let mut latencies = Vec::with_capacity(count);
    // Model an event transaction with growing history/index rows and four updated heads.
    // Submit the same 128-byte payload size and local Sync policy as the wire workload.
    let write = |i: usize| -> Result<u128> {
        let mut txn = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        for prefix in 0_u8..8 {
            let mut key = vec![prefix];
            key.extend_from_slice(&i.to_be_bytes());
            txn.put(key, vec![prefix; if prefix < 2 { 128 } else { 40 }], None)?;
        }
        for prefix in 8_u8..12 {
            txn.put(vec![prefix], i.to_be_bytes().to_vec(), None)?;
        }
        let start = Instant::now();
        txn.commit(WriteOptions::strict())?;
        Ok(start.elapsed().as_micros())
    };
    for i in 0..warmups {
        write(i)?;
    }
    let before = engine.metrics().get_runtime_metrics()?;
    for i in warmups..warmups + count {
        latencies.push(write(i)?);
    }
    let after = engine.metrics().get_runtime_metrics()?;
    let report = json!({
        "scenario": "midge",
        "measured": count,
        "warmups": warmups,
        "commit_us": distribution(latencies.clone()),
        "samples_us": latencies,
        "wal_syncs": after.wal_fsync_count - before.wal_fsync_count,
        "wal_fsync_ns": after.wal_fsync_ns_total - before.wal_fsync_ns_total,
        "writer_queue_ns": after.wal_sync_phases.writer_queue_ns_total - before.wal_sync_phases.writer_queue_ns_total,
        "ledger_proof_ns": after.wal_sync_phases.ledger_proof_ns_total - before.wal_sync_phases.ledger_proof_ns_total,
    });
    println!("{report}");
    Ok(())
}
