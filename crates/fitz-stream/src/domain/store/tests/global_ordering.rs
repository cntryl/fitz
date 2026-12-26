use super::*;

fn stored_payload_occurrences(db: &cntryl_midge::Engine, family: u32, payload: &[u8]) -> usize {
    let txn = db
        .begin_tx(family, cntryl_midge::TransactionMode::ReadOnly)
        .expect("begin payload occurrence scan");
    txn.scan(&cntryl_midge::Query::new())
        .expect("scan payload occurrences")
        .map(|row| row.expect("read payload occurrence row").1)
        .map(|value| {
            value
                .windows(payload.len())
                .filter(|window| *window == payload)
                .count()
        })
        .sum()
}

mod compaction;
mod maintenance;
mod postings;
