//! A storage engine that runs out of write memory while a reader stays open.

use super::*;

const MIB: usize = 1024 * 1024;

pub(super) fn memory_limited_engine(directory: &std::path::Path) -> Arc<cntryl_midge::Engine> {
    let options = cntryl_midge::OpenOptions::local(directory)
        .with_memtable_size_limit(4 * MIB)
        .build()
        .expect("options");
    let engine = Arc::new(cntryl_midge::Engine::open(options).expect("engine"));
    engine.create_column_family("cf_1").expect("family 1");
    engine.create_column_family("cf_2").expect("family 2");
    engine
}

/// Write in family 1 until the engine has refused for as long as `patience`, or
/// 40 MiB are stored.
pub(super) fn fill_until_refused(engine: &cntryl_midge::Engine, patience: Duration) -> bool {
    (0..700_u32).any(|index| {
        let mut fill = engine
            .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin fill");
        fill.put(index.to_be_bytes().to_vec(), vec![7; 60 * 1024], None)
            .expect("stage fill");
        fill.commit(cntryl_midge::WriteOptions::buffered()).is_err()
            && !engine
                .wait_for_write_stall_clear(1, patience)
                .expect("wait for memory")
    })
}
