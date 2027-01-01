//! A COMMIT that the real engine applies after its answer has timed out.

use super::broker::Broker;
use super::*;
use crate::domain::store::{inject_admission, KvStore};
use fitz_storage::testkit::slow_disk::SlowDisk;

const ROUTE: &str = "kv://acme/app/counter";
const KEY: &[u8] = b"count";

/// One append fits in the time limit for storage. Two do not fit in the time
/// limit for an answer.
const APPEND_TIME: Duration = Duration::from_millis(1_500);
const STORAGE_LIMIT: Duration = Duration::from_millis(2_400);
const ANSWER_LIMIT: Duration = Duration::from_millis(2_500);

fn engine(directory: &std::path::Path, disk: &SlowDisk) -> Arc<cntryl_midge::Engine> {
    let options = cntryl_midge::OpenOptions::local(directory)
        .filesystem_for_testing(Arc::new(disk.clone()))
        .storage_io_timeout_for_testing(STORAGE_LIMIT)
        .runtime_response_timeout_for_testing(ANSWER_LIMIT)
        .build()
        .expect("options");
    let engine = Arc::new(cntryl_midge::Engine::open(options).expect("engine"));
    for family in ["cf_1", "cf_2"] {
        engine.create_column_family(family).expect("family");
    }
    engine
}

/// Slow the disk down and give the engine other work, right before it gets the
/// next COMMIT of family 1.
fn delay_next_commit(broker: &Broker, engine: Arc<cntryl_midge::Engine>, disk: SlowDisk) {
    let start_other_work = move |_, _| {
        disk.slow_down(APPEND_TIME);
        let engine = engine.clone();
        std::thread::spawn(move || {
            let mut tx = engine
                .begin_tx(2, cntryl_midge::TransactionMode::ReadWrite)
                .expect("begin other work");
            tx.put(b"row".to_vec(), b"value".to_vec(), None)
                .expect("stage other work");
            tx.commit(cntryl_midge::WriteOptions::buffered())
        });
        disk.wait_for_append();
        Ok(true)
    };
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), move |runtime| {
            runtime.core.admission_limit = Duration::ZERO;
            // The COMMIT runs after this closure, and uses the hook up.
            std::mem::forget(inject_admission(Box::new(start_other_work)));
        });
}

#[test]
fn should_reopen_a_resource_only_after_the_engine_has_applied_a_late_commit() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let disk = SlowDisk::default();
    let engine = engine(directory.path(), &disk);
    let mut broker = Broker::with_store(
        KvStore::new(engine.clone()).with_answer_limit(ANSWER_LIMIT),
        &[1],
        |sink| sink,
    );
    let tx = broker.begin(1, 7, ROUTE, 1);
    broker.put(1, 7, tx, ROUTE, (KEY, b"1")).expect("PUT");
    delay_next_commit(&broker, engine, disk);

    // Act
    let late_commit = broker.commit(1, 7, tx, ROUTE);
    let unsettled = broker.try_begin(1, 8, ROUTE, 1);
    broker.sink.settle_unknown_writes();
    let next_writer = broker.begin(1, 8, ROUTE, 1);
    let seen_by_next_writer = broker.get(1, 8, next_writer, ROUTE, KEY);

    // Assert
    assert_eq!(late_commit.map_err(|(code, _)| code), Err(1006));
    assert_eq!(unsettled.map_err(|(code, _)| code), Err(1005));
    assert_eq!(seen_by_next_writer, Some(Bytes::from_static(b"1")));
}
