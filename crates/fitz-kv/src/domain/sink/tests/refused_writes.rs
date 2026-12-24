//! A write that storage refused leaves its resources open to other writers.

use super::broker::Broker;
use super::*;
use crate::domain::store::inject_admission;

const ROUTE: &str = "kv://acme/app/large";
const MIB: usize = 1024 * 1024;

#[test]
fn should_accept_the_next_writer_after_storage_refuses_a_commit_that_is_too_large() {
    // Arrange: with this budget, storage takes at most 1 MiB in one transaction.
    let directory = tempfile::tempdir().expect("directory");
    let options = cntryl_midge::OpenOptions::cloud_simulated(directory.path(), "bucket", "prefix")
        .memory_budget(cntryl_midge::MemoryBudget::Bytes(16 * MIB));
    let engine = cntryl_midge::Engine::open(options.build().expect("options")).expect("engine");
    engine.create_column_family("cf_1").expect("family 1");
    let mut broker = Broker::with_store(Arc::new(engine), &[1], |sink| sink);
    let tx = broker.begin(1, 7, ROUTE, 1);
    let value = vec![7; 2 * MIB];
    broker
        .put(1, 7, tx, ROUTE, (b"key", &value))
        .expect("2 MiB in one PUT");

    // Act
    let commit = broker.commit(1, 7, tx, ROUTE);
    let next_writer = broker.try_begin(1, 8, ROUTE, 1);

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1006));
    assert!(next_writer.is_ok(), "{next_writer:?}");
}

#[test]
fn should_accept_writers_after_a_drop_that_was_never_submitted() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |_| {
            let refuse = inject_admission(Box::new(|_, _| {
                let reason = "runtime request queue is full".to_string();
                Err(cntryl_midge::MidgeError::Internal(reason))
            }));
            // The DROP runs after this closure, and uses the hook up.
            std::mem::forget(refuse);
        });

    // Act
    let dropped = broker.drop_scope(1, 7, "kv://acme/*");
    let next_writer = broker.try_begin(1, 8, ROUTE, 1);

    // Assert
    assert_eq!(dropped.map_err(|(code, _)| code), Err(1006));
    assert!(next_writer.is_ok(), "{next_writer:?}");
}
