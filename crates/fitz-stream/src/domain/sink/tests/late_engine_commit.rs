//! A COMMIT that the real engine applies after its answer has timed out.

use super::event_totals::on_actor;
use super::unknown_commits::{ask, commit, events_by_request, staged_session, ROUTE};
use super::*;
use crate::domain::store::write_admission::inject_worker_hook;
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use fitz_storage::storage::FitzStorageEngine;
use fitz_storage::testkit::slow_disk::SlowDisk;

/// One append fits in the time limit for storage. Two do not fit in the time
/// limit for an answer.
const APPEND_TIME: Duration = Duration::from_millis(1_500);
const STORAGE_LIMIT: Duration = Duration::from_millis(2_400);
const ANSWER_LIMIT: Duration = Duration::from_millis(2_500);

/// How long a client repeats a request that fails.
const PATIENCE: Duration = Duration::from_secs(30);

fn engine(directory: &std::path::Path, disk: &SlowDisk) -> Arc<Engine> {
    let options = OpenOptions::local(directory)
        .filesystem_for_testing(Arc::new(disk.clone()))
        .storage_io_timeout_for_testing(STORAGE_LIMIT)
        .runtime_response_timeout_for_testing(ANSWER_LIMIT)
        .build()
        .expect("options");
    let engine = Arc::new(Engine::open(options).expect("engine"));
    for family in ["cf_1", "cf_2"] {
        engine.create_column_family(family).expect("family");
    }
    engine
}

fn commit_other_work(engine: &Engine) {
    let mut work = engine
        .begin_tx(2, TransactionMode::ReadWrite)
        .expect("begin other work");
    work.put(b"row".to_vec(), b"value".to_vec(), None)
        .expect("stage other work");
    work.commit(WriteOptions::buffered())
        .expect("commit other work");
}

/// Slow the disk down and give the engine other work, right before it gets the
/// next COMMIT.
fn delay_next_commit(context: &TestContext, engine: Arc<Engine>, disk: SlowDisk) {
    on_actor(context, move || {
        inject_worker_hook(Box::new(move |transaction, options| {
            disk.slow_down(APPEND_TIME);
            std::thread::spawn(move || commit_other_work(&engine));
            disk.wait_for_append();
            // The engine adds a wait for room to its time for an answer.
            transaction
                .commit(options.with_admission_timeout(Duration::ZERO))
                .map(drop)
        }));
    });
}

/// Repeat `attempt` until it succeeds.
fn wait_for<T>(mut attempt: impl FnMut() -> Option<T>) -> T {
    let started = std::time::Instant::now();
    loop {
        if let Some(result) = attempt() {
            return result;
        }
        assert!(started.elapsed() < PATIENCE, "the engine did not recover");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn should_show_an_event_that_the_engine_applies_after_the_error() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let disk = SlowDisk::default();
    let engine = engine(directory.path(), &disk);
    let limits = StreamSubscriptionLimits::default();
    let context = setup_test_context_on_engine(engine.clone(), limits, |sink| sink);
    // The first request prepares the family.
    let last = crate::testkit::build_stream_last(ROUTE);
    wait_for(|| ask(&context, &last).ok());
    let session = staged_session(&context, 0, 1);
    delay_next_commit(&context, engine.clone(), disk.clone());

    // Act
    let late_commit = commit(&context, session, 1);
    disk.slow_down(Duration::ZERO);
    let find = || Some(events_by_request(&context)).filter(|found| found.iter().all(Result::is_ok));
    let after_error = wait_for(find);
    let storage = FitzStorageEngine::new(engine);
    wait_for(|| storage.settle_commits(1).ok());
    let after_settling = wait_for(find);

    // Assert
    assert_eq!(late_commit, Err(2006));
    assert_eq!([after_error, after_settling], [[Ok(1); 4]; 2]);
}
