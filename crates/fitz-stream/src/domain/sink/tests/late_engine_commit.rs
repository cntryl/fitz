//! A COMMIT that the real engine applies after its answer has timed out.

use super::event_totals::on_actor;
use super::unknown_commits::{ask, commit, events_by_request, staged_session, ROUTE};
use super::*;
use crate::domain::store::write_admission::inject_worker_hook;
use cntryl_midge::__internal::simulation::CrashDevice;
use cntryl_midge::{Engine, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use fitz_storage::storage::FitzStorageEngine;

/// How long the engine may take for an answer, and how many rows of other work
/// it gets first. How long that work takes depends on the machine.
struct Load {
    response_limit: Duration,
    rows: u32,
}

/// What a client finds after the error, and after the engine has certainly
/// finished the COMMIT.
type Findings = [[Result<u64, u16>; 4]; 2];

enum Outcome {
    AnsweredInTime,
    Unknown(Findings),
}

/// The disk is simulated, so only the engine's own work takes time.
fn engine(directory: &std::path::Path, load: &Load) -> MidgeResult<Arc<Engine>> {
    let options = OpenOptions::local(directory)
        .filesystem_for_testing(Arc::new(CrashDevice::new().fs()))
        .storage_io_timeout(load.response_limit.mul_f32(0.9))
        .runtime_response_timeout(load.response_limit)
        .build()?;
    let engine = Engine::open(options)?;
    engine.create_column_family("cf_1")?;
    engine.create_column_family("cf_2")?;
    Ok(Arc::new(engine))
}

fn commit_other_work(engine: &Engine, rows: u32) {
    let mut work = engine
        .begin_tx(2, TransactionMode::ReadWrite)
        .expect("begin other work");
    for row in 0..rows {
        work.put(row.to_be_bytes().to_vec(), vec![7; 16], None)
            .expect("stage other work");
    }
    // It may time out too.
    let _ = work.commit(WriteOptions::buffered());
}

/// Repeat `attempt` until it succeeds, or for a limited time.
fn wait_for<T>(load: &Load, mut attempt: impl FnMut() -> Option<T>) -> Option<T> {
    let started = std::time::Instant::now();
    loop {
        let result = attempt();
        if result.is_some() || started.elapsed() > load.response_limit * 40 {
            return result;
        }
    }
}

/// `None` when the engine is too slow.
fn commit_behind_other_work(load: &Load) -> Option<Outcome> {
    let directory = tempfile::tempdir().expect("directory");
    let engine = engine(directory.path(), load).ok()?;
    let context = setup_test_context_on_engine(
        engine.clone(),
        StreamSubscriptionLimits::default(),
        |sink| sink,
    );
    // The first request prepares the family.
    let last = crate::testkit::build_stream_last(ROUTE);
    wait_for(load, || ask(&context, &last).ok())?;
    let session = staged_session(&context, 0, 1);
    let (rows, busy_engine) = (load.rows, engine.clone());
    on_actor(&context, move || {
        inject_worker_hook(Box::new(move |transaction, options| {
            let threads = [(); 4].map(|()| {
                let engine = busy_engine.clone();
                std::thread::spawn(move || commit_other_work(&engine, rows))
            });
            // Once one of them is answered, the engine is busy with the others.
            while !threads.iter().any(std::thread::JoinHandle::is_finished) {
                std::thread::sleep(Duration::from_millis(1));
            }
            transaction.commit(options)
        }));
    });

    if commit(&context, session, 1).is_ok() {
        return Some(Outcome::AnsweredInTime);
    }
    let find = || Some(events_by_request(&context)).filter(|found| found.iter().all(Result::is_ok));
    let found = wait_for(load, find)?;
    let storage = FitzStorageEngine::new(engine);
    let policy = fitz_storage::domains::WritePolicy::Buffered;
    let barrier = || storage.commit_barrier(1, b"unread".to_vec(), policy).ok();
    wait_for(load, barrier)?;
    Some(Outcome::Unknown([found, wait_for(load, find)?]))
}

#[test]
fn should_show_an_event_that_the_engine_applies_after_the_error() {
    // Arrange
    let mut load = Load {
        response_limit: Duration::from_millis(250),
        rows: 20_000,
    };

    // Act
    let findings = (0..12).find_map(|_| {
        match commit_behind_other_work(&load) {
            Some(Outcome::AnsweredInTime) => load.rows *= 2,
            // The engine rejected the COMMIT.
            Some(Outcome::Unknown(findings)) if findings == [[Ok(0); 4]; 2] => {
                load.response_limit *= 2;
            }
            Some(Outcome::Unknown(findings)) => return Some(findings),
            None => load.response_limit *= 2,
        }
        None
    });

    // Assert
    assert_eq!(findings, Some([[Ok(1); 4]; 2]));
}
