//! A COMMIT that the real engine applies after its answer has timed out.

use super::broker::Broker;
use super::*;
use crate::domain::store::{inject_admission, KvStore};
use cntryl_midge::__internal::simulation::CrashDevice;

const ROUTE: &str = "kv://acme/app/counter";
const KEY: &[u8] = b"count";

/// How long the engine may take for an answer, and how many rows of other work
/// it gets first. How long that work takes depends on the machine.
struct Load {
    response_limit: Duration,
    rows: u32,
}

/// What became of a COMMIT that waited in the engine behind other work.
enum Outcome {
    AnsweredInTime,
    /// The engine rejected it, or takes no writes at all any more.
    Rejected,
    /// Applied after its answer timed out. This is the value that the next
    /// writer of the resource saw.
    AppliedLate(Option<Bytes>),
}

/// The storage is simulated, so only the engine's own work takes time.
fn engine(directory: &std::path::Path, load: &Load) -> Arc<cntryl_midge::Engine> {
    let options = cntryl_midge::OpenOptions::local(directory)
        .filesystem_for_testing(Arc::new(CrashDevice::new().fs()))
        .storage_io_timeout(load.response_limit.mul_f32(0.9))
        .runtime_response_timeout(load.response_limit)
        .build()
        .expect("options");
    Arc::new(cntryl_midge::Engine::open(options).expect("engine"))
}

fn commit_rows(engine: &cntryl_midge::Engine, family: u32, rows: u32) -> bool {
    let mut tx = engine
        .begin_tx(family, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin other work");
    for row in 0..rows {
        tx.put(row.to_be_bytes().to_vec(), vec![7; 16], None)
            .expect("stage other work");
    }
    tx.commit(cntryl_midge::WriteOptions::buffered()).is_ok()
}

fn commit_behind_other_work(load: &Load) -> Outcome {
    let directory = tempfile::tempdir().expect("directory");
    let engine = engine(directory.path(), load);
    if engine.create_column_family("cf_1").is_err() || engine.create_column_family("cf_2").is_err()
    {
        return Outcome::Rejected;
    }
    let mut broker = Broker::with_store(KvStore::new(engine.clone()), &[1], |sink| sink);
    let tx = broker.begin(1, 7, ROUTE, 1);
    broker.put(1, 7, tx, ROUTE, (KEY, b"1")).expect("PUT");
    let (rows, busy_engine) = (load.rows, engine.clone());
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), move |_| {
            let start_other_work = move |_, _| {
                let threads: Vec<_> = (0..4)
                    .map(|_| {
                        let engine = busy_engine.clone();
                        std::thread::spawn(move || commit_rows(&engine, 2, rows))
                    })
                    .collect();
                // Once one of them is answered, the engine is busy with the others.
                while !threads.iter().any(std::thread::JoinHandle::is_finished) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(true)
            };
            // The COMMIT runs after this closure, and uses the hook up.
            std::mem::forget(inject_admission(Box::new(start_other_work)));
        });

    let sent = Instant::now();
    if broker.commit(1, 7, tx, ROUTE).is_ok() {
        return Outcome::AnsweredInTime;
    }
    let next_writer = loop {
        broker.sink.settle_unknown_writes();
        match broker.try_begin(1, 8, ROUTE, 1) {
            Ok(tx) => break tx,
            Err(_) if sent.elapsed() > load.response_limit * 40 => return Outcome::Rejected,
            Err(_) => {}
        }
    };
    let seen = broker.get(1, 8, next_writer, ROUTE, KEY);
    // The engine has finished all earlier writes once it accepts another one.
    while !commit_rows(&engine, 1, 1) {
        if sent.elapsed() > load.response_limit * 80 {
            return Outcome::Rejected;
        }
    }
    let check = broker.begin(1, 9, ROUTE, 0);
    match broker.get(1, 9, check, ROUTE, KEY) {
        Some(_) => Outcome::AppliedLate(seen),
        None => Outcome::Rejected,
    }
}

#[test]
fn should_reopen_a_resource_only_after_the_engine_has_applied_a_late_commit() {
    // Arrange
    let mut load = Load {
        response_limit: Duration::from_millis(250),
        rows: 20_000,
    };

    // Act
    let seen_by_next_writer = (0..12).find_map(|_| {
        match commit_behind_other_work(&load) {
            Outcome::AnsweredInTime => load.rows *= 2,
            Outcome::Rejected => load.response_limit *= 2,
            Outcome::AppliedLate(seen) => return Some(seen),
        }
        None
    });

    // Assert
    assert_eq!(seen_by_next_writer, Some(Some(Bytes::from_static(b"1"))));
}
