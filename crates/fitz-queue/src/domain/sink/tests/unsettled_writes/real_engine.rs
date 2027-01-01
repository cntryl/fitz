//! An ENQUEUE that the real engine applies after its answer has timed out.

use super::super::client_bench::*;
use super::super::*;
use cntryl_midge::__internal::simulation::CrashDevice;

/// How long the engine may take for an answer, and how many rows of other work
/// it gets first. How long that work takes depends on the machine.
struct Load {
    response_limit: Duration,
    rows: u32,
}

/// What became of an ENQUEUE that waited in the engine behind other work.
enum Outcome {
    AnsweredInTime,
    /// The engine rejected it, or takes no writes at all any more.
    Rejected,
    /// Applied after its answer timed out. These are the messages that the
    /// next worker got.
    AppliedLate(Vec<String>),
}

/// The storage is simulated, so only the engine's own work takes time.
fn engine(directory: &std::path::Path, load: &Load) -> Arc<cntryl_midge::Engine> {
    let options = cntryl_midge::OpenOptions::local(directory)
        .filesystem_for_testing(Arc::new(CrashDevice::new().fs()))
        .storage_io_timeout_for_testing(load.response_limit.mul_f32(0.9))
        .runtime_response_timeout_for_testing(load.response_limit)
        .build()
        .expect("options");
    Arc::new(cntryl_midge::Engine::open(options).expect("engine"))
}

fn commit_rows(engine: &cntryl_midge::Engine, rows: u32) -> bool {
    let mut transaction = engine
        .begin_tx(2, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin other work");
    for row in 0..rows {
        transaction
            .put(row.to_be_bytes().to_vec(), vec![7; 16], None)
            .expect("stage other work");
    }
    let options = cntryl_midge::WriteOptions::best_effort();
    transaction.commit(options).is_ok()
}

/// Returns once the engine is busy.
fn start_other_work(engine: &Arc<cntryl_midge::Engine>, rows: u32) {
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let engine = engine.clone();
            std::thread::spawn(move || commit_rows(&engine, rows))
        })
        .collect();
    // Once one of them is answered, the engine works on the others.
    while !threads.iter().any(std::thread::JoinHandle::is_finished) {
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn enqueue_behind_other_work(load: &Load) -> Outcome {
    let directory = tempfile::tempdir().expect("directory");
    let engine = engine(directory.path(), load);
    if engine.create_column_family("cf_1").is_err() || engine.create_column_family("cf_2").is_err()
    {
        return Outcome::Rejected;
    }
    let bench = Bench::on(engine.clone());
    let client = bench.client(2);
    // The engine adds that wait to its time for an answer.
    bench.late_writes().limit_wait_for_room(Duration::ZERO);
    let (busy_engine, rows) = (engine.clone(), load.rows);
    bench
        .late_writes()
        .before_next(move || start_other_work(&busy_engine, rows));

    let sent = Instant::now();
    if bench.enqueue(&client, ROUTE, "late").is_ok() {
        return Outcome::AnsweredInTime;
    }
    let delivered = loop {
        bench.settle();
        match bench.reserve(&client, ROUTE) {
            Ok(jobs) => break jobs.into_iter().map(|job| job.body).collect(),
            Err(_) if sent.elapsed() > load.response_limit * 40 => return Outcome::Rejected,
            Err(_) => {}
        }
    };
    // The engine has finished all earlier writes once it accepts another one.
    while !commit_rows(&engine, 1) {
        if sent.elapsed() > load.response_limit * 80 {
            return Outcome::Rejected;
        }
    }
    if Bench::on(engine).sink.counts().ready == 1 {
        Outcome::AppliedLate(delivered)
    } else {
        Outcome::Rejected
    }
}

#[test]
fn should_open_a_queue_only_after_the_engine_has_applied_a_late_enqueue() {
    // Arrange
    let mut load = Load {
        response_limit: Duration::from_millis(250),
        rows: 20_000,
    };

    // Act
    let delivered = (0..12).find_map(|_| {
        match enqueue_behind_other_work(&load) {
            Outcome::AnsweredInTime => load.rows *= 2,
            Outcome::Rejected => load.response_limit *= 2,
            Outcome::AppliedLate(delivered) => return Some(delivered),
        }
        None
    });

    // Assert
    assert_eq!(delivered, Some(vec!["late".to_string()]));
}
