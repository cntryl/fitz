//! While storage is full, due schedules wait. They fire once it accepts writes,
//! and the log tells the operator about an outage that does not end soon.

use super::late_commit::logged;
use super::*;
use cntryl_midge::{Engine, OpenOptions, Transaction, TransactionMode, WriteOptions};

const MEMTABLE_BYTES: usize = 1024 * 1024;

/// A family with one schedule that is due every minute.
struct Family {
    engine: Arc<Engine>,
    clock: Arc<MockClock>,
    actor: ScheduleActor,
    _directory: tempfile::TempDir,
}

impl Family {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::local(directory.path())
            .with_memtable_size_limit(MEMTABLE_BYTES)
            .with_memtable_flush_threshold(MEMTABLE_BYTES)
            .build()
            .expect("build Midge options");
        let engine = Arc::new(Engine::open(options).expect("open Midge engine"));
        engine
            .create_column_family("cf_1")
            .expect("create column family");
        let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
        let mut actor = ScheduleActor::new_with_clock(
            RouteFamily::new(1),
            ScheduleStore::new(engine.clone()),
            fitz_storage::domains::WritePolicy::Buffered,
            clock.clone(),
        );
        actor
            .create_schedule(
                "schedule://acme/jobs/report/run".to_string(),
                "* * * * *".to_string(),
                Bytes::new(),
            )
            .expect("create schedule");
        clock.advance(Duration::from_mins(1));
        Self {
            engine,
            clock,
            actor,
            _directory: directory,
        }
    }

    /// Fill the memory for writes, as another domain could. It stays full for as
    /// long as the returned reader lives.
    fn fill_storage(&self) -> Transaction {
        let mut write = self
            .engine
            .begin_tx(1, TransactionMode::ReadWrite)
            .expect("begin write");
        write
            .put(b"other".to_vec(), vec![7; 3 * MEMTABLE_BYTES], None)
            .expect("stage row");
        write
            .commit(WriteOptions::best_effort())
            .expect("fill the memory");
        let reader = self
            .engine
            .begin_tx(1, TransactionMode::ReadOnly)
            .expect("begin read");
        let families = self.engine.list_column_families().expect("list families");
        let family = families.iter().find(|family| family.id() == 1);
        self.engine
            .flush_cf(family.expect("family 1 exists"))
            .expect("retire the memtable that the reader holds");
        reader
    }

    fn wait_until_storage_accepts_writes(&self) {
        let cleared = self
            .engine
            .wait_for_write_stall_clear(1, Duration::from_mins(1));
        assert!(cleared.expect("wait for storage"));
    }

    /// Scan every 250 ms, like the timer. Returns how many occurrences fired, and
    /// what an operator sees in the log.
    fn scan_for(&mut self, time: Duration) -> (usize, Vec<String>) {
        const TICK: Duration = Duration::from_millis(250);
        let mut fired = 0;
        let mut log = logged(|| {
            for _ in 0..time.as_millis() / TICK.as_millis() {
                self.clock.advance(TICK);
                fired += self.actor.claim_due_fires().len();
            }
        });
        log.retain(|line| line.starts_with("WARN") || line.starts_with("ERROR"));
        (fired, log)
    }
}

#[test]
fn should_fire_again_without_a_restart_after_storage_was_full() {
    // Arrange
    let mut family = Family::new();
    let reader = family.fill_storage();
    let (fired_while_full, _) = family.scan_for(Duration::from_secs(1));

    // Act
    drop(reader);
    family.wait_until_storage_accepts_writes();
    let (fired, _) = family.scan_for(Duration::from_millis(250));

    // Assert
    assert_eq!((fired_while_full, fired), (0, 1));
}

#[test]
fn should_name_the_memory_budget_when_storage_stays_full() {
    // Arrange
    let mut family = Family::new();
    let _reader = family.fill_storage();
    let (_, first) = family.scan_for(Duration::from_secs(29));

    // Act
    let (_, later) = family.scan_for(Duration::from_secs(29));

    // Assert: not a line for each of the four scans per second.
    assert_eq!(first.len(), 1, "{first:?}");
    assert!(first[0].starts_with("WARN"), "{first:?}");
    assert_eq!(later.len(), 1, "{later:?}");
    assert!(later[0].starts_with("ERROR"), "{later:?}");
    assert!(later[0].contains("FITZ_STORAGE_MEMORY_BUDGET_BYTES"));
}

#[test]
fn should_report_the_end_of_a_reported_outage() {
    // Arrange
    let mut family = Family::new();
    let reader = family.fill_storage();
    family.scan_for(Duration::from_secs(31));
    drop(reader);
    family.wait_until_storage_accepts_writes();

    // Act
    let (_, log) = family.scan_for(Duration::from_secs(5));

    // Assert
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(log[0].contains("fires again"), "{log:?}");
}
