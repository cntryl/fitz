//! While storage is full, due schedules wait. They fire once it accepts writes,
//! and the log tells the operator about an outage that does not end soon.

use super::late_commit::logged;
use super::*;
use cntryl_midge::{
    Engine, MidgeError, OpenOptions, ResourceLimitReason, TransactionMode, WriteOptions,
};
use fitz_storage::testkit::held_memory::HeldMemory;

const MEMTABLE_BYTES: usize = 1024 * 1024;
pub(super) const ROUTE: &str = "schedule://acme/jobs/report/run";

/// A family with one schedule that is due every minute.
pub(super) struct Family {
    engine: Arc<Engine>,
    pub(super) clock: Arc<MockClock>,
    pub(super) actor: ScheduleActor,
    _directory: tempfile::TempDir,
}

impl Family {
    pub(super) fn new() -> Self {
        let directory = tempfile::tempdir().expect("create Midge directory");
        let options = OpenOptions::local(directory.path())
            .with_memtable_size_limit(MEMTABLE_BYTES)
            .build()
            .expect("build Midge options");
        let engine = Arc::new(Engine::open(options).expect("open Midge engine"));
        engine
            .create_column_family("cf_1")
            .expect("create column family");
        let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
        let mut actor = ScheduleActor::new_with_clock(
            RouteFamily::new(1),
            // Most of these tests scan a full storage many times.
            ScheduleStore::new(engine.clone()).with_room_wait(Duration::ZERO),
            fitz_storage::domains::WritePolicy::Buffered,
            clock.clone(),
        );
        actor
            .create_schedule(ROUTE.to_string(), "* * * * *".to_string(), Bytes::new())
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
    /// long as the returned scan is open.
    pub(super) fn fill_storage(&self) -> HeldMemory {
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
        let scan = HeldMemory::of_family(&self.engine, 1);
        let families = self.engine.list_column_families().expect("list families");
        let family = families.iter().find(|family| family.id() == 1);
        self.engine
            .flush_cf(family.expect("family 1 exists"))
            .expect("retire the memtable that the scan holds");
        scan
    }

    pub(super) fn wait_until_storage_accepts_writes(&self) {
        let cleared = self
            .engine
            .wait_for_write_stall_clear(1, Duration::from_mins(1));
        assert!(cleared.expect("wait for storage"));
    }

    /// Storage was full for long enough to be reported, and accepts writes again.
    fn after_a_reported_outage() -> Self {
        let mut family = Self::new();
        let scan = family.fill_storage();
        let (fired, log) = family.scan_for(Duration::from_secs(31));
        assert_eq!(fired, 0);
        assert!(log.iter().any(|line| line.starts_with("ERROR")), "{log:?}");
        drop(scan);
        family.wait_until_storage_accepts_writes();
        family
    }

    /// Scan every 250 ms, like the timer. Returns how many occurrences fired, and
    /// what an operator sees in the log.
    fn scan_for(&mut self, time: Duration) -> (usize, Vec<String>) {
        self.scan_with(time, |_| {})
    }

    /// Like `scan_for`, with an action before each scan.
    fn scan_with(
        &mut self,
        time: Duration,
        before_scan: impl Fn(&ScheduleStore),
    ) -> (usize, Vec<String>) {
        const TICK: Duration = Duration::from_millis(250);
        let mut fired = 0;
        let mut log = logged(|| {
            for _ in 0..time.as_millis() / TICK.as_millis() {
                self.clock.advance(TICK);
                before_scan(&self.actor.store);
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
    let scan = family.fill_storage();
    let (fired_while_full, _) = family.scan_for(Duration::from_secs(1));

    // Act
    drop(scan);
    family.wait_until_storage_accepts_writes();
    let (fired, _) = family.scan_for(Duration::from_millis(250));

    // Assert
    assert_eq!((fired_while_full, fired), (0, 1));
}

#[test]
fn should_name_the_memory_budget_when_storage_stays_full() {
    // Arrange
    let mut family = Family::new();
    let _scan = family.fill_storage();
    let (_, first) = family.scan_for(Duration::from_secs(29));

    // Act
    let (_, later) = family.scan_for(Duration::from_secs(29));

    // Assert: not a line for each of the four scans per second.
    assert_eq!(first.len(), 1, "{first:?}");
    assert!(first[0].starts_with("WARN"), "{first:?}");
    assert_eq!(later.len(), 1, "{later:?}");
    assert!(later[0].starts_with("ERROR"), "{later:?}");
    assert!(later[0].contains("FITZ_STORAGE_MEMORY_BUDGET_MIB"));
}

/// More memory helps neither a full disk nor a writer that lost its lease.
#[test]
fn should_recommend_a_larger_budget_only_when_memory_is_short() {
    type Refusal = fn(String) -> MidgeError;
    for (refusal, recommended) in [
        (
            (|cause| MidgeError::resource_limit(ResourceLimitReason::Memory, cause)) as Refusal,
            true,
        ),
        (MidgeError::NoSpace, false),
        (MidgeError::Fenced, false),
    ] {
        // Arrange: one refusal per scan is enough when a scan does not split.
        let mut family = Family::new();
        family.actor.max_bytes_per_claim_commit = super::super::MAX_BYTES_PER_COMMIT;

        // Act
        let (_, log) = family.scan_with(Duration::from_secs(31), |store| {
            store.refuse_next_commit_for_tests(refusal("the real cause".to_string()));
        });

        // Assert
        let error = log.last().expect("a report");
        assert!(error.starts_with("ERROR"), "{log:?}");
        assert!(error.contains("the real cause"), "{error}");
        let names_budget = error.contains("FITZ_STORAGE_MEMORY_BUDGET_MIB");
        assert_eq!(names_budget, recommended, "{error}");
    }
}

fn assert_only_reports_the_end(log: &[String]) {
    assert_eq!(log.len(), 1, "{log:?}");
    assert!(log[0].starts_with("WARN"), "{log:?}");
    assert!(log[0].contains("no longer refuses"), "{log:?}");
}

#[test]
fn should_report_the_end_of_a_reported_outage() {
    // Arrange
    let mut family = Family::after_a_reported_outage();

    // Act
    let (fired, log) = family.scan_for(Duration::from_secs(5));

    // Assert
    assert_eq!(fired, 1);
    assert_only_reports_the_end(&log);
}

#[test]
fn should_report_the_end_when_the_waiting_schedule_is_cancelled() {
    // Arrange
    let mut family = Family::after_a_reported_outage();
    let cancelled = family.actor.delete_schedule(ROUTE);

    // Act
    let (fired, log) = family.scan_for(Duration::from_secs(5));

    // Assert
    assert_eq!((cancelled, fired), (Ok(true), 0));
    assert_only_reports_the_end(&log);
}

#[test]
fn should_report_the_end_when_the_answer_to_a_stored_claim_is_lost() {
    // Arrange
    let mut family = Family::after_a_reported_outage();
    family
        .actor
        .store
        .report_unknown_after_next_applied_commit_for_tests();

    // Act
    let (_, log) = family.scan_for(Duration::from_secs(5));

    // Assert
    assert_eq!(family.actor.pending_fire_count(), 1);
    assert_only_reports_the_end(&log);
}

#[test]
fn should_report_the_end_after_the_family_was_reloaded() {
    // Arrange: a write without a certain outcome reloads the family.
    let mut family = Family::after_a_reported_outage();
    family
        .actor
        .store
        .report_unknown_after_next_applied_commit_for_tests();
    let created = family.actor.create_schedule(
        "schedule://acme/jobs/other/run".to_string(),
        "* * * * *".to_string(),
        Bytes::new(),
    );

    // Act
    let (fired, log) = family.scan_for(Duration::from_secs(5));

    // Assert
    assert!(created.is_err());
    assert_eq!(fired, 1);
    assert_only_reports_the_end(&log);
}
