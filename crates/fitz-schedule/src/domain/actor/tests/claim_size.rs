//! Claims copy each payload, and storage limits the size of a transaction. No
//! mix of sizes may stop a family from firing.

use super::startup_load::{cloud_storage, when_accepted};
use super::*;
use fitz_storage::domains::WritePolicy;
use std::collections::HashSet;

const LARGE: usize = 65_000;

/// With this budget, storage takes at most 1 MiB in one transaction.
const REFUSING_MIB: usize = 16;

/// In strict cloud mode, 32 schedules that are due every minute. Together, their
/// claims need a transaction of almost 2 MiB.
struct LargeScan {
    _directory: tempfile::TempDir,
    clock: Arc<MockClock>,
    actor: ScheduleActor,
}

impl LargeScan {
    const SCHEDULES: usize = 32;

    fn new(memory_budget_mib: usize) -> Self {
        let (directory, engine) = cloud_storage(memory_budget_mib);
        let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
        let mut actor = ScheduleActor::new_with_clock(
            RouteFamily::new(1),
            ScheduleStore::new(engine),
            WritePolicy::CloudStrict,
            clock.clone(),
        );
        for index in 0..Self::SCHEDULES {
            when_accepted(|| {
                actor
                    .create_schedule(
                        format!("schedule://acme/jobs/job-{index}/run"),
                        "* * * * *".to_string(),
                        Bytes::from(vec![7; 60_000]),
                    )
                    .map(drop)
            });
        }
        Self {
            _directory: directory,
            clock,
            actor,
        }
    }

    /// Move to the next minute and wait until storage has no flush to finish.
    fn next_minute(&mut self) {
        self.clock.advance(Duration::from_mins(1));
        when_accepted(|| {
            self.actor
                .store
                .delete_obsolete_due_keys(1, &[b"unread".to_vec()], WritePolicy::CloudStrict)
                .map_err(String::from)
        });
    }

    /// Acknowledge every claim, so that the next minute starts without any.
    fn acknowledge_all(&mut self) {
        let claims: Vec<_> = self
            .actor
            .pending_claimed_occurrences_for_publish()
            .into_iter()
            .map(|claim| (claim.fire_ms, claim.route))
            .collect();
        when_accepted(|| self.actor.ack_pending_fire_claims(&claims).map(drop));
    }

    fn stored_claims(&self) -> usize {
        let claims = self.actor.store.load_pending_fire_claims(1);
        claims.expect("load claims").len()
    }
}

/// In cloud mode, make schedules with these payload sizes due at once. Returns
/// their routes, and those that fired before the next minute, both sorted.
fn fire_together(memory_budget_mib: usize, sizes: &[(String, usize)]) -> [Vec<String>; 2] {
    let (_directory, engine) = cloud_storage(memory_budget_mib);
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        ScheduleStore::new(engine),
        WritePolicy::CloudAsync,
        clock.clone(),
    );
    for (route, payload_len) in sizes {
        let payload = Bytes::from(vec![7; *payload_len]);
        when_accepted(|| {
            actor
                .create_schedule(route.clone(), "* * * * *".to_string(), payload.clone())
                .map(drop)
        });
    }
    let mut fired = Vec::new();
    clock.advance(Duration::from_secs(30));
    for _ in 0..239 {
        clock.advance(Duration::from_millis(250));
        let claims: Vec<_> = actor
            .claim_due_fires()
            .into_iter()
            .map(|claim| (claim.fire_ms, claim.route))
            .collect();
        when_accepted(|| actor.ack_pending_fire_claims(&claims).map(drop));
        fired.extend(claims.iter().map(|(_, route)| route.to_string()));
        if fired.len() == sizes.len() {
            break;
        }
        if claims.is_empty() {
            // Storage may have to finish a flush first.
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let mut created: Vec<_> = sizes.iter().map(|(route, _)| route.clone()).collect();
    created.sort();
    fired.sort();
    [created, fired]
}

fn large_schedules() -> Vec<(String, usize)> {
    (0..40)
        .map(|index| (format!("schedule://acme/jobs/large-{index}/run"), LARGE))
        .collect()
}

#[test]
fn should_fire_many_large_schedules_that_are_due_at_once() {
    for memory_budget_mib in [16, 32, 64] {
        // Arrange
        let schedules = large_schedules();

        // Act
        let [created, fired] = fire_together(memory_budget_mib, &schedules);

        // Assert
        assert_eq!(fired, created, "with a budget of {memory_budget_mib} MiB");
    }
}

#[test]
fn should_fire_small_schedules_that_are_due_with_many_large_ones() {
    // Arrange: a scan would claim the small ones together with many large ones.
    let mut schedules = large_schedules();
    schedules.extend((0..3).map(|index| (format!("schedule://acme/jobs/small-{index}/run"), 10)));

    for memory_budget_mib in [16, 32] {
        // Act
        let [_, fired] = fire_together(memory_budget_mib, &schedules);

        // Assert
        let small = fired.iter().filter(|route| route.contains("/small-"));
        assert_eq!(small.count(), 3, "with a budget of {memory_budget_mib} MiB");
    }
}

#[test]
fn should_fire_a_schedule_of_the_largest_accepted_size() {
    // Arrange: a definition fits one LIST response with its route named twice.
    let long = format!("schedule://acme/jobs/{}/run", "x".repeat(4_071));
    let schedules = ["schedule://acme/jobs/short/run".to_string(), long]
        .map(|route| (route.clone(), 65_535 - 51 - 9 - 2 * route.len()));

    for memory_budget_mib in [16, 32] {
        // Act
        let [created, fired] = fire_together(memory_budget_mib, &schedules);

        // Assert
        assert_eq!(fired, created, "with a budget of {memory_budget_mib} MiB");
    }
}

#[test]
fn should_claim_as_many_large_schedules_as_small_ones_in_a_scan() {
    // Storage may take a scan in one transaction, or only in several small ones.
    for (payload_len, max_bytes) in [
        (0, usize::MAX),
        (4096, usize::MAX),
        (LARGE, usize::MAX),
        (LARGE, super::super::MAX_BYTES_PER_COMMIT),
    ] {
        // Arrange: when a minute begins between the scans, all are due again.
        let clock = MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30));
        let mut actor = make_actor_with_clock(Arc::new(clock));
        actor.max_bytes_per_claim_commit = max_bytes;
        for index in 0..40 {
            actor
                .create_schedule(
                    format!("schedule://acme/jobs/job-{index}/run"),
                    "* * * * *".to_string(),
                    Bytes::from(vec![7; payload_len]),
                )
                .expect("create");
        }
        actor.bench_prepare_scan(40);

        // Act
        let scans = [(); 2].map(|()| (actor.claim_due_fires().len(), actor.has_due_backlog()));

        // Assert
        assert_eq!(
            scans,
            [(32, true), (8, false)],
            "with {payload_len} bytes, at most {max_bytes} in a transaction"
        );
    }
}

/// In strict cloud mode every transaction waits for the cloud.
#[test]
fn should_claim_a_large_scan_in_one_transaction_when_storage_accepts_it() {
    // Arrange: a second transaction would fail.
    let mut scan = LargeScan::new(256);
    scan.next_minute();
    scan.actor.store.fail_commit_after_for_tests(1);

    // Act
    let claimed = scan.actor.claim_due_fires().len();

    // Assert
    assert_eq!(claimed, LargeScan::SCHEDULES);
    assert_eq!(scan.stored_claims(), LargeScan::SCHEDULES);
}

#[test]
fn should_split_a_large_scan_at_once_when_storage_refuses_its_size() {
    // Arrange
    let mut scan = LargeScan::new(REFUSING_MIB);
    scan.next_minute();
    let unknown_outcomes = scan.actor.store.unknown_commit_generation();

    // Act
    let claimed = scan.actor.claim_due_fires();

    // Assert
    let routes: HashSet<_> = claimed.iter().map(|claim| &claim.route).collect();
    assert_eq!(
        (claimed.len(), routes.len(), scan.stored_claims()),
        (
            LargeScan::SCHEDULES,
            LargeScan::SCHEDULES,
            LargeScan::SCHEDULES
        )
    );
    assert_eq!(
        scan.actor.store.unknown_commit_generation(),
        unknown_outcomes,
        "a refused transaction stored nothing"
    );
}

#[test]
fn should_keep_splitting_large_scans_after_storage_refused_one() {
    // Arrange: neither the next minute nor a reload may try the large one again.
    let mut scan = LargeScan::new(REFUSING_MIB);
    scan.next_minute();
    scan.actor.claim_due_fires();
    scan.acknowledge_all();
    when_accepted(|| scan.actor.reload_from_store());
    scan.next_minute();
    scan.actor.store.fail_commit_after_for_tests(1);

    // Act
    let claimed = scan.actor.claim_due_fires().len();

    // Assert: only the first transaction passed, and it was a small one.
    assert!((1..LargeScan::SCHEDULES).contains(&claimed), "{claimed}");
    assert_eq!(scan.stored_claims(), claimed);
}

#[test]
fn should_claim_in_one_transaction_again_after_passing_memory_pressure() {
    // Arrange: storage had no memory for one large transaction.
    let mut scan = LargeScan::new(256);
    scan.next_minute();
    scan.actor
        .store
        .refuse_next_commit_for_tests(cntryl_midge::MidgeError::resource_limit(
            cntryl_midge::ResourceLimitReason::Memory,
            "pending memtable growth requires 9 bytes with 8 of 8 bytes already reserved"
                .to_string(),
        ));
    let under_pressure = scan.actor.claim_due_fires().len();
    scan.acknowledge_all();
    scan.next_minute();
    scan.actor.store.fail_commit_after_for_tests(1);

    // Act
    let claimed = scan.actor.claim_due_fires().len();

    // Assert
    assert_eq!(
        [under_pressure, claimed],
        [LargeScan::SCHEDULES, LargeScan::SCHEDULES]
    );
}
