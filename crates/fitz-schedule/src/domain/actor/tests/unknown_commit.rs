//! Skipping forward is for downtime. A reload while the broker runs must not
//! cost it a due occurrence.

use super::*;

fn create_daily(actor: &mut ScheduleActor, name: &str) -> Result<bool, String> {
    actor.create_schedule(
        format!("schedule://acme/jobs/{name}/run"),
        "0 9 * * *".to_string(),
        Bytes::new(),
    )
}

/// Run the 250 ms due scan for five seconds and list the fire time of every
/// occurrence it claimed.
fn scan_for_five_seconds(actor: &mut ScheduleActor, clock: &MockClock) -> Vec<u64> {
    for _ in 0..20 {
        actor.claim_due_fires();
        clock.advance(Duration::from_millis(250));
    }
    actor
        .pending_claimed_occurrences_for_publish()
        .iter()
        .map(|claim| claim.fire_ms)
        .collect()
}

#[test]
fn should_claim_every_due_occurrence_once_when_a_claim_commit_outcome_is_unknown() {
    // Arrange: more due definitions than one claim batch holds.
    const COUNT: usize = 100;
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 59)));
    let mut actor = make_actor_with_clock(clock.clone());
    for index in 0..COUNT {
        create_daily(&mut actor, &format!("daily-{index}")).expect("create");
    }
    clock.advance(Duration::from_secs(2));
    actor
        .store
        .report_unknown_after_next_applied_commit_for_tests();

    // Act
    let claimed = scan_for_five_seconds(&mut actor, &clock);

    // Assert
    assert_eq!(claimed, [epoch_ms(2026, 6, 1, 9, 0, 0); COUNT]);
}

#[test]
fn should_claim_occurrence_that_came_due_while_a_create_commit_outcome_was_unknown() {
    // Arrange: the actor waits on the ambiguous commit while 09:00 passes.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    create_daily(&mut actor, "due").expect("create");
    clock.advance(Duration::from_mins(1));
    actor
        .store
        .report_unknown_after_next_applied_commit_for_tests();
    let ambiguous = create_daily(&mut actor, "ambiguous");

    // Act
    let claimed = scan_for_five_seconds(&mut actor, &clock);

    // Assert
    assert!(ambiguous.is_err(), "the create outcome is unknown");
    assert_eq!(claimed, [epoch_ms(2026, 6, 1, 9, 0, 0)]);
}

#[test]
fn should_retain_startup_normalization_count_when_reloading() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    create_daily(&mut actor, "overdue").expect("create");
    clock.advance(Duration::from_mins(1));
    let mut restarted =
        ScheduleActor::new_with_clock(actor.family, actor.store.clone(), actor.write_policy, clock);
    restarted.store.mark_unknown_commit_outcome();

    // Act
    let reloaded = restarted.reconcile_unknown_commit();

    // Assert
    assert_eq!(reloaded, Ok(true));
    assert_eq!(restarted.overdue_normalization_count(), 1);
}

#[test]
fn should_continue_a_burst_without_waiting_after_a_reload() {
    // Arrange: the first batch leaves one due definition behind.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 59)));
    let mut actor = make_actor_with_clock(clock.clone());
    for index in 0..=super::super::MAX_DUE_CLAIMS_PER_SCAN {
        create_daily(&mut actor, &format!("daily-{index}")).expect("create");
    }
    clock.advance(Duration::from_secs(2));
    let first = actor.claim_due_fires().len();
    actor.store.mark_unknown_commit_outcome();

    // Act: no time passes, so a scan that starts a new burst is ignored.
    let second = actor.claim_due_fires().len();

    // Assert
    assert_eq!((first, second), (super::super::MAX_DUE_CLAIMS_PER_SCAN, 1));
}

/// Only a refusal proves that storage will never apply the write.
#[test]
fn should_expect_a_late_write_unless_storage_refused_the_commit() {
    use cntryl_midge::MidgeError;
    type Failure = fn(String) -> MidgeError;
    for (failure, can_apply_late) in [
        (MidgeError::Closed as Failure, false),
        (MidgeError::Busy, false),
        (MidgeError::Fenced, false),
        (MidgeError::Timeout, true),
        (MidgeError::Internal, true),
        (MidgeError::OutcomeUnknown, true),
    ] {
        // Arrange
        let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
        let mut actor = make_actor_with_clock(clock);
        let before = actor.store.unknown_commit_generation();
        let error = failure("the answer of storage".to_string());
        let name = error.to_string();
        actor.store.refuse_next_commit_for_tests(error);

        // Act
        let created = create_daily(&mut actor, "daily");

        // Assert
        assert!(created.is_err(), "{name}");
        let expects_late_write = actor.store.unknown_commit_generation() != before;
        assert_eq!(expects_late_write, can_apply_late, "{name}");
    }
}
