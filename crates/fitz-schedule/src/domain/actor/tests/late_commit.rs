//! A commit whose response timed out stays queued in the engine and can still
//! apply. What the actor reads before then is not the final state.

use super::*;
use crate::domain::protocol::{ScheduleMessage, ScheduleResponse};

const ROUTE: &str = "schedule://acme/jobs/late/run";

fn create(actor: &mut ScheduleActor) -> Result<bool, String> {
    actor.create_schedule(ROUTE.to_string(), "* * * * *".to_string(), Bytes::new())
}

fn schedule_count_after_restart(actor: &ScheduleActor) -> Result<usize, String> {
    ScheduleActor::try_new_with_clock(
        actor.family,
        actor.store.clone(),
        actor.write_policy,
        actor.clock.clone(),
    )
    .map(|restarted| restarted.schedule_count())
}

#[test]
fn should_stop_firing_when_a_timed_out_cancel_applies_late() {
    // Arrange: the cancel times out, and so does the barrier sent after it.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    create(&mut actor).expect("create");
    actor.store.delay_next_commits_for_tests(2);
    actor
        .delete_schedule(ROUTE)
        .expect_err("the cancel outcome is unknown");
    clock.advance(Duration::from_mins(1));

    // Act
    let claimed = actor.claim_due_fires();
    let restarted = schedule_count_after_restart(&actor);

    // Assert
    assert!(claimed.is_empty(), "the cancelled schedule must not fire");
    assert_eq!(restarted, Ok(0));
}

#[test]
fn should_report_a_reload_outage_until_a_scan_can_reload() {
    // Arrange: a due schedule, and storage that answers no commit.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    create(&mut actor).expect("create");
    clock.advance(Duration::from_mins(1));
    let store = actor.store.clone();
    store.mark_unknown_commit_outcome();
    store.delay_next_commits_for_tests(usize::MAX);
    let mut scan = || {
        let fired = actor.claim_due_fires().len();
        (actor.reload_failing, fired)
    };

    // Act
    let during_outage = [scan(), scan()];
    store.delay_next_commits_for_tests(0);
    let after_outage = scan();

    // Assert
    assert_eq!(during_outage, [(true, 0), (true, 0)]);
    assert_eq!(after_outage, (false, 1));
}

#[test]
fn should_delete_a_timed_out_create_when_cancelled_before_it_applies() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock);
    actor.store.delay_next_commits_for_tests(1);
    create(&mut actor).expect_err("the create outcome is unknown");

    // Act
    let cancelled = actor.handle(ScheduleMessage::Cancel {
        route: ROUTE.to_string(),
    });
    actor.store.apply_delayed_commits_for_tests();
    let restarted = schedule_count_after_restart(&actor);

    // Assert
    assert!(matches!(cancelled, ScheduleResponse::Ok));
    assert_eq!(restarted, Ok(0), "a confirmed cancel must not come back");
}
