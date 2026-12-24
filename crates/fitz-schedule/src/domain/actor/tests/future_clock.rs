//! A fire time stored while the wall clock was wrong must not outlive the
//! correction, and a small backward step must not repeat an occurrence.

use super::*;

const ROUTE: &str = "schedule://acme/jobs/daily/run";

fn start_at(store: &ScheduleStore, epoch: u64) -> (Arc<MockClock>, ScheduleActor) {
    let clock = Arc::new(MockClock::new(epoch));
    let actor = ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        store.clone(),
        fitz_storage::domains::WritePolicy::Buffered,
        clock.clone(),
    );
    (clock, actor)
}

fn create(actor: &mut ScheduleActor, cron: &str) {
    actor
        .create_schedule(ROUTE.to_string(), cron.to_string(), Bytes::new())
        .expect("create schedule");
}

fn stored_fire_ms(store: &ScheduleStore) -> u64 {
    store.load_all(1).expect("load").schedules[0].next_fire_ms
}

/// Created normally in 2026, then one boot with the clock ten years ahead.
fn store_after_boot_with_future_clock() -> ScheduleStore {
    let store = ScheduleStore::new(create_in_memory_test_engine_with_cfs(&[1]));
    let (_, mut actor) = start_at(&store, epoch_ms(2026, 6, 1, 8, 0, 0));
    create(&mut actor, "0 9 * * *");
    drop(start_at(&store, epoch_ms(2036, 6, 1, 8, 0, 0)));
    assert_eq!(stored_fire_ms(&store), epoch_ms(2036, 6, 1, 9, 0, 0));
    store
}

#[test]
fn should_resume_at_next_cron_time_given_restart_after_clock_was_corrected() {
    // Arrange
    let store = store_after_boot_with_future_clock();
    let next = epoch_ms(2026, 6, 2, 9, 0, 0);

    // Act
    let (_, actor) = start_at(&store, epoch_ms(2026, 6, 2, 8, 0, 0));

    // Assert
    assert_eq!(actor.schedules[ROUTE].next_fire_ms, next);
    assert_eq!(stored_fire_ms(&store), next);
    assert_eq!(
        actor.overdue_normalization_count(),
        0,
        "no occurrence was missed"
    );
}

#[test]
fn should_keep_next_cron_time_given_client_redeclares_after_clock_was_corrected() {
    // Arrange
    let store = store_after_boot_with_future_clock();
    let (_, mut actor) = start_at(&store, epoch_ms(2026, 6, 2, 8, 0, 0));

    // Act
    create(&mut actor, "0 9 * * *");

    // Assert
    assert_eq!(
        actor.schedules[ROUTE].next_fire_ms,
        epoch_ms(2026, 6, 2, 9, 0, 0)
    );
}

/// Fire at 09:00, restart with the clock `step_back` earlier, and count the
/// fires until 09:30.
fn fires_after_restart_with_clock_set_back(cron: &str, step_back: Duration) -> Vec<u64> {
    let store = ScheduleStore::new(create_in_memory_test_engine_with_cfs(&[1]));
    let (clock, mut actor) = start_at(&store, epoch_ms(2026, 6, 1, 8, 59, 30));
    create(&mut actor, cron);
    clock.advance(Duration::from_secs(31));
    let claims: Vec<_> = actor
        .claim_due_fires()
        .into_iter()
        .map(|claim| (claim.fire_ms, claim.route))
        .collect();
    actor.ack_pending_fire_claims(&claims).expect("acknowledge");
    assert_eq!(claims.len(), 1, "09:00 fired");
    let step_back_ms = u64::try_from(step_back.as_millis()).expect("milliseconds");

    let (clock, mut actor) = start_at(&store, clock.now_epoch_ms() - step_back_ms);
    let mut fires = Vec::new();
    while clock.now_epoch_ms() < epoch_ms(2026, 6, 1, 9, 30, 0) {
        clock.advance(Duration::from_secs(1));
        fires.extend(actor.claim_due_fires().iter().map(|claim| claim.fire_ms));
    }
    fires
}

#[test]
fn should_not_repeat_an_occurrence_when_the_clock_steps_back_across_a_restart() {
    // Arrange
    let steps = [2, 30, 120, 299].map(Duration::from_secs);

    // Act
    let fires = steps.map(|step| fires_after_restart_with_clock_set_back("*/20 * * * *", step));

    // Assert
    for (step, fires) in steps.iter().zip(fires) {
        assert_eq!(fires, [epoch_ms(2026, 6, 1, 9, 20, 0)], "after {step:?}");
    }
}

#[test]
fn should_resume_at_once_when_the_clock_steps_back_by_more_than_the_tolerance() {
    // Arrange
    let step = Duration::from_mins(10);

    // Act
    let fires = fires_after_restart_with_clock_set_back("*/20 * * * *", step);

    // Assert: the clock says that 09:00 is still to come.
    assert_eq!(
        fires,
        [
            epoch_ms(2026, 6, 1, 9, 0, 0),
            epoch_ms(2026, 6, 1, 9, 20, 0)
        ]
    );
}

#[test]
fn should_keep_a_distant_fire_time_that_the_expression_explains() {
    // Arrange: the next leap day is years away, which is no sign of a bad clock.
    let store = ScheduleStore::new(create_in_memory_test_engine_with_cfs(&[1]));
    let (_, mut actor) = start_at(&store, epoch_ms(2025, 6, 1, 8, 0, 0));
    create(&mut actor, "0 9 29 2 *");

    // Act
    let (_, restarted) = start_at(&store, epoch_ms(2026, 6, 1, 8, 0, 0));

    // Assert
    assert_eq!(
        restarted.schedules[ROUTE].next_fire_ms,
        epoch_ms(2028, 2, 29, 9, 0, 0)
    );
}
