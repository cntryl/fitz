//! The due heap keeps entries of cancelled and replaced schedules until it is
//! rebuilt. They must cost neither single changes nor due scans much.

use super::*;

const MINUTE: Duration = Duration::from_mins(1);

fn route(index: usize) -> String {
    format!("schedule://acme/jobs/job-{index:05}/run")
}

fn entry(index: usize, cron: &str) -> ScheduleCreateEntry {
    ScheduleCreateEntry {
        route: route(index),
        cron: cron.to_string(),
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: Bytes::new(),
    }
}

/// Count how often the heap shrinks, which is what a rebuild does, while
/// `changes` single schedules are replaced.
fn rebuilds_per_change(schedules: usize, changes: usize) -> f64 {
    let mut actor = make_actor();
    let entries = (0..schedules).map(|index| entry(index, "0 2 * * *"));
    actor.create_schedules(entries.collect()).expect("create");
    let mut rebuilt_entries = 0;
    for change in 0..changes {
        let before = actor.ready_heap.len();
        let replacement = entry(change % schedules, &format!("{} 3 * * *", change % 60));
        actor.create_schedules(vec![replacement]).expect("replace");
        if actor.ready_heap.len() < before {
            rebuilt_entries += actor.ready_heap.len();
        }
    }
    f64::from(u32::try_from(rebuilt_entries).expect("entries"))
        / f64::from(u32::try_from(changes).expect("changes"))
}

#[test]
fn should_rebuild_the_heap_at_a_cost_per_change_that_does_not_grow_with_the_family() {
    // Arrange
    let changes = 2_000;

    // Act
    let small = rebuilds_per_change(100, changes);
    let large = rebuilds_per_change(500, changes);

    // Assert
    assert!(small <= 1.0, "{small} entries rebuilt per change");
    assert!(large <= 1.0, "{large} entries rebuilt per change");
}

#[test]
fn should_fire_a_due_schedule_in_one_scan_given_many_stale_entries() {
    // Arrange: 500 cancelled schedules were due before the live one.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 58, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    let kept = 500..1_100;
    let entries = (0..500)
        .map(|index| entry(index, "59 8 * * *"))
        .chain(kept.clone().map(|index| entry(index, "0 10 * * *")))
        .chain([entry(9_999, "0 9 * * *")]);
    actor.create_schedules(entries.collect()).expect("create");
    for index in 0..500 {
        actor.delete_schedule(&route(index)).expect("cancel");
    }
    assert!(actor.ready_heap.len() >= 1_100, "stale entries remain");
    clock.advance(MINUTE * 2);

    // Act
    let fired: Vec<_> = actor
        .claim_due_fires()
        .into_iter()
        .map(|claim| claim.route.to_string())
        .collect();

    // Assert
    assert_eq!(fired, [route(9_999)]);
    assert!(!actor.has_due_backlog(), "stale entries are not a backlog");
}

#[test]
fn should_fire_once_when_a_schedule_returns_to_an_earlier_expression() {
    // Arrange: the heap holds the same fire time of this schedule three times.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 58, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    for cron in [
        "0 9 * * *",
        "0 10 * * *",
        "0 9 * * *",
        "0 10 * * *",
        "0 9 * * *",
    ] {
        actor
            .create_schedules(vec![entry(0, cron)])
            .expect("create");
    }
    clock.advance(MINUTE * 2);

    // Act
    let fired = actor.claim_due_fires().len();
    clock.advance(Duration::from_millis(250));
    let again = actor.claim_due_fires().len();

    // Assert
    assert_eq!((fired, again), (1, 0));
}
