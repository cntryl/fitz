//! Claims copy each payload, and storage limits the size of a transaction. No
//! mix of sizes may stop a family from firing.

use super::startup_load::{cloud_storage, when_accepted};
use super::*;
use fitz_storage::domains::WritePolicy;

const LARGE: usize = 65_000;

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
    for memory_budget_mib in [32, 64] {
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
    // Arrange: schedules due at the same time fire in the order of their routes.
    let mut schedules = large_schedules();
    schedules.extend((0..3).map(|index| (format!("schedule://acme/jobs/small-{index}/run"), 10)));

    // Act
    let [_, fired] = fire_together(32, &schedules);

    // Assert
    let small = fired.iter().filter(|route| route.contains("/small-"));
    assert_eq!(small.count(), 3, "{fired:?}");
}

#[test]
fn should_fire_a_schedule_of_the_largest_accepted_size() {
    // Arrange: a definition fits one LIST response with its route named twice.
    let long = format!("schedule://acme/jobs/{}/run", "x".repeat(4_071));
    let schedules = ["schedule://acme/jobs/short/run".to_string(), long]
        .map(|route| (route.clone(), 65_535 - 51 - 9 - 2 * route.len()));

    // Act
    let [created, fired] = fire_together(32, &schedules);

    // Assert
    assert_eq!(fired, created);
}

#[test]
fn should_claim_full_batches_of_schedules_with_payloads_of_four_kibibytes() {
    // Arrange
    let mut actor = make_actor();
    for index in 0..40 {
        actor
            .create_schedule(
                format!("schedule://acme/jobs/job-{index}/run"),
                "* * * * *".to_string(),
                Bytes::from(vec![7; 4096]),
            )
            .expect("create");
    }
    actor.bench_prepare_scan(40);

    // Act
    let batches = [(); 2].map(|()| actor.claim_due_fires().len());

    // Assert
    assert_eq!(batches, [32, 8]);
}

#[test]
fn should_continue_the_burst_after_a_batch_that_was_full_by_size() {
    // Arrange
    let mut actor = make_actor();
    for (route, payload_len) in large_schedules().into_iter().take(5) {
        actor
            .create_schedule(
                route,
                "* * * * *".to_string(),
                Bytes::from(vec![7; payload_len]),
            )
            .expect("create");
    }
    actor.bench_prepare_scan(5);

    // Act
    let batches = [(); 2].map(|()| (actor.claim_due_fires().len(), actor.has_due_backlog()));

    // Assert
    assert_eq!(batches, [(3, true), (2, false)]);
}
