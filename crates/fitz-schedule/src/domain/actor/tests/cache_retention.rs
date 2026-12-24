//! A parsed cron expression lives exactly as long as a schedule that uses it.

use super::*;

fn expression(index: usize) -> String {
    format!("{} {} * * *", index % 60, index / 60)
}

fn entry(name: &str, cron: String) -> ScheduleCreateEntry {
    ScheduleCreateEntry {
        route: format!("schedule://acme/jobs/{name}/run"),
        cron,
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: Bytes::new(),
    }
}

#[test]
fn should_share_one_parsed_cron_between_schedules_with_the_same_expression() {
    // Arrange
    let mut actor = make_actor();
    actor
        .create_schedules(vec![
            entry("a", expression(1)),
            entry("b", expression(1)),
            entry("c", expression(2)),
        ])
        .expect("create batch");
    actor
        .create_schedules(vec![entry("d", expression(1))])
        .expect("create later");

    // Act
    let restarted = ScheduleActor::new(actor.family, actor.store.clone(), actor.write_policy);

    // Assert
    for actor in [actor, restarted] {
        let cron = |name: &str| &actor.schedules[&*format!("schedule://acme/jobs/{name}/run")].cron;
        assert!(Arc::ptr_eq(cron("a"), cron("b")));
        assert!(Arc::ptr_eq(cron("a"), cron("d")));
        assert!(!Arc::ptr_eq(cron("a"), cron("c")));
        assert_eq!(actor.crons.len(), 2);
    }
}

#[test]
fn should_release_parsed_crons_with_their_last_schedule() {
    // Arrange
    let mut actor = make_actor();
    actor
        .create_schedules(vec![entry("kept", expression(0))])
        .expect("create");

    // Act: replacing a schedule and cancelling it both end the use of a cron.
    for index in 0..256 {
        actor
            .create_schedules(vec![entry("churn", expression(index))])
            .expect("create");
        if index % 2 == 0 {
            actor
                .delete_schedule("schedule://acme/jobs/churn/run")
                .expect("cancel");
        }
    }
    actor
        .delete_schedule("schedule://acme/jobs/churn/run")
        .expect("cancel");

    // Assert
    let retained: Vec<_> = actor.crons.keys().map(ToString::to_string).collect();
    assert_eq!(retained, [expression(0)]);
}

#[test]
fn should_not_retain_parsed_crons_of_a_rejected_batch() {
    // Arrange
    let mut actor = make_actor();
    let entries = (0..256)
        .map(|index| entry(&format!("batch-{index}"), expression(index)))
        .chain([entry("invalid", "invalid".to_string())])
        .collect();

    // Act
    let result = actor.create_schedules(entries);

    // Assert
    assert!(result.is_err());
    assert!(actor.schedules.is_empty());
    assert!(actor.crons.is_empty());
}

#[test]
#[serial]
fn should_not_retain_parsed_crons_of_a_create_that_was_not_stored() {
    // Arrange
    let mut actor = make_actor();
    actor.store.fail_next_commit_for_tests();

    // Act
    let result = actor.create_schedules(vec![entry("failure", expression(1))]);

    // Assert
    assert!(result.is_err());
    assert!(actor.schedules.is_empty());
    assert!(actor.crons.is_empty());
}
