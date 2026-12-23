use fitz_schedule::domain::protocol::{CronField, CronSchedule};

const FOUR_DAYS_MS: u64 = 4 * 24 * 60 * 60 * 1_000;

#[test]
fn should_preserve_compiled_weekdays_when_changing_an_inspected_field_copy() {
    // Arrange
    let schedule: fitz_schedule::domain::CronSchedule =
        CronSchedule::parse("0 0 * * 1,3").expect("valid weekday expression");
    let mut inspected = schedule.day_of_week().clone();

    // Act
    if let CronField::List(days) = &mut inspected {
        days.clear();
    } else {
        panic!("expected a parsed weekday list");
    }
    // The epoch was a Thursday, so the next Monday is four days later.
    let next = schedule.next_fire_ms(0);

    // Assert
    assert!(matches!(inspected, CronField::List(days) if days.is_empty()));
    assert_eq!(next, Ok(FOUR_DAYS_MS));
}

#[test]
fn should_apply_a_new_weekday_expression_after_replacing_a_parsed_schedule() {
    // Arrange
    let original = CronSchedule::parse("0 0 * * *").expect("valid daily expression");
    let mut schedules = [original];

    // Act
    schedules[0] = CronSchedule::parse("0 0 * * 1").expect("valid Monday expression");
    let next = schedules[0].next_fire_ms(0);

    // Assert
    assert_eq!(next, Ok(FOUR_DAYS_MS));
}
