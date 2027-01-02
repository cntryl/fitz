use super::*;

#[path = "cron_oracle_tests.rs"]
mod oracle;

fn utc(year: i32, month: u8, day: u8, hour: u8, minute: u8) -> u64 {
    let time = Date::from_calendar_date(year, month.try_into().unwrap(), day)
        .unwrap()
        .with_hms(hour, minute, 0)
        .expect("valid time")
        .as_utc();
    u64::try_from(epoch_ms(time)).expect("time after 1970")
}

fn next_after(expression: &str, after_ms: u64) -> u64 {
    CronSchedule::parse(expression)
        .expect("valid cron")
        .next_fire_ms(after_ms)
        .expect("next fire")
}

#[test]
fn should_parse_simple_cron_expression() {
    // Arrange
    let cron = "0 12 * * *";

    // Act
    let result = CronSchedule::parse(cron);

    // Assert
    assert!(result.is_ok());
}

#[test]
fn should_reject_invalid_cron_field_count() {
    // Arrange
    let cron = "0 12 *";

    // Act
    let result = CronSchedule::parse(cron);

    // Assert
    assert!(result.is_err());
}

#[test]
fn should_fire_at_every_hour_of_a_documented_range_step() {
    // Arrange
    let midnight = utc(2026, 3, 31, 0, 0);

    // Act
    let hours: Vec<_> = std::iter::successors(Some(midnight), |after| {
        Some(next_after("0 9-17/2 * * *", *after))
    })
    .skip(1)
    .take(6)
    .map(|fire| (fire - midnight) / 3_600_000)
    .collect();

    // Assert
    assert_eq!(hours, [9, 11, 13, 15, 17, 24 + 9]);
}

#[test]
fn should_reject_invalid_composite_cron_syntax() {
    // Arrange
    let expressions = [
        "0 9-17/2/3 * * *",
        "0 1,,2 * * *",
        "0 */0 * * *",
        "0 1-* * * *",
        "0 *,1 * * *",
    ];

    // Act
    let results = expressions.map(CronSchedule::parse);

    // Assert
    assert!(results.iter().all(Result::is_err));
}

#[test]
fn should_apply_standard_or_semantics_when_both_day_fields_are_restricted() {
    // Arrange
    let expression = "0 0 13 * 1";
    let monday = utc(2026, 3, 9, 0, 0);

    // Act
    let after_monday = next_after(expression, monday);
    let after_thirteenth = next_after(expression, after_monday);

    // Assert
    assert_eq!(after_monday, utc(2026, 3, 13, 0, 0));
    assert_eq!(after_thirteenth, utc(2026, 3, 16, 0, 0));
}

#[test]
fn should_reject_cron_with_impossible_calendar_date() {
    // Arrange
    let expression = "0 0 31 2 *";

    // Act
    let result = CronSchedule::parse(expression);

    // Assert
    assert_eq!(
        result.expect_err("February 31 is impossible"),
        "Cron expression has no possible fire time"
    );
}

#[test]
fn should_find_leap_day_after_non_leap_century_year() {
    // Arrange
    let after = utc(2096, 3, 1, 0, 0);

    // Act
    let next = next_after("0 0 29 2 *", after);

    // Assert
    assert_eq!(next, utc(2104, 2, 29, 0, 0));
}

#[test]
fn should_find_the_next_fire_of_common_schedules_in_the_middle_of_a_minute() {
    // Arrange
    let after = utc(2026, 3, 31, 10, 14) + 30_500;
    let expected = [
        ("* * * * *", utc(2026, 3, 31, 10, 15)),
        ("0 * * * *", utc(2026, 3, 31, 11, 0)),
        ("15 6 * * *", utc(2026, 4, 1, 6, 15)),
        ("0 2 1 * *", utc(2026, 4, 1, 2, 0)),
    ];

    // Act
    let calculated = expected.map(|(expression, _)| (expression, next_after(expression, after)));

    // Assert
    assert_eq!(calculated, expected);
}

#[test]
fn should_not_return_the_minute_it_starts_from() {
    // Arrange
    let minute = utc(2026, 3, 31, 6, 0);

    // Act
    let from_before = next_after("0 6 * * *", minute - 1);
    let from_minute = next_after("0 6 * * *", minute);

    // Assert
    assert_eq!(from_before, minute);
    assert_eq!(from_minute, utc(2026, 4, 1, 6, 0));
}

#[test]
fn should_stop_at_the_last_supported_calendar_minute() {
    // Arrange
    let schedule = CronSchedule::parse("0 0 1 1 *").expect("valid cron");
    let after = utc(262_142, 12, 31, 23, 58);

    // Act
    let result = schedule.next_fire_ms(after);

    // Assert
    assert_eq!(
        result,
        Err("Cron schedule has no next fire time in the calendar".to_string())
    );
}

#[test]
fn should_report_an_error_instead_of_a_time_beyond_the_calendar() {
    // Arrange
    let schedule = CronSchedule::parse("* * * * *").expect("valid cron");

    // Act
    let result = schedule.next_fire_ms(u64::MAX);

    // Assert
    assert_eq!(
        result,
        Err("Cron schedule has no next fire time in the calendar".to_string())
    );
}

/// A family parses expressions on its worker thread, so a rejected one must not
/// cost more than an accepted one. The search it replaced took milliseconds.
#[test]
fn should_reject_an_impossible_date_without_searching_the_calendar() {
    // Arrange
    let fastest_parse = |expression: &str| {
        (0..20)
            .map(|_| {
                let started = std::time::Instant::now();
                let _ = std::hint::black_box(CronSchedule::parse(expression));
                started.elapsed()
            })
            .min()
            .expect("twenty samples")
    };

    // Act
    let rejected = fastest_parse("0 0 31 2,4,6,9,11 *");

    // Assert
    assert!(
        rejected < std::time::Duration::from_millis(1),
        "rejecting took {rejected:?}"
    );
}

#[test]
fn should_keep_each_value_of_a_list_once_in_order() {
    // Arrange
    let expression = "58-59,0,3-5,4-6,*/20,0,10-30/10 * * * *";

    // Act
    let schedule = CronSchedule::parse(expression).expect("valid cron");

    // Assert
    let CronField::List(values) = schedule.minute() else {
        panic!("not a list");
    };
    assert_eq!(*values, [0, 3, 4, 5, 6, 10, 20, 30, 40, 58, 59]);
}

#[test]
fn should_match_the_same_minutes_for_a_range_as_for_its_list() {
    // Arrange
    let ranges = (0..60).flat_map(|start| (start..60).map(move |end| (start, end)));

    for (start, end) in ranges {
        let list: Vec<_> = (start..=end).map(|minute| minute.to_string()).collect();

        // Act
        let as_range = ValueSet::of(&CronField::Range(start, end), 0, 59);
        let as_list = ValueSet::of(
            &parse_cron_field(&list.join(","), 0, 59).expect("list"),
            0,
            59,
        );

        // Assert
        assert_eq!(as_range.0, as_list.0, "{start}-{end}");
    }
}
