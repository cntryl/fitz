//! Compares the calculated fire times with a search that shares no code with
//! them: it reads the expression itself and walks a calendar of its own, one
//! minute at a time.

use super::super::CronSchedule;
use proptest::prelude::*;

const MINUTE_MS: u64 = 60_000;

/// The values one field allows, read from its text.
fn values(field: &str, min: u32, max: u32) -> Vec<u32> {
    let mut allowed = Vec::new();
    for part in field.split(',') {
        let (span, step) = part.split_once('/').map_or((part, 1), |(span, step)| {
            (span, step.parse().expect("step"))
        });
        let (from, to) = match (span, span.split_once('-')) {
            ("*", _) => (min, max),
            (_, Some((from, to))) => (from.parse().expect("from"), to.parse().expect("to")),
            (value, None) => (value.parse().expect("value"), value.parse().expect("value")),
        };
        let mut value = from;
        while value <= to {
            allowed.push(value);
            value += step;
        }
    }
    allowed
}

/// A UTC calendar that only knows how to step to the next minute.
#[derive(Clone, Copy, Debug)]
struct Calendar {
    epoch_minute: u64,
    year: u32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    weekday: u32,
}

impl Calendar {
    /// Midnight on 1 January. 1970 began on a Thursday.
    fn new_year(year: u32) -> Self {
        let days: u32 = (1970..year).map(|year| 365 + u32::from(leap(year))).sum();
        Self {
            epoch_minute: u64::from(days) * 24 * 60,
            year,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
            weekday: (4 + days) % 7,
        }
    }

    fn next_minute(&mut self) {
        self.epoch_minute += 1;
        self.minute += 1;
        if self.minute < 60 {
            return;
        }
        self.minute = 0;
        self.hour += 1;
        if self.hour < 24 {
            return;
        }
        self.hour = 0;
        self.weekday = (self.weekday + 1) % 7;
        self.day += 1;
        if self.day <= month_length(self.year, self.month) {
            return;
        }
        self.day = 1;
        self.month += 1;
        if self.month > 12 {
            self.month = 1;
            self.year += 1;
        }
    }
}

fn leap(year: u32) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn month_length(year: u32, month: u32) -> u32 {
    match month {
        2 if leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

struct Oracle {
    minutes: Vec<u32>,
    hours: Vec<u32>,
    days: Vec<u32>,
    months: Vec<u32>,
    weekdays: Vec<u32>,
    any_day: bool,
    any_weekday: bool,
}

impl Oracle {
    fn read(expression: &str) -> Self {
        let fields: Vec<_> = expression.split_whitespace().collect();
        Self {
            minutes: values(fields[0], 0, 59),
            hours: values(fields[1], 0, 23),
            days: values(fields[2], 1, 31),
            months: values(fields[3], 1, 12),
            weekdays: values(fields[4], 0, 6),
            any_day: fields[2] == "*",
            any_weekday: fields[4] == "*",
        }
    }

    /// With both day fields restricted, either may match. Otherwise the
    /// restricted one decides.
    fn matches_day(&self, day: u32, weekday: u32) -> bool {
        match (self.any_day, self.any_weekday) {
            (true, true) => true,
            (true, false) => self.weekdays.contains(&weekday),
            (false, true) => self.days.contains(&day),
            (false, false) => self.days.contains(&day) || self.weekdays.contains(&weekday),
        }
    }

    fn matches(&self, at: &Calendar) -> bool {
        self.minutes.contains(&at.minute)
            && self.hours.contains(&at.hour)
            && self.months.contains(&at.month)
            && self.matches_day(at.day, at.weekday)
    }

    /// The first `count` matching minutes from `at` on, none of them `limit`
    /// minutes away or more.
    fn search(&self, mut at: Calendar, limit: u64, count: usize) -> Vec<u64> {
        let end = at.epoch_minute + limit;
        let mut found = Vec::new();
        while at.epoch_minute < end && found.len() < count {
            if self.matches(&at) {
                found.push(at.epoch_minute * MINUTE_MS);
            }
            at.next_minute();
        }
        found
    }

    /// Whether any date of a whole Gregorian cycle matches.
    fn ever_matches(&self) -> bool {
        let mut weekday = Calendar::new_year(2000).weekday;
        for year in 2000..2400 {
            for month in 1..=12 {
                for day in 1..=month_length(year, month) {
                    if self.months.contains(&month) && self.matches_day(day, weekday) {
                        return true;
                    }
                    weekday = (weekday + 1) % 7;
                }
            }
        }
        false
    }
}

/// `count` successive fire times from the start of `at`'s minute on.
fn calculated(schedule: &CronSchedule, at: &Calendar, count: usize) -> Vec<u64> {
    let mut after = (at.epoch_minute * MINUTE_MS).saturating_sub(1);
    (0..count)
        .map(|_| {
            after = schedule.next_fire_ms(after).expect("a next fire time");
            after
        })
        .collect()
}

fn field(min: u32, max: u32) -> impl Strategy<Value = String> {
    let part = prop_oneof![
        3 => (min..=max).prop_map(|value| value.to_string()),
        1 => (min..=max, min..=max).prop_map(|(a, b)| format!("{}-{}", a.min(b), a.max(b))),
        1 => (min..=max, min..=max, 1..=max)
            .prop_map(|(a, b, step)| format!("{}-{}/{step}", a.min(b), a.max(b))),
        1 => (1..=max + 1).prop_map(|step| format!("*/{step}")),
    ];
    prop_oneof![
        2 => Just("*".to_string()),
        3 => part.clone(),
        1 => prop::collection::vec(part, 2..4).prop_map(|parts| parts.join(",")),
    ]
}

fn expression() -> impl Strategy<Value = String> {
    (
        field(0, 59),
        field(0, 23),
        field(1, 31),
        field(1, 12),
        field(0, 6),
    )
        .prop_map(|(minute, hour, day, month, weekday)| {
            format!("{minute} {hour} {day} {month} {weekday}")
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn should_find_the_same_fire_times_as_a_minute_by_minute_search(
        expression in expression(),
        year in 1971_u32..2200,
        skipped_minutes in 0_u32..527_040,
    ) {
        // Arrange
        const SEARCHED_MINUTES: u64 = 400 * 24 * 60;
        let oracle = Oracle::read(&expression);
        let mut start = Calendar::new_year(year);
        for _ in 0..skipped_minutes {
            start.next_minute();
        }

        // Act
        let parsed = CronSchedule::parse(&expression);

        // Assert
        match parsed {
            Ok(schedule) => {
                let expected = oracle.search(start, SEARCHED_MINUTES, 5);
                let actual = calculated(&schedule, &start, 5);
                let end = (start.epoch_minute + SEARCHED_MINUTES) * MINUTE_MS;
                prop_assert_eq!(&actual[..expected.len()], &expected[..]);
                prop_assert!(actual[expected.len()..].iter().all(|fire| *fire >= end));
            }
            Err(error) => {
                prop_assert_eq!(error, "Cron expression has no possible fire time");
                prop_assert!(!oracle.ever_matches());
            }
        }
    }
}

/// The dates where calendars go wrong: leap days, a century that is not a leap
/// year, short months, year ends, and both day fields together.
#[test]
fn should_find_the_same_rare_dates_as_a_minute_by_minute_search() {
    // Arrange
    let cases = [
        ("0 0 29 2 *", 2095),
        ("0 0 29 2 *", 2023),
        ("59 23 29 2 6", 2023),
        ("30 12 31 * *", 2025),
        ("0 0 30 1,2 *", 2027),
        ("59 23 31 12 *", 2025),
        ("0 0 1 1 *", 2027),
        ("0 0 13 * 5", 2026),
        ("0 0 31 2 1", 2026),
        ("0 0 31 2,4,6 */1", 2026),
        ("0 0 */31 2 *", 2026),
        ("*/7 5-23/6 28-31 2-12/5 0,6", 2099),
    ];

    for (expression, year) in cases {
        let start = Calendar::new_year(year);
        let nine_years = 9 * 366 * 24 * 60;

        // Act
        let expected = Oracle::read(expression).search(start, nine_years, 2);
        let schedule = CronSchedule::parse(expression).expect("valid expression");

        // Assert
        assert!(!expected.is_empty(), "{expression} fires within nine years");
        assert_eq!(
            calculated(&schedule, &start, expected.len()),
            expected,
            "{expression} from {year}"
        );
    }
}

/// Which dates exist decides alone, so every set of months is checked with the
/// days that some months lack.
#[test]
fn should_reject_exactly_the_dates_that_no_year_has() {
    // Arrange
    let mut exists = [[false; 32]; 13];
    for year in 2000..2400 {
        for month in 1..=12 {
            for day in 1..=month_length(year, month) {
                exists[month as usize][day as usize] = true;
            }
        }
    }

    for months in 1_u32..1 << 12 {
        let chosen: Vec<_> = (1..=12)
            .filter(|month| months & (1 << (month - 1)) != 0)
            .collect();
        let list: Vec<_> = chosen.iter().map(u32::to_string).collect();
        let list = list.join(",");
        for day in [1_u32, 28, 29, 30, 31] {
            // Act
            let accepted = CronSchedule::parse(&format!("0 0 {day} {list} *")).is_ok();
            let accepted_on_weekday = CronSchedule::parse(&format!("0 0 {day} {list} 3")).is_ok();

            // Assert
            let expected = chosen
                .iter()
                .any(|month| exists[*month as usize][day as usize]);
            assert_eq!(accepted, expected, "day {day} of months {list}");
            assert!(accepted_on_weekday, "every month has a Wednesday");
        }
    }
}
