//! Validated cron expressions and deterministic next-occurrence calculation.

use fitz_core::runtime::utc::{epoch_ms, from_epoch_ms, MAX_TIMESTAMP};
use time::{Date, UtcDateTime};

const MS_PER_MINUTE: u64 = 60_000;
/// Days in each month, with February in a leap year.
const LONGEST_MONTHS: [u32; 12] = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

/// A validated cron expression whose compiled matchers stay consistent with its fields.
///
/// Change an expression by parsing a new value. Direct field mutation is forbidden:
///
/// ```compile_fail,E0616
/// use fitz_schedule::domain::protocol::{CronField, CronSchedule};
/// let mut schedule = CronSchedule::parse("0 0 * * *").unwrap();
/// schedule.day_of_week = CronField::Single(1);
/// ```
///
/// The other compiled fields have the same construction boundary:
///
/// ```compile_fail,E0616
/// use fitz_schedule::domain::protocol::{CronField, CronSchedule};
/// let mut schedule = CronSchedule::parse("0 0 * * *").unwrap();
/// schedule.minute = CronField::Single(30);
/// ```
///
/// ```compile_fail,E0616
/// use fitz_schedule::domain::protocol::{CronField, CronSchedule};
/// let mut schedule = CronSchedule::parse("0 0 * * *").unwrap();
/// schedule.hour = CronField::Single(12);
/// ```
///
/// ```compile_fail,E0616
/// use fitz_schedule::domain::protocol::{CronField, CronSchedule};
/// let mut schedule = CronSchedule::parse("0 0 * * *").unwrap();
/// schedule.day_of_month = CronField::Single(15);
/// ```
///
/// ```compile_fail,E0616
/// use fitz_schedule::domain::protocol::{CronField, CronSchedule};
/// let mut schedule = CronSchedule::parse("0 0 * * *").unwrap();
/// schedule.month = CronField::Single(6);
/// ```
#[derive(Debug, Clone)]
pub struct CronSchedule {
    minute: CronField,
    hour: CronField,
    day_of_month: CronField,
    month: CronField,
    day_of_week: CronField,
    minutes: ValueSet,
    hours: ValueSet,
    days: ValueSet,
    months: ValueSet,
    weekdays: ValueSet,
}

/// Represents a single field in a cron expression (e.g., hour, minute)
#[derive(Debug, Clone)]
pub enum CronField {
    Any,
    Single(u32),
    Range(u32, u32),
    List(Vec<u32>),
    Step(Box<CronField>, u32),
}

impl CronField {
    fn is_any(&self) -> bool {
        matches!(self, CronField::Any)
    }
}

/// The values a field matches, one bit each. A parsed field is never empty.
#[derive(Debug, Clone, Copy)]
struct ValueSet(u64);

impl ValueSet {
    fn of(field: &CronField, min: u32, max: u32) -> Self {
        match field {
            CronField::Single(value) => Self(1 << value),
            CronField::Range(start, end) => Self((u64::MAX >> (63 - (end - start))) << start),
            _ => Self(
                (min..=max)
                    .filter(|value| matches_field(field, *value))
                    .fold(0, |bits, value| bits | (1 << value)),
            ),
        }
    }

    fn contains(self, value: u32) -> bool {
        self.0 & (1 << value) != 0
    }

    fn first(self) -> u32 {
        self.0.trailing_zeros()
    }

    fn at_or_after(self, value: u32) -> Option<u32> {
        let rest = self.0 >> value;
        (rest != 0).then(|| value + rest.trailing_zeros())
    }
}

impl CronSchedule {
    /// The validated minute field.
    #[must_use]
    pub const fn minute(&self) -> &CronField {
        &self.minute
    }

    /// The validated hour field.
    #[must_use]
    pub const fn hour(&self) -> &CronField {
        &self.hour
    }

    /// The validated day-of-month field.
    #[must_use]
    pub const fn day_of_month(&self) -> &CronField {
        &self.day_of_month
    }

    /// The validated month field.
    #[must_use]
    pub const fn month(&self) -> &CronField {
        &self.month
    }

    /// The validated day-of-week field.
    #[must_use]
    pub const fn day_of_week(&self) -> &CronField {
        &self.day_of_week
    }

    /// Parse a 5-field cron expression (minute hour day month `day_of_week`).
    ///
    /// # Errors
    ///
    /// Returns an error when the expression does not contain exactly five
    /// fields or any field is invalid for its allowed range.
    pub fn parse(expr: &str) -> Result<Self, String> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            return Err("Cron expression must have exactly 5 fields".to_string());
        }

        let minute = parse_cron_field(fields[0], 0, 59)?;
        let hour = parse_cron_field(fields[1], 0, 23)?;
        let day_of_month = parse_cron_field(fields[2], 1, 31)?;
        let month = parse_cron_field(fields[3], 1, 12)?;
        let day_of_week = parse_cron_field(fields[4], 0, 6)?;

        let schedule = CronSchedule {
            minutes: ValueSet::of(&minute, 0, 59),
            hours: ValueSet::of(&hour, 0, 23),
            days: ValueSet::of(&day_of_month, 1, 31),
            months: ValueSet::of(&month, 1, 12),
            weekdays: ValueSet::of(&day_of_week, 0, 6),
            minute,
            hour,
            day_of_month,
            month,
            day_of_week,
        };
        if !schedule.is_satisfiable() {
            return Err("Cron expression has no possible fire time".to_string());
        }
        Ok(schedule)
    }

    /// The first matching UTC minute after `after_epoch_ms`, in epoch
    /// milliseconds. Always a whole minute, so a caller that needs `Instant`s
    /// must not store the result of converting one back.
    ///
    /// # Errors
    ///
    /// Returns an error if no occurrence is left in the supported calendar.
    pub fn next_fire_ms(&self, after_epoch_ms: u64) -> Result<u64, String> {
        self.next_minute_after(after_epoch_ms)
            .and_then(|fire| u64::try_from(epoch_ms(fire)).ok())
            .ok_or_else(|| "Cron schedule has no next fire time in the calendar".to_string())
    }

    fn next_minute_after(&self, after_epoch_ms: u64) -> Option<UtcDateTime> {
        let next_minute_ms = (after_epoch_ms / MS_PER_MINUTE + 1).checked_mul(MS_PER_MINUTE)?;
        let start = from_epoch_ms(i64::try_from(next_minute_ms).ok()?)?;
        let today = start.date();

        let rest_of_today = self
            .matches_date(today)
            .then(|| self.time_at_or_after(u32::from(start.hour()), u32::from(start.minute())))
            .flatten();
        let (date, (hour, minute)) = match rest_of_today {
            Some(time) => (today, time),
            None => (
                self.next_matching_date(today)?,
                (self.hours.first(), self.minutes.first()),
            ),
        };
        let fire = date
            .with_hms(u8::try_from(hour).ok()?, u8::try_from(minute).ok()?, 0)
            .ok()?
            .as_utc();
        (fire <= MAX_TIMESTAMP).then_some(fire)
    }

    fn time_at_or_after(&self, hour: u32, minute: u32) -> Option<(u32, u32)> {
        if self.hours.contains(hour) {
            if let Some(minute) = self.minutes.at_or_after(minute) {
                return Some((hour, minute));
            }
        }
        let hour = self.hours.at_or_after(hour + 1)?;
        Some((hour, self.minutes.first()))
    }

    fn next_matching_date(&self, after: Date) -> Option<Date> {
        let mut date = after.next_day()?;
        while !self.matches_date(date) {
            date = if self.months.contains(u32::from(u8::from(date.month()))) {
                date.next_day()?
            } else {
                date.replace_day(date.month().length(date.year()))
                    .ok()?
                    .next_day()?
            };
        }
        Some(date)
    }

    fn matches_date(&self, date: Date) -> bool {
        let day = self.days.contains(u32::from(date.day()));
        let weekday = self
            .weekdays
            .contains(u32::from(date.weekday().number_days_from_sunday()));
        let matches_day = if self.day_of_month.is_any() || self.day_of_week.is_any() {
            // `*` contains every value, so only the other field decides.
            day && weekday
        } else {
            day || weekday
        };
        matches_day && self.months.contains(u32::from(u8::from(date.month())))
    }

    /// Whether any date can match. Every month contains each weekday, so only
    /// a day of month on its own can be impossible, by being too late for all
    /// of the chosen months.
    fn is_satisfiable(&self) -> bool {
        self.day_of_month.is_any()
            || !self.day_of_week.is_any()
            || (1..=12)
                .zip(LONGEST_MONTHS)
                .any(|(month, longest)| self.months.contains(month) && self.days.first() <= longest)
    }
}

/// Check if a value matches a cron field
fn matches_field(field: &CronField, value: u32) -> bool {
    match field {
        CronField::Any => true,
        CronField::Single(n) => value == *n,
        CronField::Range(start, end) => value >= *start && value <= *end,
        CronField::List(values) => values.contains(&value),
        CronField::Step(base, step) => {
            if matches_field(base, value) {
                // Check if value is on a step boundary
                match base.as_ref() {
                    CronField::Any => value.is_multiple_of(*step),
                    CronField::Range(start, _) => {
                        (value >= *start) && value.saturating_sub(*start).is_multiple_of(*step)
                    }
                    _ => true,
                }
            } else {
                false
            }
        }
    }
}

fn parse_cron_field(field: &str, min: u32, max: u32) -> Result<CronField, String> {
    if field == "*" {
        return Ok(CronField::Any);
    }

    if field.contains(',') {
        let mut values = ValueSet(0);
        for component in field.split(',') {
            if component.is_empty() || component == "*" {
                return Err(format!("Invalid cron list: {field}"));
            }
            let parsed = parse_cron_component(component, min, max)?;
            values.0 |= ValueSet::of(&parsed, min, max).0;
        }
        let values = (min..=max).filter(|value| values.contains(*value));
        return Ok(CronField::List(values.collect()));
    }

    parse_cron_component(field, min, max)
}

fn parse_cron_component(component: &str, min: u32, max: u32) -> Result<CronField, String> {
    if let Some((base, step_text)) = component.split_once('/') {
        if base.is_empty() || step_text.is_empty() || step_text.contains('/') {
            return Err("Invalid step format".to_string());
        }
        let step = step_text
            .parse::<u32>()
            .map_err(|_| "Invalid step format".to_string())?;
        if step == 0 {
            return Err("Cron step must be greater than zero".to_string());
        }
        let base = if base == "*" {
            CronField::Range(min, max)
        } else if base.contains('-') {
            parse_cron_range(base, min, max)?
        } else {
            return Err("Cron steps require a wildcard or range base".to_string());
        };
        return Ok(CronField::Step(Box::new(base), step));
    }

    if component.contains('-') {
        return parse_cron_range(component, min, max);
    }

    let value = component
        .parse::<u32>()
        .map_err(|_| format!("Unparseable cron field: {component}"))?;
    if !(min..=max).contains(&value) {
        return Err(format!("Value {value} out of range [{min}, {max}]"));
    }
    Ok(CronField::Single(value))
}

fn parse_cron_range(range: &str, min: u32, max: u32) -> Result<CronField, String> {
    let Some((start, end)) = range.split_once('-') else {
        return Err("Invalid range format".to_string());
    };
    if start.is_empty() || end.is_empty() || end.contains('-') {
        return Err("Invalid range format".to_string());
    }
    let start = start
        .parse::<u32>()
        .map_err(|_| "Invalid range format".to_string())?;
    let end = end
        .parse::<u32>()
        .map_err(|_| "Invalid range format".to_string())?;
    if start > end || start < min || end > max {
        return Err(format!(
            "Cron range {start}-{end} is outside [{min}, {max}]"
        ));
    }
    Ok(CronField::Range(start, end))
}

#[cfg(test)]
#[path = "cron_tests.rs"]
mod tests;
