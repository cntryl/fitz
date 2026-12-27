//! UTC timestamps for admin responses and persisted calendar values.

use std::fmt::Write;
use time::format_description::well_known::Rfc3339;
use time::macros::utc_datetime;
use time::{OffsetDateTime, UtcDateTime};

// Keep the calendar range accepted by existing stored timestamps.
const MIN_TIMESTAMP: UtcDateTime = utc_datetime!(-262143-01-01 00:00:00);
pub const MAX_TIMESTAMP: UtcDateTime = utc_datetime!(+262142-12-31 23:59:59.999999999);

#[must_use]
pub fn from_epoch_ms(millis: i64) -> Option<UtcDateTime> {
    let instant = UtcDateTime::from_unix_timestamp_nanos(i128::from(millis) * 1_000_000).ok()?;
    (MIN_TIMESTAMP..=MAX_TIMESTAMP)
        .contains(&instant)
        .then_some(instant)
}

#[must_use]
pub fn epoch_ms(value: UtcDateTime) -> i64 {
    value.unix_timestamp() * 1_000 + i64::from(value.millisecond())
}

#[must_use]
pub fn parse_rfc3339(value: &str) -> Option<UtcDateTime> {
    OffsetDateTime::parse(value, &Rfc3339)
        .ok()?
        .checked_to_utc()
}

/// Admin timestamps use an explicit UTC offset. RPC timestamps use `Z`.
#[must_use]
pub fn rfc3339(value: UtcDateTime) -> String {
    format_utc(value, "+00:00")
}

#[must_use]
pub fn rfc3339_z(value: UtcDateTime) -> String {
    format_utc(value, "Z")
}

fn format_utc(value: UtcDateTime, suffix: &str) -> String {
    let mut text = format!(
        "{}T{:02}:{:02}:{:02}",
        value.date(),
        value.hour(),
        value.minute(),
        value.second()
    );
    // Preserve the existing whole-second, millisecond, microsecond and nanosecond widths.
    let nanos = value.nanosecond();
    if nanos != 0 {
        let (fraction, width) = if nanos.is_multiple_of(1_000_000) {
            (nanos / 1_000_000, 3)
        } else if nanos.is_multiple_of(1_000) {
            (nanos / 1_000, 6)
        } else {
            (nanos, 9)
        };
        write!(text, ".{fraction:0width$}").expect("writing to a string cannot fail");
    }
    text.push_str(suffix);
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::utc_datetime;

    #[test]
    fn should_preserve_admin_timestamp_encoding_at_each_supported_precision() {
        // Arrange
        let cases = [
            (
                utc_datetime!(2026-01-02 03:04:05),
                "2026-01-02T03:04:05+00:00",
            ),
            (
                utc_datetime!(2026-01-02 03:04:05.100),
                "2026-01-02T03:04:05.100+00:00",
            ),
            (
                utc_datetime!(2026-01-02 03:04:05.000120),
                "2026-01-02T03:04:05.000120+00:00",
            ),
            (
                utc_datetime!(2026-01-02 03:04:05.000000001),
                "2026-01-02T03:04:05.000000001+00:00",
            ),
        ];

        // Act
        let rendered = cases.map(|(instant, _)| rfc3339(instant));

        // Assert
        assert_eq!(rendered, cases.map(|(_, expected)| expected));
    }

    #[test]
    fn should_normalize_an_offset_for_rpc_timestamps() {
        // Arrange
        let received = "2026-01-02T01:15:00.250+02:30";

        // Act
        let rendered = parse_rfc3339(received).map(rfc3339_z);

        // Assert
        assert_eq!(rendered.as_deref(), Some("2026-01-01T22:45:00.250Z"));
    }

    #[test]
    fn should_round_down_submillisecond_timestamps_before_the_epoch() {
        // Arrange
        let instant = utc_datetime!(1969-12-31 23:59:59.999999999);

        // Act
        let millis = epoch_ms(instant);

        // Assert
        assert_eq!(millis, -1);
    }
}
