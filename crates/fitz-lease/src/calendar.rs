//! Calendar time for responses that have to show it.
//!
//! Leases run on the monotonic clock alone. Only what a person or client reads
//! is a date, worked out as it is written, so a wall-clock change can never
//! affect a lease.

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use parking_lot::Mutex;
use std::time::Instant;

/// 9999-12-31T23:59:59Z, the last second RFC 3339 can express.
const LAST_SECOND: i64 = 253_402_300_799;
/// How far the wall clock may move from the anchor before dates follow it.
const MAX_DRIFT: TimeDelta = TimeDelta::seconds(1);

/// A moment on both clocks. Every date is worked out from it, so an instant
/// keeps the same date from one response to the next.
#[derive(Clone, Copy)]
struct Anchor {
    instant: Instant,
    utc: DateTime<Utc>,
}

static ANCHOR: Mutex<Option<Anchor>> = Mutex::new(None);

impl Anchor {
    /// Replaces the anchor only once the wall clock has been corrected.
    fn follow(self, current: Self) -> Self {
        let elapsed = TimeDelta::from_std(current.instant.saturating_duration_since(self.instant));
        let drift = elapsed.map(|elapsed| (current.utc - self.utc - elapsed).abs());
        if drift.is_ok_and(|drift| drift <= MAX_DRIFT) {
            self
        } else {
            current
        }
    }
}

/// Dates for one response, which share one reading of the time.
pub(crate) struct Calendar {
    pub(crate) now: Instant,
    anchor: Anchor,
}

impl Calendar {
    pub(crate) fn read() -> Self {
        let current = Anchor {
            instant: Instant::now(),
            utc: Utc::now(),
        };
        let mut shared = ANCHOR.lock();
        let anchor = shared.map_or(current, |anchor| anchor.follow(current));
        *shared = Some(anchor);
        Self {
            now: current.instant,
            anchor,
        }
    }

    /// The date of `instant`. One past the calendar's end is its last second.
    pub(crate) fn rfc3339(&self, instant: Instant) -> String {
        let last = DateTime::from_timestamp(LAST_SECOND, 0).expect("last RFC 3339 second");
        let Anchor { instant: from, utc } = self.anchor;
        let date = if instant < from {
            TimeDelta::from_std(from - instant)
                .ok()
                .and_then(|before| utc.checked_sub_signed(before))
                .unwrap_or(DateTime::UNIX_EPOCH)
        } else {
            TimeDelta::from_std(instant - from)
                .ok()
                .and_then(|after| utc.checked_add_signed(after))
                .map_or(last, |date| date.min(last))
        };
        date.to_rfc3339_opts(SecondsFormat::Millis, false)
    }

    /// The instant an RFC 3339 date stands for. Only fixtures start from dates.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn instant(&self, date: &str) -> Instant {
        let date = DateTime::parse_from_rfc3339(date).expect("RFC 3339 date");
        let remaining = date.signed_duration_since(self.anchor.utc);
        let distance = remaining.abs().to_std().expect("absolute duration");
        if remaining < TimeDelta::zero() {
            self.anchor.instant.checked_sub(distance)
        } else {
            self.anchor.instant.checked_add(distance)
        }
        .expect("date within the monotonic clock's range")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn noon() -> Calendar {
        let now = Instant::now();
        let utc = DateTime::from_timestamp(1_767_268_800, 0).expect("2026-01-01T12:00:00Z");
        Calendar {
            now,
            anchor: Anchor { instant: now, utc },
        }
    }

    #[test]
    fn should_date_instants_by_their_distance_from_now() {
        // Arrange
        let calendar = noon();
        let minute = Duration::from_secs(60);
        let past = calendar.now.checked_sub(minute).expect("past instant");

        // Act
        let dates = [past, calendar.now, calendar.now + minute].map(|at| calendar.rfc3339(at));

        // Assert
        assert_eq!(
            dates,
            [
                "2026-01-01T11:59:00.000+00:00",
                "2026-01-01T12:00:00.000+00:00",
                "2026-01-01T12:01:00.000+00:00",
            ]
        );
    }

    #[test]
    fn should_show_the_last_second_when_instant_is_past_the_calendar() {
        // Arrange
        let calendar = noon();
        let beyond = [1_000_000_000_000, 10_000_000_000_000_000].map(Duration::from_secs);

        // Act
        let dates = beyond.map(|remaining| calendar.rfc3339(calendar.now + remaining));

        // Assert
        assert_eq!(dates, ["9999-12-31T23:59:59.000+00:00"; 2]);
    }

    #[test]
    fn should_keep_dates_still_until_the_wall_clock_is_corrected() {
        // Arrange
        let start = noon().anchor;
        let hour = Duration::from_secs(3600);
        let reading = |wall_clock_moved: TimeDelta| Anchor {
            instant: start.instant + hour,
            utc: start.utc + TimeDelta::hours(1) + wall_clock_moved,
        };

        // Act
        let dates = [
            TimeDelta::milliseconds(3),
            TimeDelta::milliseconds(-3),
            TimeDelta::minutes(5),
            TimeDelta::minutes(-5),
        ]
        .map(|moved| {
            let calendar = Calendar {
                now: start.instant + hour,
                anchor: start.follow(reading(moved)),
            };
            calendar.rfc3339(start.instant)
        });

        // Assert
        assert_eq!(
            dates,
            [
                "2026-01-01T12:00:00.000+00:00",
                "2026-01-01T12:00:00.000+00:00",
                "2026-01-01T12:05:00.000+00:00",
                "2026-01-01T11:55:00.000+00:00",
            ]
        );
    }
}
