use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

fn saturating_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

#[allow(clippy::cast_precision_loss)]
fn usize_to_f64(value: usize) -> f64 {
    value as f64
}

fn histogram_tail_ratio(slow_tail_count: usize, total: usize) -> f64 {
    if total == 0 {
        0.0
    } else {
        usize_to_f64(slow_tail_count) / usize_to_f64(total)
    }
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
pub struct ScheduleLatencyBuckets {
    pub under_1ms: usize,
    pub under_5ms: usize,
    pub under_10ms: usize,
    pub under_50ms: usize,
    pub under_100ms: usize,
    pub under_500ms: usize,
    pub under_1s: usize,
    pub under_5s: usize,
    pub over_5s: usize,
}

impl ScheduleLatencyBuckets {
    #[must_use]
    pub fn from_histogram(buckets: [u64; 9]) -> Self {
        Self {
            under_1ms: saturating_usize(buckets[0]),
            under_5ms: saturating_usize(buckets[1]),
            under_10ms: saturating_usize(buckets[2]),
            under_50ms: saturating_usize(buckets[3]),
            under_100ms: saturating_usize(buckets[4]),
            under_500ms: saturating_usize(buckets[5]),
            under_1s: saturating_usize(buckets[6]),
            under_5s: saturating_usize(buckets[7]),
            over_5s: saturating_usize(buckets[8]),
        }
    }

    #[must_use]
    pub fn total(&self) -> usize {
        self.under_1ms
            + self.under_5ms
            + self.under_10ms
            + self.under_50ms
            + self.under_100ms
            + self.under_500ms
            + self.under_1s
            + self.under_5s
            + self.over_5s
    }

    #[must_use]
    pub fn slow_tail_count(&self) -> usize {
        self.under_500ms + self.under_1s + self.under_5s + self.over_5s
    }

    #[must_use]
    pub fn slow_tail_ratio(&self) -> f64 {
        histogram_tail_ratio(self.slow_tail_count(), self.total())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleInfo {
    pub route_family: u64,
    pub realm: String,
    pub area: String,
    pub resource: String,
    pub operation: String,
    pub cron: String,
    pub delivery_mode: crate::domain::ScheduleDeliveryMode,
    pub next_run: String,
    pub last_run: Option<String>,
    pub executions_total: u64,
    pub enabled: bool,
}

/// Route family, realm, area, resource and operation of a schedule.
pub type ScheduleIdentity = (u64, String, String, String, String);

/// One schedule in the read model, stored under its [`ScheduleIdentity`].
///
/// Every fire rewrites a row, and few rows are ever read, so a row holds times
/// and [`ScheduleRow::info`] formats them for a reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRow {
    pub cron: Arc<str>,
    pub delivery_mode: crate::domain::ScheduleDeliveryMode,
    pub next_run: DateTime<Utc>,
    pub last_run: Option<DateTime<Utc>>,
    pub executions_total: u64,
    pub enabled: bool,
}

impl ScheduleRow {
    #[must_use]
    pub fn info(&self, identity: &ScheduleIdentity) -> ScheduleInfo {
        let (route_family, realm, area, resource, operation) = identity.clone();
        ScheduleInfo {
            route_family,
            realm,
            area,
            resource,
            operation,
            cron: self.cron.to_string(),
            delivery_mode: self.delivery_mode,
            next_run: self.next_run.to_rfc3339(),
            last_run: self.last_run.map(|last_run| last_run.to_rfc3339()),
            executions_total: self.executions_total,
            enabled: self.enabled,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulePendingClaimInfo {
    pub route_family: u64,
    pub route: String,
    pub delivery_mode: crate::domain::ScheduleDeliveryMode,
    pub fire_ms: u64,
    pub claimed_at_ms: u64,
}

impl ScheduleInfo {
    /// The stored form of this schedule. A date that is not RFC 3339 becomes the
    /// UNIX epoch.
    pub(super) fn into_row(self) -> (ScheduleIdentity, ScheduleRow) {
        let time = |text: &str| {
            DateTime::parse_from_rfc3339(text).map_or(DateTime::UNIX_EPOCH, |time| time.to_utc())
        };
        let row = ScheduleRow {
            cron: self.cron.into(),
            delivery_mode: self.delivery_mode,
            next_run: time(&self.next_run),
            last_run: self.last_run.as_deref().map(time),
            executions_total: self.executions_total,
            enabled: self.enabled,
        };
        let identity = (
            self.route_family,
            self.realm,
            self.area,
            self.resource,
            self.operation,
        );
        (identity, row)
    }

    #[must_use]
    pub fn enabled_snapshot(
        route_family: u64,
        realm: String,
        area: String,
        resource: String,
        operation: String,
        cron: String,
        next_run: &str,
    ) -> Self {
        Self {
            route_family,
            realm,
            area,
            resource,
            operation,
            cron,
            delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
            next_run: next_run.to_string(),
            last_run: None,
            executions_total: 0,
            enabled: true,
        }
    }
}

/// What one Schedule route family last published about its live state.
#[derive(Debug, Clone, Copy, Default)]
pub struct ScheduleFamilyCounts {
    pub subscriptions: usize,
    pub executions_per_minute: f64,
    pub pending_ack_retries: usize,
    /// `None` until the family has loaded its stored claims.
    pub oldest_pending_claim_age_seconds: Option<u64>,
    pub notify_failures: u64,
    pub ack_failures: u64,
    pub overdue_normalizations: u64,
}
