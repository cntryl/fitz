use fitz_core::observability::metrics::{DomainMetricSet, MetricsCollector};
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::Instant;

pub const METRIC_REQUESTS_TOTAL: &str = "fitz_stream_requests_total";
pub const METRIC_SUCCESS_TOTAL: &str = "fitz_stream_success_total";
pub const METRIC_FAILURE_TOTAL: &str = "fitz_stream_failure_total";
pub const METRIC_LATENCY_MS: &str = "fitz_stream_latency_ms";
pub const METRIC_ACTIVE_GAUGE: &str = "fitz_stream_active_gauge";
pub const METRIC_SUBSCRIPTIONS_GAUGE: &str = "fitz_stream_subscriptions_gauge";
pub const METRIC_APPEND_SESSIONS_GAUGE: &str = "fitz_stream_append_sessions_active";
pub const METRIC_RESPONSE_DROPS_TOTAL: &str = "fitz_stream_response_drops_total";
pub const METRIC_NOTIFY_DROPS_TOTAL: &str = "fitz_stream_notify_drops_total";
/// Incremented once per route family whose handler panics and fails closed.
/// Non-fatal and scoped to that family only (see
/// `FamilyActorPoolRuntime::is_family_running`) — this is the only
/// operator-visible signal for a permanently degraded realm, since a
/// per-family failure deliberately does not flip domain-wide health/liveness.
pub const METRIC_FAMILY_FAILED_CLOSED_TOTAL: &str = "fitz_stream_family_failed_closed_total";
/// Commits that could not reach a coordinator because every slot at the cap
/// was busy; they are re-queued and serviced once a coordinator goes idle.
pub const METRIC_WATERMARK_COORDINATION_DEFERRALS_TOTAL: &str =
    "fitz_stream_watermark_coordination_deferrals_total";
pub const METRIC_WATERMARK_COORDINATION_DROPS_TOTAL: &str =
    "fitz_stream_watermark_coordination_drops_total";
pub const METRIC_MAINTENANCE_ATTEMPTS_TOTAL: &str = "fitz_stream_maintenance_attempts_total";
pub const METRIC_MAINTENANCE_FAILURES_TOTAL: &str = "fitz_stream_maintenance_failures_total";
pub const METRIC_MAINTENANCE_RETRIES_TOTAL: &str = "fitz_stream_maintenance_retries_total";
pub const METRIC_MAINTENANCE_BUCKETS_COMPACTED_TOTAL: &str =
    "fitz_stream_maintenance_buckets_compacted_total";
pub const METRIC_ADMIN_PROJECTION_FAILURES_TOTAL: &str =
    "fitz_stream_admin_projection_failures_total";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRealmWatermarkMetric {
    pub family: u64,
    pub realm: String,
    pub watermark: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamAreaWatermarkMetric {
    pub family: u64,
    pub realm: String,
    pub area: String,
    pub watermark: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamDurableMetricsSnapshot {
    pub events_total: usize,
    pub events_by_family: BTreeMap<u64, usize>,
    pub realm_watermarks: Vec<StreamRealmWatermarkMetric>,
    pub area_watermarks: Vec<StreamAreaWatermarkMetric>,
    pub truncated: bool,
}

impl StreamDurableMetricsSnapshot {
    #[must_use]
    pub fn family_events_total(&self, family: u64) -> usize {
        self.events_by_family
            .get(&family)
            .copied()
            .unwrap_or_default()
    }

    #[must_use]
    pub fn watermark_lag_buckets(&self) -> crate::control::admin::StreamLagBuckets {
        self.lag_buckets(|_| true)
    }

    /// How far one family trails the fastest family, over its own areas.
    #[must_use]
    pub fn family_watermark_lag_buckets(
        &self,
        family: u64,
    ) -> crate::control::admin::StreamLagBuckets {
        self.lag_buckets(|candidate| candidate == family)
    }

    fn lag_buckets(
        &self,
        include: impl Fn(u64) -> bool,
    ) -> crate::control::admin::StreamLagBuckets {
        let mut watermarks_by_area: BTreeMap<(&str, &str), Vec<(u64, u64)>> = BTreeMap::new();
        for metric in &self.area_watermarks {
            watermarks_by_area
                .entry((&metric.realm, &metric.area))
                .or_default()
                .push((metric.family, metric.watermark));
        }

        watermarks_by_area.values().fold(
            crate::control::admin::StreamLagBuckets::default(),
            |mut buckets, watermarks| {
                let max_watermark = watermarks.iter().map(|(_, end)| *end).max().unwrap_or(0);
                for (_, watermark) in watermarks.iter().filter(|(family, _)| include(*family)) {
                    buckets.record_lag_events(max_watermark.saturating_sub(*watermark));
                }
                buckets
            },
        )
    }
}

#[derive(Default)]
pub(crate) struct StreamDurableMetrics {
    events_by_family: RwLock<BTreeMap<u64, u64>>,
    watermark_generation: std::sync::atomic::AtomicU64,
    realm_watermarks: RwLock<BTreeMap<(u64, String), u64>>,
    area_watermarks: RwLock<BTreeMap<(u64, String, String), u64>>,
}

impl StreamDurableMetrics {
    pub(crate) fn observe_snapshot(
        &self,
        realm_details: &[crate::control::admin::StreamRealmWatermarkDetail],
        area_details: &[crate::control::admin::StreamAreaWatermarkDetail],
    ) {
        let mut realm_watermarks = self.realm_watermarks.write();
        for detail in realm_details {
            for watermark in &detail.family_watermarks {
                realm_watermarks
                    .entry((watermark.family, detail.realm.clone()))
                    .and_modify(|current| *current = (*current).max(watermark.watermark))
                    .or_insert(watermark.watermark);
            }
        }
        drop(realm_watermarks);

        let mut area_watermarks = self.area_watermarks.write();
        for detail in area_details {
            for watermark in &detail.family_watermarks {
                area_watermarks
                    .entry((watermark.family, detail.realm.clone(), detail.area.clone()))
                    .and_modify(|current| *current = (*current).max(watermark.watermark))
                    .or_insert(watermark.watermark);
            }
        }
    }

    pub(crate) fn set_events_total(&self, family: u64, events: u64) {
        self.events_by_family.write().insert(family, events);
    }

    pub(crate) fn set_realm_watermark(&self, family: u64, realm: &str, watermark: u64) {
        let previous = self
            .realm_watermarks
            .write()
            .insert((family, realm.to_string()), watermark);
        if previous != Some(watermark) {
            self.watermark_generation.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn set_area_watermark(&self, family: u64, realm: &str, area: &str, watermark: u64) {
        let previous = self
            .area_watermarks
            .write()
            .insert((family, realm.to_string(), area.to_string()), watermark);
        if previous != Some(watermark) {
            self.watermark_generation.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn watermark_generation(&self) -> u64 {
        self.watermark_generation.load(Ordering::Acquire)
    }

    pub(crate) fn forget_drop_watermarks(&self, scope: &super::StreamDropScope) {
        let family = scope.route_family.as_u64();
        let mut realms = self.realm_watermarks.write();
        let realm_count = realms.len();
        realms.retain(|(id, realm), _| *id != family || !scope.resets_realm(realm));
        let realm_changed = realms.len() != realm_count;
        drop(realms);
        let mut areas = self.area_watermarks.write();
        let area_count = areas.len();
        areas.retain(|(id, realm, area), _| *id != family || !scope.resets_area(realm, area));
        if realm_changed || areas.len() != area_count {
            self.watermark_generation.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn family_watermarks(
        &self,
        family: u64,
    ) -> (
        Vec<StreamRealmWatermarkMetric>,
        Vec<StreamAreaWatermarkMetric>,
    ) {
        let realms = self
            .realm_watermarks
            .read()
            .iter()
            .filter(|((id, _), _)| *id == family)
            .map(|((id, realm), watermark)| StreamRealmWatermarkMetric {
                family: *id,
                realm: realm.clone(),
                watermark: *watermark,
            })
            .collect();
        let areas = self
            .area_watermarks
            .read()
            .iter()
            .filter(|((id, _, _), _)| *id == family)
            .map(|((id, realm, area), watermark)| StreamAreaWatermarkMetric {
                family: *id,
                realm: realm.clone(),
                area: area.clone(),
                watermark: *watermark,
            })
            .collect();
        (realms, areas)
    }

    pub(crate) fn replace_family_watermarks(
        &self,
        family: u64,
        realm_values: Vec<StreamRealmWatermarkMetric>,
        area_values: Vec<StreamAreaWatermarkMetric>,
    ) {
        let mut realms = self.realm_watermarks.write();
        realms.retain(|(id, _), _| *id != family);
        realms.extend(
            realm_values
                .into_iter()
                .map(|value| ((family, value.realm), value.watermark)),
        );
        drop(realms);
        let mut areas = self.area_watermarks.write();
        areas.retain(|(id, _, _), _| *id != family);
        areas.extend(
            area_values
                .into_iter()
                .map(|value| ((family, value.realm, value.area), value.watermark)),
        );
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> StreamDurableMetricsSnapshot {
        self.snapshot_bounded(usize::MAX)
    }

    pub(crate) fn snapshot_bounded(&self, limit: usize) -> StreamDurableMetricsSnapshot {
        let realm_watermarks = self.realm_watermarks.read();
        let realm_truncated = realm_watermarks.len() > limit;
        let realm_watermarks = realm_watermarks
            .iter()
            .take(limit)
            .map(|((family, realm), watermark)| StreamRealmWatermarkMetric {
                family: *family,
                realm: realm.clone(),
                watermark: *watermark,
            })
            .collect();
        let area_watermarks = self.area_watermarks.read();
        let area_truncated = area_watermarks.len() > limit;
        let area_watermarks = area_watermarks
            .iter()
            .take(limit)
            .map(
                |((family, realm, area), watermark)| StreamAreaWatermarkMetric {
                    family: *family,
                    realm: realm.clone(),
                    area: area.clone(),
                    watermark: *watermark,
                },
            )
            .collect();
        let events_by_family: BTreeMap<u64, usize> = self
            .events_by_family
            .read()
            .iter()
            .map(|(family, events)| (*family, usize::try_from(*events).unwrap_or(usize::MAX)))
            .collect();
        StreamDurableMetricsSnapshot {
            events_total: events_by_family
                .values()
                .fold(0, |total, events| total.saturating_add(*events)),
            events_by_family,
            realm_watermarks,
            area_watermarks,
            truncated: realm_truncated || area_truncated,
        }
    }
}

#[derive(Clone)]
pub struct StreamMetrics {
    metrics: DomainMetricSet,
}

impl StreamMetrics {
    #[must_use]
    pub fn new(collector: MetricsCollector) -> Self {
        Self {
            metrics: DomainMetricSet::new(
                collector,
                METRIC_REQUESTS_TOTAL,
                METRIC_SUCCESS_TOTAL,
                METRIC_FAILURE_TOTAL,
                METRIC_LATENCY_MS,
            ),
        }
    }

    #[must_use]
    pub fn record_request_start(&self) -> Instant {
        self.metrics.record_request_start()
    }

    pub fn record_success(&self, started_at: Instant) {
        self.metrics.record_success(started_at);
    }

    pub fn record_failure(&self, started_at: Instant) {
        self.metrics.record_failure(started_at);
    }

    pub fn counter_inc(&self, name: &str) {
        self.metrics.counter_inc(name);
    }

    pub fn counter_add(&self, name: &str, amount: u64) {
        self.metrics.counter_add(name, amount);
    }

    pub fn record_response_drop(&self) {
        self.metrics.counter_inc(METRIC_RESPONSE_DROPS_TOTAL);
    }

    pub fn set_stream_count(&self, count: usize) {
        self.metrics.gauge_set(METRIC_ACTIVE_GAUGE, count as u64);
    }

    pub fn set_subscription_count(&self, count: usize) {
        self.metrics
            .gauge_set(METRIC_SUBSCRIPTIONS_GAUGE, count as u64);
    }

    pub fn set_append_session_count(&self, count: usize) {
        self.metrics
            .gauge_set(METRIC_APPEND_SESSIONS_GAUGE, count as u64);
    }
}

/// Live Stream gauges published by the domain, read together so
/// admin rendering never depends on the domain's metric key names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLiveGauges {
    pub active: u64,
    pub append_sessions_active: u64,
    pub subscriptions_active: u64,
}

impl StreamLiveGauges {
    #[must_use]
    pub fn read(metrics: &MetricsCollector) -> Self {
        Self {
            active: metrics.gauge_get(METRIC_ACTIVE_GAUGE),
            append_sessions_active: metrics.gauge_get(METRIC_APPEND_SESSIONS_GAUGE),
            subscriptions_active: metrics.gauge_get(METRIC_SUBSCRIPTIONS_GAUGE),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_snapshot_live_gauges_from_collector() {
        // Arrange
        let metrics = MetricsCollector::default();
        metrics.gauge_set(METRIC_ACTIVE_GAUGE, 3);
        metrics.gauge_set(METRIC_APPEND_SESSIONS_GAUGE, 2);
        metrics.gauge_set(METRIC_SUBSCRIPTIONS_GAUGE, 5);

        // Act
        let gauges = StreamLiveGauges::read(&metrics);

        // Assert
        assert_eq!(
            (
                gauges.active,
                gauges.append_sessions_active,
                gauges.subscriptions_active
            ),
            (3, 2, 5)
        );
    }

    #[test]
    fn should_not_regress_durable_metrics_given_an_older_admin_snapshot() {
        // Arrange
        let metrics = StreamDurableMetrics::default();
        metrics.set_events_total(1, 5);
        metrics.set_realm_watermark(1, "prod", 4);
        metrics.set_area_watermark(1, "prod", "audit", 4);
        let realm = crate::control::admin::StreamRealmWatermarkDetail::snapshot(
            "prod",
            1,
            1,
            vec![crate::control::admin::StreamRealmWatermark::snapshot(1, 2)],
        );
        let area = crate::control::admin::StreamAreaWatermarkDetail::snapshot(
            "prod",
            "audit",
            1,
            vec![crate::control::admin::StreamAreaWatermark::snapshot(1, 2)],
        );

        // Act
        metrics.observe_snapshot(&[realm], &[area]);
        let snapshot = metrics.snapshot();

        // Assert
        assert_eq!(snapshot.events_total, 5);
        assert_eq!(snapshot.realm_watermarks[0].watermark, 4);
        assert_eq!(snapshot.area_watermarks[0].watermark, 4);
    }

    #[test]
    fn should_advance_watermark_generation_only_when_a_watermark_changes() {
        // Arrange
        let metrics = StreamDurableMetrics::default();

        // Act
        metrics.set_realm_watermark(1, "prod", 4);
        let after_realm = metrics.watermark_generation();
        metrics.set_realm_watermark(1, "prod", 4);
        metrics.set_area_watermark(1, "prod", "audit", 4);

        // Assert
        assert_eq!(after_realm, 1);
        assert_eq!(metrics.watermark_generation(), 2);
    }

    #[test]
    fn should_report_truncated_durable_metrics_after_limit() {
        // Arrange
        let metrics = StreamDurableMetrics::default();
        for index in 0..3 {
            metrics.set_realm_watermark(index, "prod", index);
            metrics.set_area_watermark(index, "prod", "audit", index);
        }

        // Act
        let snapshot = metrics.snapshot_bounded(2);

        // Assert
        assert_eq!(snapshot.realm_watermarks.len(), 2);
        assert_eq!(snapshot.area_watermarks.len(), 2);
        assert!(snapshot.truncated);
    }
}
