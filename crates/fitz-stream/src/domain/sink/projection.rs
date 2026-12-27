//! Family-owned Stream admin snapshots combined for global admin reads.
//!
//! A failed family retains its last published observation; another family can
//! refresh without replacing that family's rows or watermarks.

use crate::control::admin::AdminReadModel;
use crate::control::admin::{StreamAreaWatermarkDetail, StreamInfo, StreamRealmWatermarkDetail};
use crate::domain::metrics::StreamDurableMetrics;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) struct StreamFamilyAdminSnapshot {
    pub(super) streams: Vec<StreamInfo>,
    pub(super) realm_watermarks: Vec<StreamRealmWatermarkDetail>,
    pub(super) area_watermarks: Vec<StreamAreaWatermarkDetail>,
    pub(super) committed_events_total: usize,
}

/// Committed admin data cached separately from live session/subscription overlays.
/// A successful Stream commit invalidates this snapshot before the next refresh.
#[derive(Clone)]
pub(super) struct StreamCommittedAdminSnapshot {
    pub(super) streams: BTreeMap<(u64, String, String, String), StreamInfo>,
    pub(super) realm_watermarks: Vec<StreamRealmWatermarkDetail>,
    pub(super) area_watermarks: Vec<StreamAreaWatermarkDetail>,
    pub(super) committed_events_total: usize,
}

#[derive(Default)]
struct Observed {
    families: BTreeMap<u64, StreamFamilyAdminSnapshot>,
    /// The start-up sample of the families that have published nothing.
    sample: Vec<StreamInfo>,
    /// The families whose streams `sample` does not hold in full.
    partial_families: BTreeSet<u64>,
}

pub(super) struct StreamAdminProjection {
    pub(super) read_model: Arc<AdminReadModel>,
    durable_metrics: Arc<StreamDurableMetrics>,
    observed: Mutex<Observed>,
}

impl StreamAdminProjection {
    pub(super) fn new(
        read_model: Arc<AdminReadModel>,
        durable_metrics: Arc<StreamDurableMetrics>,
    ) -> Self {
        Self {
            read_model,
            durable_metrics,
            observed: Mutex::default(),
        }
    }

    /// Show a bounded sample of each family until that family publishes.
    pub(super) fn seed_stream_sample(
        &self,
        mut streams: Vec<StreamInfo>,
        mut partial_families: BTreeSet<u64>,
    ) {
        let mut observed = self.observed.lock();
        streams.retain(|stream| !observed.families.contains_key(&stream.route_family));
        partial_families.retain(|family| !observed.families.contains_key(family));
        observed.sample = streams;
        observed.partial_families = partial_families;
        self.publish_rows(&observed);
    }

    pub(super) fn publish(&self, family: u64, snapshot: StreamFamilyAdminSnapshot) {
        let mut observed = self.observed.lock();
        observed
            .sample
            .retain(|stream| stream.route_family != family);
        observed.partial_families.remove(&family);
        observed.families.insert(family, snapshot);
        self.publish_merged(&observed);
    }

    pub(super) fn forget_drop_watermarks(&self, scope: &crate::domain::StreamDropScope) {
        if matches!(
            scope.target,
            crate::domain::StreamDropTarget::Resource { .. }
        ) {
            return;
        }
        let mut observed = self.observed.lock();
        let family = scope.route_family.as_u64();
        for snapshot in observed.families.values_mut() {
            for detail in &mut snapshot.realm_watermarks {
                if scope.resets_realm(&detail.realm) {
                    detail
                        .family_watermarks
                        .retain(|value| value.family != family);
                }
            }
            for detail in &mut snapshot.area_watermarks {
                if scope.resets_area(&detail.realm, &detail.area) {
                    detail
                        .family_watermarks
                        .retain(|value| value.family != family);
                }
            }
        }
        // Use the same lock as merged publication so an older peer-family
        // snapshot cannot immediately restore the removed metric observations.
        self.durable_metrics.forget_drop_watermarks(scope);
    }

    pub(super) fn replace_family_watermarks(
        &self,
        family: u64,
        realms: Vec<crate::domain::metrics::StreamRealmWatermarkMetric>,
        areas: Vec<crate::domain::metrics::StreamAreaWatermarkMetric>,
    ) {
        let mut observed = self.observed.lock();
        for snapshot in observed.families.values_mut() {
            for detail in &mut snapshot.realm_watermarks {
                detail
                    .family_watermarks
                    .retain(|value| value.family != family);
            }
            for detail in &mut snapshot.area_watermarks {
                detail
                    .family_watermarks
                    .retain(|value| value.family != family);
            }
        }
        self.durable_metrics
            .replace_family_watermarks(family, realms, areas);
    }

    pub(super) fn clear_failed_family_live_sessions(&self, family: u64) {
        let mut observed = self.observed.lock();
        let Some(snapshot) = observed.families.get_mut(&family) else {
            return;
        };
        let mut changed = false;
        for stream in &mut snapshot.streams {
            if stream.route_family == family
                && (stream.sessions_active != 0 || stream.subscriptions_active != 0)
            {
                stream.sessions_active = 0;
                stream.subscriptions_active = 0;
                changed = true;
            }
        }
        let previous_len = snapshot.streams.len();
        snapshot
            .streams
            .retain(|stream| stream.route_family != family || stream.committed_event_count > 0);
        changed |= snapshot.streams.len() != previous_len;
        if changed {
            self.publish_merged(&observed);
        }
    }

    /// Publish the rows of the families that have published, and the sample of
    /// the others.
    fn publish_rows(&self, observed: &Observed) {
        let mut streams = observed.sample.clone();
        for snapshot in observed.families.values() {
            streams.extend(snapshot.streams.iter().cloned());
        }
        self.read_model
            .publish_stream_sample(streams, observed.partial_families.clone());
    }

    fn publish_merged(&self, observed: &Observed) {
        let mut realm_watermarks: BTreeMap<String, StreamRealmWatermarkDetail> = BTreeMap::new();
        let mut area_watermarks: BTreeMap<(String, String), StreamAreaWatermarkDetail> =
            BTreeMap::new();
        let mut realm_areas: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut committed_events_total = 0usize;

        for snapshot in observed.families.values() {
            committed_events_total =
                committed_events_total.saturating_add(snapshot.committed_events_total);

            for detail in &snapshot.realm_watermarks {
                let aggregate = realm_watermarks
                    .entry(detail.realm.clone())
                    .or_insert_with(|| {
                        StreamRealmWatermarkDetail::snapshot(&detail.realm, 0, 0, Vec::new())
                    });
                aggregate.resource_count = aggregate
                    .resource_count
                    .saturating_add(detail.resource_count);
                aggregate
                    .family_watermarks
                    .extend(detail.family_watermarks.iter().cloned());
            }

            for detail in &snapshot.area_watermarks {
                realm_areas
                    .entry(detail.realm.clone())
                    .or_default()
                    .insert(detail.area.clone());
                let aggregate = area_watermarks
                    .entry((detail.realm.clone(), detail.area.clone()))
                    .or_insert_with(|| {
                        StreamAreaWatermarkDetail::snapshot(
                            &detail.realm,
                            &detail.area,
                            0,
                            Vec::new(),
                        )
                    });
                aggregate.resource_count = aggregate
                    .resource_count
                    .saturating_add(detail.resource_count);
                aggregate
                    .family_watermarks
                    .extend(detail.family_watermarks.iter().cloned());
            }
        }

        for (realm, detail) in &mut realm_watermarks {
            detail.area_count = realm_areas.get(realm).map_or(0, BTreeSet::len);
        }

        let realm_watermarks = realm_watermarks.into_values().collect::<Vec<_>>();
        let area_watermarks = area_watermarks.into_values().collect::<Vec<_>>();
        self.durable_metrics
            .observe_snapshot(&realm_watermarks, &area_watermarks);
        self.publish_rows(observed);
        self.read_model
            .replace_stream_realm_watermarks(realm_watermarks);
        self.read_model
            .replace_stream_area_watermarks(area_watermarks);
        self.read_model
            .replace_stream_events_total(committed_events_total);
    }
}
