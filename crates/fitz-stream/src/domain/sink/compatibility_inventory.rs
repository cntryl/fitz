//! Legacy collection reads use committed metadata and a copy of live activity.
//! The caller scans and formats the requested scope without running catalog work on the actor.
use super::model::{StreamDomain, StreamDomainCommand, StreamFamilyState};
use super::subscriptions::{exact_selector, for_each_matching_selector};
use crate::control::admin::{
    StreamAreaWatermark, StreamAreaWatermarkDetail, StreamInfo, StreamRealmWatermark,
    StreamRealmWatermarkDetail,
};
use crate::domain::store::StreamAdminRecord;
use fitz_core::runtime::routing::RouteFamily;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct InventoryActivity {
    sessions: HashSet<(String, String, String)>,
    subscriptions: HashMap<Arc<str>, usize>,
    has_wildcards: bool,
}

impl InventoryActivity {
    fn exact_subscriptions(&self) -> impl Iterator<Item = (&str, &str, &str)> {
        self.subscriptions
            .keys()
            .filter_map(|key| exact_selector(key))
    }

    fn stream_info(&self, family: u64, entry: StreamAdminRecord) -> StreamInfo {
        let StreamAdminRecord {
            realm,
            area,
            resource,
            next_offset,
            committed_size_bytes,
        } = entry;
        let offset = next_offset.saturating_sub(1);
        let identity = (realm, area, resource);
        let sessions_active = usize::from(self.sessions.contains(&identity));
        let mut subscriptions_active = 0usize;
        if !self.subscriptions.is_empty() {
            for_each_matching_selector(
                &identity.0,
                &identity.1,
                &identity.2,
                self.has_wildcards,
                |key, _| {
                    subscriptions_active = subscriptions_active
                        .saturating_add(self.subscriptions.get(key).copied().unwrap_or_default());
                },
            );
        }
        let (realm, area, resource) = identity;
        StreamInfo {
            route_family: family,
            realm,
            area,
            resource,
            committed_event_count: next_offset,
            size_bytes: committed_size_bytes,
            offset,
            watermark: offset,
            sessions_active,
            subscriptions_active,
        }
    }
}

impl StreamFamilyState {
    pub(super) fn read_inventory_activity(&self, realm: &str, area: &str) -> InventoryActivity {
        let sessions = self
            .session_owners
            .scopes()
            .filter(|scope| realm == scope.realm && area == scope.area)
            .map(|scope| {
                (
                    scope.realm.clone(),
                    scope.area.clone(),
                    scope.resource.clone(),
                )
            })
            .collect();
        let subscriptions = self.subscriptions.inventory_counts(realm, area);
        InventoryActivity {
            sessions,
            subscriptions,
            has_wildcards: self.subscriptions.has_wildcards(),
        }
    }
}

impl StreamDomain {
    /// List legacy realm or area names without visiting each resource in a group.
    ///
    /// # Errors
    /// Returns an error if the requested storage or live activity cannot be read.
    pub fn admin_inventory_groups(
        &self,
        family: Option<RouteFamily>,
        realm: Option<&str>,
    ) -> Result<Vec<String>, String> {
        let families = self.inventory_families(family)?;
        let mut names = BTreeSet::new();
        let live = self.read_compatibility_activity(&families, |reply| {
            StreamDomainCommand::ReadInventoryGroups {
                realm: realm.map(str::to_owned),
                reply,
            }
        })?;
        for family in families {
            names.extend(
                self.config
                    .stream_store
                    .list_inventory_groups(family, realm)?,
            );
        }
        names.extend(live.into_values().flatten());
        Ok(names.into_iter().collect())
    }

    /// Read legacy resource rows for one area, including exact live subscriptions.
    ///
    /// # Errors
    /// Returns an error if the requested storage or live activity cannot be read.
    pub fn admin_area_resources(
        &self,
        family: Option<RouteFamily>,
        realm: &str,
        area: &str,
    ) -> Result<Vec<StreamInfo>, String> {
        let families = self.inventory_families(family)?;
        let activity = self.read_compatibility_activity(&families, |reply| {
            StreamDomainCommand::ReadInventoryActivity {
                realm: realm.to_owned(),
                area: area.to_owned(),
                reply,
            }
        })?;
        let mut streams = Vec::new();
        for family in families {
            let empty = InventoryActivity::default();
            let activity = activity.get(&family).unwrap_or(&empty);
            let mut subscription_only = activity
                .exact_subscriptions()
                .map(|(_, _, resource)| resource)
                .collect::<BTreeSet<_>>();
            self.config.stream_store.visit_scoped_inventory(
                family,
                realm,
                Some(area),
                |area, resource, meta| {
                    subscription_only.remove(resource);
                    streams.push(activity.stream_info(
                        family,
                        StreamAdminRecord {
                            realm: realm.into(),
                            area: area.into(),
                            resource: resource.into(),
                            next_offset: meta.next_offset,
                            committed_size_bytes: meta.committed_size_bytes,
                        },
                    ));
                },
            )?;
            for resource in subscription_only {
                streams.push(activity.stream_info(
                    family,
                    StreamAdminRecord {
                        realm: realm.into(),
                        area: area.into(),
                        resource: resource.into(),
                        next_offset: 0,
                        committed_size_bytes: 0,
                    },
                ));
            }
        }
        Ok(streams)
    }

    /// Read the exact compatibility rollup for an area or realm.
    ///
    /// # Errors
    /// Returns an error if the selected storage scope cannot be read.
    pub fn admin_realm_watermark_detail(
        &self,
        family: Option<RouteFamily>,
        realm: &str,
    ) -> Result<StreamRealmWatermarkDetail, String> {
        let mut areas = BTreeSet::new();
        let mut resource_count = 0usize;
        let mut watermarks = Vec::new();
        let store = &self.config.stream_store;
        for family in self.inventory_families(family)? {
            let mut count = 0usize;
            store.visit_scoped_inventory(family, realm, None, |area, _, _| {
                count = count.saturating_add(1);
                if !areas.contains(area) {
                    areas.insert(area.to_owned());
                }
            })?;
            resource_count = resource_count.saturating_add(count);
            if count > 0 {
                watermarks.push(StreamRealmWatermark::snapshot(
                    family,
                    store.get_realm_watermark(family, realm)?,
                ));
            }
        }
        Ok(StreamRealmWatermarkDetail::snapshot(
            realm,
            areas.len(),
            resource_count,
            watermarks,
        ))
    }

    /// Read a watermark and count the committed resources in one area.
    ///
    /// # Errors
    /// Returns an error if the selected storage scope cannot be read.
    pub fn admin_area_watermark_detail(
        &self,
        family: Option<RouteFamily>,
        realm: &str,
        area: &str,
    ) -> Result<StreamAreaWatermarkDetail, String> {
        let mut resource_count = 0usize;
        let mut watermarks = Vec::new();
        let store = &self.config.stream_store;
        for family in self.inventory_families(family)? {
            let mut count = 0usize;
            store.visit_scoped_inventory(family, realm, Some(area), |_, _, _| {
                count = count.saturating_add(1);
            })?;
            resource_count = resource_count.saturating_add(count);
            if count > 0 {
                watermarks.push(StreamAreaWatermark::snapshot(
                    family,
                    store.get_watermark(family, realm, area)?,
                ));
            }
        }
        Ok(StreamAreaWatermarkDetail::snapshot(
            realm,
            area,
            resource_count,
            watermarks,
        ))
    }

    pub(super) fn inventory_families(
        &self,
        family: Option<RouteFamily>,
    ) -> Result<Vec<u64>, String> {
        if let Some(family) = family {
            return Ok(vec![family.as_u64()]);
        }
        let mut families = self.config.stream_store.column_family_ids()?;
        families.retain(|family| *family != 0);
        families.sort_unstable();
        Ok(families)
    }

    fn read_compatibility_activity<T>(
        &self,
        families: &[u64],
        build: impl Fn(crossbeam_channel::Sender<T>) -> StreamDomainCommand,
    ) -> Result<HashMap<u64, T>, String> {
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut pending = Vec::new();
        for family in self
            .family_families
            .iter()
            .copied()
            .filter(|family| families.binary_search(&family.as_u64()).is_ok())
        {
            let (reply, receiver) = crossbeam_channel::bounded(1);
            self.dispatch_family_control(Some(family), build(reply))
                .map_err(|error| format!("Queue Stream inventory activity: {error}"))?;
            pending.push((family.as_u64(), receiver));
        }
        pending
            .into_iter()
            .map(|(family, receiver)| {
                receiver
                    .recv_deadline(deadline)
                    .map(|activity| (family, activity))
                    .map_err(|error| {
                        format!("Read Stream inventory activity for family {family}: {error}")
                    })
            })
            .collect()
    }
}
