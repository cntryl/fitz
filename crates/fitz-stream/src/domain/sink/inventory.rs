use super::model::{StreamDomain, StreamDomainCommand, StreamFamilyState, StreamResourceScope};
use crate::control::admin::StreamInfo;
use crate::domain::admin::{
    StreamCatalogPage, StreamCatalogPosition, StreamInventoryPage, StreamInventoryScope,
};
use fitz_core::runtime::routing::RouteFamily;

#[derive(Clone, Copy, Default)]
pub(super) struct ResourceActivity {
    sessions: usize,
    subscriptions: usize,
    has_exact_subscription: bool,
}

impl StreamFamilyState {
    pub(super) fn inventory_resource_activity(
        &self,
        scope: &StreamResourceScope,
    ) -> ResourceActivity {
        let sessions = usize::from(
            self.actors
                .get(scope)
                .is_some_and(crate::domain::StreamActor::has_active_session),
        );
        let selector = format!("{}/{}/{}", scope.realm, scope.area, scope.resource);
        ResourceActivity {
            sessions,
            subscriptions: self.subscriptions.matching_count(&selector),
            has_exact_subscription: super::subscriptions::exact_selector(&selector).is_some()
                && self.subscriptions.ids(&selector).is_some(),
        }
    }
}

impl StreamDomain {
    /// Seek through a bounded number of committed catalog rows.
    ///
    /// # Errors
    /// Returns an error for an unprovisioned family or a failed storage read.
    pub fn admin_catalog_page(
        &self,
        family: RouteFamily,
        realm: Option<&str>,
        area: Option<&str>,
        after: Option<StreamCatalogPosition>,
        budget: usize,
    ) -> Result<StreamCatalogPage, String> {
        if !self.family_families.contains(&family) {
            return Err("route family is not provisioned".to_string());
        }
        self.config
            .stream_store
            .stream_catalog_page(family.as_u64(), realm, area, after, budget)
    }

    /// Combine passive live metrics with a bounded sample of persisted watermarks.
    #[must_use]
    pub fn admin_watermarks(
        &self,
        family: Option<RouteFamily>,
        limit: usize,
    ) -> crate::domain::metrics::StreamDurableMetricsSnapshot {
        use crate::domain::metrics::{StreamAreaWatermarkMetric, StreamRealmWatermarkMetric};
        use std::collections::BTreeSet;

        let mut snapshot = self.durable_metrics_snapshot(limit);
        if let Some(family) = family {
            snapshot.events_total = snapshot.family_events_total(family.as_u64());
        }
        let families = family
            .as_ref()
            .map_or(self.family_families.as_slice(), std::slice::from_ref);
        let count = families.len().min(8);
        let budget = limit.checked_div(count).unwrap_or(0);
        snapshot.truncated |= families.len() > count;
        for family in families.iter().copied().take(count).filter(|_| budget > 0) {
            let Ok(page) = self.admin_catalog_page(family, None, None, None, budget) else {
                snapshot.truncated = true;
                continue;
            };
            snapshot.truncated |= page.next_after.is_some();
            let mut areas = BTreeSet::new();
            let mut realms = BTreeSet::new();
            for position in page.entries {
                realms.insert(position.realm.clone());
                areas.insert((position.realm, position.area));
            }
            for realm in realms {
                let Ok(watermark) = self
                    .config
                    .stream_store
                    .get_realm_watermark(family.as_u64(), &realm)
                else {
                    snapshot.truncated = true;
                    continue;
                };
                if let Some(current) = snapshot
                    .realm_watermarks
                    .iter_mut()
                    .find(|metric| metric.family == family.as_u64() && metric.realm == realm)
                {
                    current.watermark = watermark;
                } else if snapshot.realm_watermarks.len() < limit {
                    snapshot.realm_watermarks.push(StreamRealmWatermarkMetric {
                        family: family.as_u64(),
                        realm,
                        watermark,
                    });
                } else {
                    snapshot.truncated = true;
                }
            }
            for (realm, area) in areas {
                let Ok(watermark) =
                    self.config
                        .stream_store
                        .get_watermark(family.as_u64(), &realm, &area)
                else {
                    snapshot.truncated = true;
                    continue;
                };
                if let Some(current) = snapshot.area_watermarks.iter_mut().find(|metric| {
                    metric.family == family.as_u64() && metric.realm == realm && metric.area == area
                }) {
                    current.watermark = watermark;
                } else if snapshot.area_watermarks.len() < limit {
                    snapshot.area_watermarks.push(StreamAreaWatermarkMetric {
                        family: family.as_u64(),
                        realm,
                        area,
                        watermark,
                    });
                } else {
                    snapshot.truncated = true;
                }
            }
        }
        snapshot
    }

    /// Sample committed resources and their live counters for an admin summary.
    #[must_use]
    pub fn admin_summary(
        &self,
        family: Option<RouteFamily>,
        limit: usize,
    ) -> (Vec<StreamInfo>, bool) {
        let (streams, partial_families) = self.admin_summary_sample(family, limit, true);
        (streams, !partial_families.is_empty())
    }

    pub(super) fn admin_summary_sample(
        &self,
        family: Option<RouteFamily>,
        limit: usize,
        observe_activity: bool,
    ) -> (Vec<StreamInfo>, std::collections::BTreeSet<u64>) {
        let limit = limit.min(100);
        let families = family
            .as_ref()
            .map_or(self.family_families.as_slice(), std::slice::from_ref);
        let mut streams = Vec::new();
        let count = families.len().min(limit).min(8);
        let mut partial: std::collections::BTreeSet<u64> = families
            .iter()
            .skip(count)
            .map(fitz_core::runtime::routing::RouteFamily::as_u64)
            .collect();
        let per_family = limit.checked_div(count).unwrap_or(0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(50);
        for family in families.iter().copied().take(count) {
            let Ok(page) = self.admin_catalog_page(family, None, None, None, per_family) else {
                partial.insert(family.as_u64());
                continue;
            };
            if page.next_after.is_some() {
                partial.insert(family.as_u64());
            }
            let scopes: Vec<_> = page
                .entries
                .into_iter()
                .map(|position| StreamResourceScope {
                    family,
                    realm: position.realm,
                    area: position.area,
                    resource: position.resource,
                })
                .collect();
            let mut activity = Vec::new();
            if observe_activity && !scopes.is_empty() {
                if std::time::Instant::now() < deadline {
                    let read = self.family_runtime.request_read(family, |reply| {
                        StreamDomainCommand::ReadResourceActivity(scopes.clone(), reply)
                    });
                    activity = read
                        .ok()
                        .and_then(|reply| reply.recv_deadline(deadline).ok())
                        .unwrap_or_default();
                }
                if activity.len() < scopes.len() {
                    partial.insert(family.as_u64());
                }
            }
            for (index, scope) in scopes.into_iter().enumerate() {
                let Ok(Some(meta)) = self.config.stream_store.exact_stream_inventory(
                    family.as_u64(),
                    &scope.realm,
                    &scope.area,
                    &scope.resource,
                ) else {
                    partial.insert(family.as_u64());
                    continue;
                };
                let activity = activity.get(index).copied().unwrap_or_default();
                let offset = meta.next_offset.saturating_sub(1);
                streams.push(StreamInfo {
                    route_family: family.as_u64(),
                    realm: scope.realm,
                    area: scope.area,
                    resource: scope.resource,
                    committed_event_count: meta.next_offset,
                    size_bytes: meta.committed_size_bytes,
                    offset,
                    watermark: offset,
                    sessions_active: activity.sessions,
                    subscriptions_active: activity.subscriptions,
                });
            }
        }
        (streams, partial)
    }

    /// Read a bounded storage page and look up live counters only for its resources.
    ///
    /// # Errors
    /// Returns an error for an unprovisioned family or a failed storage read.
    pub fn admin_inventory_page(
        &self,
        family: RouteFamily,
        scope: StreamInventoryScope<'_>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<StreamInventoryPage, String> {
        if !self.family_families.contains(&family) {
            return Err("route family is not provisioned".to_string());
        }
        let mut page =
            self.config
                .stream_store
                .stream_inventory_page(family.as_u64(), scope, after, limit)?;
        let StreamInventoryScope::Resources { realm, area } = scope else {
            return Ok(page);
        };
        if page.entries.is_empty() {
            return Ok(page);
        }
        if let Ok(activity) = self.inventory_resource_activity(
            family,
            realm,
            area,
            page.entries.iter().map(|entry| entry.name.clone()),
        ) {
            for (entry, activity) in page.entries.iter_mut().zip(activity) {
                entry.sessions_active = Some(activity.sessions);
                entry.subscriptions_active = Some(activity.subscriptions);
            }
        }
        Ok(page)
    }

    /// Read durable metadata and live activity for one exact resource.
    ///
    /// # Errors
    /// Returns an error for an unprovisioned family, unavailable actor, or failed metadata read.
    pub fn admin_inventory_resource(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<StreamInfo, String> {
        if !self.family_families.contains(&family) {
            return Err("route family is not provisioned".to_string());
        }
        self.read_inventory_resource(family, realm, area, resource)
            .map(|(stream, _)| stream)
    }

    /// Find the first family in scope with committed metadata or an exact subscription.
    ///
    /// # Errors
    /// Returns an error if storage or the active family cannot be queried.
    pub fn admin_find_resource(
        &self,
        family: Option<RouteFamily>,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<StreamInfo>, String> {
        for id in self.inventory_families(family)? {
            let family = RouteFamily::try_from(id).map_err(|error| error.to_string())?;
            let (stream, known) = self.read_inventory_resource(family, realm, area, resource)?;
            if known {
                return Ok(Some(stream));
            }
        }
        Ok(None)
    }

    fn read_inventory_resource(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<(StreamInfo, bool), String> {
        let meta = self.config.stream_store.exact_stream_inventory(
            family.as_u64(),
            realm,
            area,
            resource,
        )?;
        let activity = if self.family_families.contains(&family) {
            self.inventory_resource_activity(
                family,
                realm,
                area,
                std::iter::once(resource.to_owned()),
            )?
            .pop()
            .ok_or_else(|| "Missing Stream resource activity".to_string())?
        } else {
            ResourceActivity::default()
        };
        let committed_event_count = meta.as_ref().map_or(0, |value| value.next_offset);
        let offset = committed_event_count.saturating_sub(1);
        let stream = StreamInfo {
            route_family: family.as_u64(),
            realm: realm.to_owned(),
            area: area.to_owned(),
            resource: resource.to_owned(),
            committed_event_count,
            offset,
            watermark: offset,
            size_bytes: meta.map_or(0, |value| value.committed_size_bytes),
            sessions_active: activity.sessions,
            subscriptions_active: activity.subscriptions,
        };
        Ok((
            stream,
            committed_event_count > 0 || activity.has_exact_subscription,
        ))
    }

    fn inventory_resource_activity(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resources: impl Iterator<Item = String>,
    ) -> Result<Vec<ResourceActivity>, String> {
        let scopes = resources
            .map(|resource| StreamResourceScope {
                family,
                realm: realm.to_owned(),
                area: area.to_owned(),
                resource,
            })
            .collect();
        self.family_runtime
            .request_read(family, |reply| {
                StreamDomainCommand::ReadResourceActivity(scopes, reply)
            })
            .map_err(|error| format!("enqueue Stream admin resource activity: {error}"))?
            .recv_timeout(std::time::Duration::from_secs(1))
            .map_err(|error| format!("receive Stream admin resource activity: {error}"))
    }
}
