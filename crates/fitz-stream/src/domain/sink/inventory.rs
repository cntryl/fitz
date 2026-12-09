use super::model::{StreamDomain, StreamDomainCommand, StreamFamilyState, StreamResourceScope};
use crate::control::admin::StreamInfo;
use crate::domain::admin::{StreamInventoryPage, StreamInventoryScope};
use fitz_core::runtime::routing::RouteFamily;

impl StreamFamilyState {
    pub(super) fn inventory_resource_activity(
        &self,
        scope: &StreamResourceScope,
    ) -> (usize, usize) {
        let sessions = usize::from(
            self.actors
                .get(scope)
                .is_some_and(crate::domain::StreamActor::has_active_session),
        );
        let route = format!("stream://{}/{}/{}", scope.realm, scope.area, scope.resource);
        (sessions, self.subscriptions.matching_count(&route))
    }
}

impl StreamDomain {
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
            for (entry, (sessions, subscriptions)) in page.entries.iter_mut().zip(activity) {
                entry.sessions_active = Some(sessions);
                entry.subscriptions_active = Some(subscriptions);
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
        let meta = self.config.stream_store.exact_stream_inventory(
            family.as_u64(),
            realm,
            area,
            resource,
        )?;
        let (sessions_active, subscriptions_active) = self
            .inventory_resource_activity(family, realm, area, std::iter::once(resource.to_owned()))?
            .pop()
            .ok_or_else(|| "Missing Stream resource activity".to_string())?;
        let committed_event_count = meta.as_ref().map_or(0, |value| value.next_offset);
        let offset = committed_event_count.saturating_sub(1);
        Ok(StreamInfo {
            route_family: family.as_u64(),
            realm: realm.to_owned(),
            area: area.to_owned(),
            resource: resource.to_owned(),
            committed_event_count,
            offset,
            watermark: offset,
            size_bytes: meta.map_or(0, |value| value.committed_size_bytes),
            sessions_active,
            subscriptions_active,
        })
    }

    fn inventory_resource_activity(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resources: impl Iterator<Item = String>,
    ) -> Result<Vec<(usize, usize)>, String> {
        let scopes = resources
            .map(|resource| StreamResourceScope {
                family,
                realm: realm.to_owned(),
                area: area.to_owned(),
                resource,
            })
            .collect();
        self.dispatch_family_command(Some(family), "admin resource activity", |reply| {
            StreamDomainCommand::ReadResourceActivity(scopes, reply)
        })
    }
}
