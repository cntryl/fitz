use super::model::{LeaseInfo, LeaseRecord};
use crate::calendar::Calendar;
use crate::domain::protocol::{session_scoped_parts, LeaseKey};
use fitz_core::projection::ResourceIdentity;
use fitz_core::runtime::routing::RouteFamily;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

type LeaseRow = (LeaseKey, Arc<LeaseRecord>);

fn to_infos<'a>(rows: impl IntoIterator<Item = &'a LeaseRow>) -> Vec<LeaseInfo> {
    let calendar = Calendar::read();
    rows.into_iter()
        .map(|(key, record)| record.to_info(key, &calendar))
        .collect()
}

/// Leases as admins see them. Readers copy the shared records out and format
/// them after unlocking, so a large read does not hold up lease operations.
#[derive(Default)]
pub struct AdminReadModel {
    pub activity: fitz_core::observability::activity::Activity,
    leases: RwLock<BTreeMap<LeaseKey, Arc<LeaseRecord>>>,
    lease_waiter_counts: RwLock<BTreeMap<u64, usize>>,
}

impl AdminReadModel {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set_lease_family_waiter_count(&self, route_family: u64, count: usize) -> usize {
        let mut counts = self.lease_waiter_counts.write();
        counts.insert(route_family, count);
        counts.values().sum()
    }

    /// The acquires that `route_family` last said were waiting.
    pub fn lease_family_waiter_count(&self, route_family: u64) -> usize {
        let counts = self.lease_waiter_counts.read();
        counts.get(&route_family).copied().unwrap_or(0)
    }

    /// How long the longest-held lease of `route_family` has been held.
    pub fn oldest_family_lease_age(&self, route_family: u64) -> Option<Duration> {
        let family = RouteFamily::try_from(route_family).ok()?;
        let leases = self.leases.read();
        let oldest = leases
            .iter()
            .filter(|(key, _)| key.family == family)
            .map(|(_, record)| record.acquired_at)
            .min()?;
        Some(oldest.elapsed())
    }

    pub fn lease_count(&self) -> usize {
        self.leases.read().len()
    }

    /// How long the longest-held lease has been held.
    pub fn oldest_lease_age(&self) -> Option<Duration> {
        let leases = self.leases.read();
        let oldest = leases.values().map(|record| record.acquired_at).min()?;
        Some(oldest.elapsed())
    }

    /// Show a lease to admins. Its owner keeps the record current.
    pub(crate) fn publish_lease(&self, key: LeaseKey, record: Arc<LeaseRecord>) {
        self.leases.write().insert(key, record);
    }

    pub(crate) fn withdraw_lease(&self, key: &LeaseKey) {
        self.leases.write().remove(key);
    }

    pub(crate) fn withdraw_family(&self, family: RouteFamily) {
        self.leases.write().retain(|key, _| key.family != family);
    }

    pub fn leases(&self, realm: Option<&str>) -> Vec<LeaseInfo> {
        let rows = self.rows_from(None, usize::MAX, |_| true);
        to_infos(
            rows.iter()
                .filter(|(key, _)| realm.is_none_or(|realm| key.realm() == realm)),
        )
    }

    pub fn leases_for_route_family(&self, route_family: u64) -> Vec<LeaseInfo> {
        self.lease_page(Some(route_family), usize::MAX)
    }

    /// Up to `limit` leases in identity order, from one family or all of them.
    pub fn lease_page(&self, route_family: Option<u64>, limit: usize) -> Vec<LeaseInfo> {
        let start = match route_family.map(RouteFamily::try_from) {
            Some(Ok(family)) => Some(LeaseKey::from_parts(family, "", "", "")),
            Some(Err(_)) => return Vec::new(),
            None => None,
        };
        let family = start.as_ref().map(|key| key.family);
        let rows = self.rows_from(start.as_ref(), limit, |key| {
            family.is_none_or(|family| key.family == family)
        });
        to_infos(&rows)
    }

    /// The leases among the first `max` of one family that `holder` has, as
    /// their owner id or their session id, and whether there are more to
    /// examine. Only those are copied.
    pub fn leases_of(&self, route_family: u64, holder: &str, max: usize) -> (Vec<LeaseInfo>, bool) {
        use std::ops::Bound::{Included, Unbounded};
        let Ok(family) = RouteFamily::try_from(route_family) else {
            return (Vec::new(), false);
        };
        let start = LeaseKey::from_parts(family, "", "", "");
        let (rows, more) = {
            let leases = self.leases.read();
            let mut examined = leases
                .range::<LeaseKey, _>((Included(&start), Unbounded))
                .take_while(|(key, _)| key.family == family);
            let rows: Vec<LeaseRow> = examined
                .by_ref()
                .take(max)
                .filter(|(_, record)| {
                    let (session_id, owner_id) = session_scoped_parts(&record.owner_id);
                    session_id == holder || owner_id == holder
                })
                .map(|(key, record)| (key.clone(), record.clone()))
                .collect();
            (rows, examined.next().is_some())
        };
        (to_infos(&rows), more)
    }

    pub fn lease(&self, identity: &ResourceIdentity) -> Option<LeaseInfo> {
        let key = key_from_identity(identity)?;
        let record = self.leases.read().get(&key).cloned()?;
        Some(record.to_info(&key, &Calendar::read()))
    }

    /// Up to `limit` lease identities from `start` on, while `within` accepts them.
    pub fn lease_identities_from(
        &self,
        start: &ResourceIdentity,
        limit: usize,
        within: impl Fn(&LeaseKey) -> bool,
    ) -> Vec<ResourceIdentity> {
        let Some(start) = key_from_identity(start) else {
            return Vec::new();
        };
        let rows = self.rows_from(Some(&start), limit, within);
        rows.iter().map(|(key, _)| identity_of(key)).collect()
    }

    fn rows_from(
        &self,
        start: Option<&LeaseKey>,
        limit: usize,
        within: impl Fn(&LeaseKey) -> bool,
    ) -> Vec<LeaseRow> {
        use std::ops::Bound::{Included, Unbounded};
        let leases = self.leases.read();
        leases
            .range::<LeaseKey, _>((start.map_or(Unbounded, Included), Unbounded))
            .take_while(|(key, _)| within(key))
            .take(limit)
            .map(|(key, record)| (key.clone(), record.clone()))
            .collect()
    }
}

fn key_from_identity((family, realm, area, resource): &ResourceIdentity) -> Option<LeaseKey> {
    let family = RouteFamily::try_from(*family).ok()?;
    Some(LeaseKey::from_parts(family, realm, area, resource))
}

fn identity_of(key: &LeaseKey) -> ResourceIdentity {
    (
        key.family.as_u64(),
        key.realm().to_string(),
        key.area().to_string(),
        key.resource().to_string(),
    )
}

/// Fixtures publish leases in their admin form, without a family to own them.
#[cfg(any(test, feature = "test-support"))]
impl AdminReadModel {
    pub fn replace_leases(&self, leases: Vec<LeaseInfo>) {
        self.leases.write().clear();
        for lease in leases {
            self.upsert_lease(lease);
        }
    }

    #[allow(clippy::needless_pass_by_value)]
    pub fn upsert_lease(&self, lease: LeaseInfo) {
        let family = RouteFamily::try_from(lease.route_family).expect("lease route family");
        self.publish_lease(
            LeaseKey::from_parts(family, &lease.realm, &lease.area, &lease.resource),
            Arc::new(LeaseRecord::from_info(&lease, &Calendar::read())),
        );
    }

    pub fn remove_lease(&self, route_family: u64, realm: &str, area: &str, resource: &str) {
        let family = RouteFamily::try_from(route_family).expect("lease route family");
        self.withdraw_lease(&LeaseKey::from_parts(family, realm, area, resource));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(identities: &[(u64, &str)]) -> Arc<AdminReadModel> {
        let model = AdminReadModel::new();
        for (family, resource) in identities {
            let dates = ("2026-12-01T00:00:00Z", "2026-12-30T00:00:00Z".to_string());
            model.upsert_lease(LeaseInfo::snapshot(
                *family, "acme", "locks", resource, "owner", dates.0, dates.1, 0, 1,
            ));
        }
        model
    }

    #[test]
    fn should_page_leases_within_the_requested_family() {
        // Arrange
        let model = model(&[(1, "a"), (1, "b"), (2, "a"), (3, "a")]);
        let page = |family, limit| {
            let leases = model.lease_page(family, limit).into_iter();
            leases
                .map(|lease| (lease.route_family, lease.resource))
                .collect::<Vec<_>>()
        };
        let row = |family: u64, resource: &str| (family, resource.to_string());

        // Act
        let pages = [
            page(Some(1), 9),
            page(Some(1), 1),
            page(None, 3),
            page(Some(4), 9),
            page(Some(u64::from(u32::MAX) + 2), 9),
        ];

        // Assert
        assert_eq!(pages[0], [row(1, "a"), row(1, "b")]);
        assert_eq!(pages[1], [row(1, "a")]);
        assert_eq!(pages[2], [row(1, "a"), row(1, "b"), row(2, "a")]);
        assert!(pages[3].is_empty() && pages[4].is_empty());
    }

    #[test]
    fn should_resume_identities_from_the_requested_start() {
        // Arrange
        let model = model(&[(1, "a"), (1, "b"), (1, "c"), (2, "a")]);
        let identity = |family: u64, resource: &str| {
            let segments = ["acme", "locks", resource].map(str::to_string);
            let [realm, area, resource] = segments;
            (family, realm, area, resource)
        };

        // Act
        let resumed = model.lease_identities_from(&identity(1, "b"), 9, |key| {
            key.family == RouteFamily::new(1)
        });
        let limited = model.lease_identities_from(&identity(1, "b"), 1, |_| true);
        let beyond = model.lease_identities_from(&identity(u64::MAX, "a"), 9, |_| true);

        // Assert
        assert_eq!(resumed, [identity(1, "b"), identity(1, "c")]);
        assert_eq!(limited, [identity(1, "b")]);
        assert_eq!(beyond, Vec::<ResourceIdentity>::new());
        assert!(model.lease(&identity(2, "b")).is_none());
    }
}
