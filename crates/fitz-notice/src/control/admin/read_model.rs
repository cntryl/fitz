use super::activity::PublishActivity;
use super::model::{
    realm_of, NoticeRouteInfo, NoticeSubscription, RouteRecord, SubscriptionRecord,
};
use super::rows::{Row, Rows};
use fitz_core::projection::ResourceIdentity;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

/// Whether a pattern whose first segment is `segment` can match in `realm`.
fn matches_realm(segment: &str, realm: &str) -> bool {
    segment == realm || segment == "*" || segment == "**"
}

/// Notice subscriptions and patterns as admins see them.
///
/// A family adds and removes its own rows. Row counters are read from the shared
/// records; each publish is also counted once for its family, whatever patterns
/// it matched.
#[derive(Default)]
pub struct AdminReadModel {
    pub activity: fitz_core::observability::activity::Activity,
    subscriptions: RwLock<Rows<SubscriptionRecord>>,
    routes: RwLock<Rows<RouteRecord>>,
    failed_families: RwLock<BTreeSet<u64>>,
    /// Never removed, so that the totals cannot go down.
    publishes: RwLock<BTreeMap<u64, Mutex<PublishActivity>>>,
}

impl AdminReadModel {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn publish_subscription(&self, subscription: Arc<SubscriptionRecord>) {
        self.subscriptions.write().insert(subscription);
    }

    pub(crate) fn withdraw_subscription(&self, subscription: &SubscriptionRecord) {
        self.subscriptions.write().remove(subscription);
    }

    pub(crate) fn publish_route(&self, route: Arc<RouteRecord>) {
        self.routes.write().insert(route);
    }

    pub(crate) fn withdraw_route(&self, route: &RouteRecord) {
        self.routes.write().remove(route);
    }

    /// Drops everything a family showed, because it failed and serves nobody
    /// until the broker restarts.
    pub(crate) fn fail_family(&self, family: u64) {
        self.failed_families.write().insert(family);
        self.subscriptions.write().remove_family(family);
        self.routes.write().remove_family(family);
    }

    /// The families that failed. Their empty lists say nothing about their
    /// clients.
    pub fn failed_families(&self) -> Vec<u64> {
        self.failed_families.read().iter().copied().collect()
    }

    /// Count one publish that the broker accepted in `family`.
    pub fn record_publish(&self, family: u64, now: Instant) {
        if let Some(activity) = self.publishes.read().get(&family) {
            activity.lock().record_publish(now);
            return;
        }
        self.publishes
            .write()
            .entry(family)
            .or_insert_with(|| Mutex::new(PublishActivity::new()))
            .get_mut()
            .record_publish(now);
    }

    /// Publishes since the broker started, in one family or in all of them.
    pub fn publish_totals(&self, family: Option<u64>) -> u64 {
        self.publishes
            .read()
            .iter()
            .filter(|(id, _)| family.is_none_or(|family| family == **id))
            .fold(0, |total, (_, activity)| {
                total.saturating_add(activity.lock().publishes_total())
            })
    }

    /// Publishes within the last minute, in one family or in all of them.
    pub fn publishes_per_minute(&self, family: Option<u64>) -> f64 {
        let now = Instant::now();
        self.publishes
            .read()
            .iter()
            .filter(|(id, _)| family.is_none_or(|family| family == **id))
            // Not `sum`, which answers -0.0 when there is nothing to add.
            .fold(0.0, |total, (_, activity)| {
                total + activity.lock().publishes_per_minute(now)
            })
    }

    pub fn subscription_count(&self) -> usize {
        self.with_subscription_count(|count| count)
    }

    /// Passes the count to `report`, and lets no family change it until `report`
    /// returns. Otherwise an older count could be reported after a newer one.
    pub(crate) fn with_subscription_count<T>(&self, report: impl FnOnce(usize) -> T) -> T {
        let subscriptions = self.subscriptions.read();
        report(subscriptions.len())
    }

    pub fn notice_subscriptions(
        &self,
        realm: Option<&str>,
        route_pattern: Option<&str>,
    ) -> Vec<NoticeSubscription> {
        let subscriptions = self.subscriptions.read().page(None, usize::MAX, |row| {
            realm.is_none_or(|realm| matches_realm(row.realm(), realm))
                && route_pattern.is_none_or(|part| row.pattern().contains(part))
        });
        to_subscriptions(&subscriptions)
    }

    pub fn notice_routes(&self, realm: Option<&str>) -> Vec<NoticeRouteInfo> {
        let routes = self.routes.read().page(None, usize::MAX, |row| {
            realm.is_none_or(|realm| matches_realm(realm_of(row.pattern()), realm))
        });
        to_routes(&routes)
    }

    /// Up to `limit` subscriptions, from one family or from all of them.
    pub fn subscription_page(&self, family: Option<u64>, limit: usize) -> Vec<NoticeSubscription> {
        let subscriptions = self.subscriptions.read().page(family, limit, |_| true);
        to_subscriptions(&subscriptions)
    }

    /// Up to `limit` patterns, from one family or from all of them.
    pub fn route_page(&self, family: Option<u64>, limit: usize) -> Vec<NoticeRouteInfo> {
        let routes = self.routes.read().page(family, limit, |_| true);
        to_routes(&routes)
    }

    /// Up to `limit` subscriptions that match `resource`. Sets `truncated` when
    /// some may be missing.
    pub fn subscriptions_for_resource(
        &self,
        resource: &ResourceIdentity,
        limit: usize,
        truncated: &mut bool,
    ) -> Vec<NoticeSubscription> {
        let subscriptions = self.subscriptions.read();
        let found = subscriptions.matching_resource(resource, limit, truncated);
        drop(subscriptions);
        to_subscriptions(&found)
    }

    /// Up to `limit` patterns that match `resource`. Sets `truncated` when some
    /// may be missing.
    pub fn routes_for_resource(
        &self,
        resource: &ResourceIdentity,
        limit: usize,
        truncated: &mut bool,
    ) -> Vec<NoticeRouteInfo> {
        let routes = self.routes.read();
        let found = routes.matching_resource(resource, limit, truncated);
        drop(routes);
        to_routes(&found)
    }

    /// Up to `limit` subscription patterns that name exactly `resource`, and
    /// whether there are more.
    pub fn patterns_on(&self, resource: &ResourceIdentity, limit: usize) -> (Vec<String>, bool) {
        self.subscriptions.read().patterns_on(resource, limit)
    }

    /// Up to `limit` resources that a subscription names, from `start` on, while
    /// `within` accepts them.
    pub fn resources_from(
        &self,
        start: &ResourceIdentity,
        limit: usize,
        within: impl Fn(&ResourceIdentity) -> bool,
    ) -> Vec<ResourceIdentity> {
        self.subscriptions
            .read()
            .resources_from(start, limit, within)
    }
}

fn to_subscriptions(records: &[Arc<SubscriptionRecord>]) -> Vec<NoticeSubscription> {
    records.iter().map(|record| record.to_info()).collect()
}

fn to_routes(records: &[Arc<RouteRecord>]) -> Vec<NoticeRouteInfo> {
    records.iter().map(|record| record.to_info()).collect()
}

/// Fixtures show rows in their admin form, without a family to own them.
#[cfg(any(test, feature = "test-support"))]
impl AdminReadModel {
    pub fn replace_notice_subscriptions(&self, subscriptions: Vec<NoticeSubscription>) {
        let rows = subscriptions.into_iter().map(SubscriptionRecord::from);
        *self.subscriptions.write() = rows.collect();
    }

    pub fn replace_notice_routes(&self, routes: Vec<NoticeRouteInfo>) {
        *self.routes.write() = routes.into_iter().map(RouteRecord::from).collect();
    }
}

#[cfg(test)]
mod tests {
    use super::{AdminReadModel, SubscriptionRecord};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn should_report_the_newest_count_last_when_two_families_change_together() {
        // Arrange
        let model = AdminReadModel::new();
        let gauge = AtomicUsize::new(0);
        let subscribe = |family| {
            let record = SubscriptionRecord::new(family, family, 7, "notice://acme/app/events");
            model.publish_subscription(Arc::new(record));
        };
        let report = |pause| {
            model.with_subscription_count(|count| {
                std::thread::sleep(pause);
                gauge.store(count, Ordering::Relaxed);
            });
        };
        subscribe(1);

        // Act
        std::thread::scope(|scope| {
            scope.spawn(|| report(Duration::from_millis(200)));
            std::thread::sleep(Duration::from_millis(50));
            subscribe(2);
            report(Duration::ZERO);
        });

        // Assert
        assert_eq!(gauge.into_inner(), 2);
    }

    /// A negative zero would reach admin clients as `-0.0`.
    #[test]
    fn should_report_a_positive_zero_rate_before_any_publish() {
        // Arrange
        let model = AdminReadModel::new();

        // Act
        let rate = model.publishes_per_minute(None);

        // Assert
        assert_eq!(rate.to_bits(), 0.0_f64.to_bits());
    }
}
