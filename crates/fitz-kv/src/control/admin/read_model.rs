use super::activity::KvTransactionActivity;
use super::model::KvTransaction;
use fitz_core::projection::ResourceIdentity;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Orders rows by resource. A transaction id is only unique within its session.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct KvTransactionKey {
    pub(crate) resource: ResourceIdentity,
    pub(crate) session_id: u64,
    pub(crate) tx_id: u64,
}

impl KvTransactionKey {
    /// Sorts before every transaction on `resource`.
    fn first_on(resource: ResourceIdentity) -> Self {
        Self {
            resource,
            session_id: 0,
            tx_id: 0,
        }
    }
}

/// One listed transaction: what BEGIN fixed, and the figures that still change.
struct KvTransactionRow {
    begun: KvTransaction,
    /// Absent in fixtures, which carry their figures in `begun`.
    activity: Option<Arc<KvTransactionActivity>>,
}

impl KvTransactionRow {
    fn read(&self) -> KvTransaction {
        let mut row = self.begun.clone();
        if let Some(activity) = &self.activity {
            activity.apply_to(&mut row);
        }
        row
    }
}

/// Open KV transactions as admins see them.
#[derive(Default)]
pub struct AdminReadModel {
    pub activity: fitz_core::observability::activity::Activity,
    transactions: RwLock<BTreeMap<KvTransactionKey, KvTransactionRow>>,
}

impl AdminReadModel {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// List a transaction. Its session actor keeps `activity` current.
    pub(crate) fn publish_transaction(
        &self,
        key: KvTransactionKey,
        begun: KvTransaction,
        activity: Arc<KvTransactionActivity>,
    ) {
        let activity = Some(activity);
        self.transactions
            .write()
            .insert(key, KvTransactionRow { begun, activity });
    }

    pub(crate) fn withdraw_transaction(&self, key: &KvTransactionKey) {
        self.transactions.write().remove(key);
    }

    pub fn kv_transactions(&self, realm: Option<&str>) -> Vec<KvTransaction> {
        self.transactions
            .read()
            .iter()
            .filter(|(key, _)| realm.is_none_or(|realm| key.resource.1 == realm))
            .map(|(_, row)| row.read())
            .collect()
    }

    /// Up to `limit` transactions, from one family or all.
    pub fn transaction_page(&self, family: Option<u64>, limit: usize) -> Vec<KvTransaction> {
        let start = (
            family.unwrap_or(0),
            String::new(),
            String::new(),
            String::new(),
        );
        self.rows_from(start, limit, |resource| {
            family.is_none_or(|family| resource.0 == family)
        })
    }

    /// The transactions with `tx_id` among the first `max` of one family, and
    /// whether there are more to examine. Only those are copied.
    pub fn transactions_with_id(
        &self,
        family: u64,
        tx_id: u64,
        max: usize,
    ) -> (Vec<KvTransaction>, bool) {
        let start = (family, String::new(), String::new(), String::new());
        let transactions = self.transactions.read();
        let mut examined = transactions
            .range(KvTransactionKey::first_on(start)..)
            .take_while(|(key, _)| key.resource.0 == family);
        let found = examined
            .by_ref()
            .take(max)
            .filter(|(key, _)| key.tx_id == tx_id)
            .map(|(_, row)| row.read())
            .collect();
        (found, examined.next().is_some())
    }

    /// Up to `limit` transactions that are open on one resource.
    pub fn transactions_on(&self, resource: &ResourceIdentity, limit: usize) -> Vec<KvTransaction> {
        self.rows_from(resource.clone(), limit, |candidate| candidate == resource)
    }

    /// Up to `limit` resources with an open transaction, from `start` on, while
    /// `within` accepts them.
    pub fn resources_from(
        &self,
        start: &ResourceIdentity,
        limit: usize,
        within: impl Fn(&ResourceIdentity) -> bool,
    ) -> Vec<ResourceIdentity> {
        let transactions = self.transactions.read();
        let mut resources = Vec::<ResourceIdentity>::new();
        let rows = transactions.range(KvTransactionKey::first_on(start.clone())..);
        for (key, _) in rows.take_while(|(key, _)| within(&key.resource)) {
            if resources.last() == Some(&key.resource) {
                continue;
            }
            if resources.len() == limit {
                break;
            }
            resources.push(key.resource.clone());
        }
        resources
    }

    /// Read-write transactions come first, then read-only ones, each in resource
    /// order. Many readers must not push a writer off a bounded page, because
    /// diagnostics look for writers there.
    fn rows_from(
        &self,
        start: ResourceIdentity,
        limit: usize,
        within: impl Fn(&ResourceIdentity) -> bool,
    ) -> Vec<KvTransaction> {
        let transactions = self.transactions.read();
        let start = KvTransactionKey::first_on(start);
        let rows = |read_write: bool| {
            transactions
                .range(start.clone()..)
                .take_while(|(key, _)| within(&key.resource))
                .map(|(_, row)| row)
                .filter(move |row| row.begun.is_read_write() == read_write)
        };
        rows(true)
            .chain(rows(false))
            .take(limit)
            .map(KvTransactionRow::read)
            .collect()
    }
}

/// Fixtures list transactions in their admin form, without an actor to own them.
#[cfg(any(test, feature = "test-support"))]
impl AdminReadModel {
    pub fn replace_kv_transactions(&self, transactions: Vec<KvTransaction>) {
        self.transactions.write().clear();
        for transaction in transactions {
            self.upsert_kv_transaction(transaction);
        }
    }

    pub fn upsert_kv_transaction(&self, begun: KvTransaction) {
        let session_id = session_of(&begun.mode).unwrap_or(0);
        self.remove_kv_transaction(session_id, begun.tx_id);
        let key = KvTransactionKey {
            resource: (
                begun.route_family,
                begun.realm.clone(),
                begun.area.clone(),
                begun.resource.clone(),
            ),
            session_id,
            tx_id: begun.tx_id,
        };
        let activity = None;
        self.transactions
            .write()
            .insert(key, KvTransactionRow { begun, activity });
    }

    pub fn remove_kv_transaction(&self, session_id: u64, tx_id: u64) {
        self.transactions
            .write()
            .retain(|key, _| key.session_id != session_id || key.tx_id != tx_id);
    }

    pub fn remove_kv_transactions_for_session(&self, session_id: u64) {
        self.transactions
            .write()
            .retain(|key, _| key.session_id != session_id);
    }

    pub fn kv_transaction_count(&self) -> usize {
        self.transactions.read().len()
    }

    pub fn kv_transaction_count_for_resource(
        &self,
        route_family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> usize {
        let resource = (
            route_family,
            realm.to_string(),
            area.to_string(),
            resource.to_string(),
        );
        self.transactions_on(&resource, usize::MAX).len()
    }
}

/// The session id in a mode such as `session:7:readwrite`.
#[cfg(any(test, feature = "test-support"))]
fn session_of(mode: &str) -> Option<u64> {
    mode.strip_prefix("session:")?
        .split(':')
        .next()?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::TxMode;

    fn identity(family: u64, resource: &str) -> ResourceIdentity {
        let [realm, area, resource] = ["acme", "app", resource].map(str::to_string);
        (family, realm, area, resource)
    }

    fn model(rows: &[(u64, &str, u64)]) -> Arc<AdminReadModel> {
        let model = AdminReadModel::new();
        for (family, resource, session) in rows {
            model.upsert_kv_transaction(KvTransaction::snapshot(
                *family,
                1,
                *session,
                "acme",
                "app",
                resource,
                "2026-12-01T00:00:00Z",
            ));
        }
        model
    }

    #[test]
    fn should_page_transactions_within_the_requested_family_or_resource() {
        // Arrange
        let model = model(&[(1, "a", 1), (1, "a", 2), (1, "b", 3), (2, "a", 4)]);
        let sessions = |rows: Vec<KvTransaction>| {
            rows.into_iter()
                .filter_map(|row| session_of(&row.mode))
                .collect::<Vec<_>>()
        };

        // Act
        let family = sessions(model.transaction_page(Some(1), 9));
        let limited = sessions(model.transaction_page(None, 2));
        let resource = sessions(model.transactions_on(&identity(1, "a"), 9));

        // Assert
        assert_eq!(family, [1, 2, 3]);
        assert_eq!(limited, [1, 2]);
        assert_eq!(resource, [1, 2]);
    }

    #[test]
    fn should_keep_a_writer_on_the_page_when_readers_fill_it() {
        // Arrange
        let model = model(&[(1, "a", 9)]);
        for session_id in 1..=3 {
            let key = KvTransactionKey {
                resource: identity(1, "a"),
                session_id,
                tx_id: 1,
            };
            let reader = KvTransaction::begun(&key, TxMode::ReadOnly);
            model.upsert_kv_transaction(reader);
        }

        // Act
        let pages = [
            model.transaction_page(None, 2),
            model.transactions_on(&identity(1, "a"), 2),
        ];

        // Assert
        for page in pages {
            let listed: Vec<_> = page.iter().map(|row| row.mode.as_str()).collect();
            assert_eq!(listed, ["session:9:readwrite", "session:1:readonly"]);
        }
    }

    #[test]
    fn should_name_each_resource_once_when_it_has_several_transactions() {
        // Arrange
        let model = model(&[(1, "a", 1), (1, "a", 2), (1, "b", 3), (2, "a", 4)]);

        // Act
        let family = model.resources_from(&identity(1, "a"), 9, |key| key.0 == 1);
        let limited = model.resources_from(&identity(1, "a"), 1, |_| true);
        let resumed = model.resources_from(&identity(1, "b"), 9, |_| true);

        // Assert
        assert_eq!(family, [identity(1, "a"), identity(1, "b")]);
        assert_eq!(limited, [identity(1, "a")]);
        assert_eq!(resumed, [identity(1, "b"), identity(2, "a")]);
    }

    #[test]
    fn should_read_live_figures_when_a_transaction_is_listed() {
        // Arrange
        let model = AdminReadModel::new();
        let activity = Arc::new(KvTransactionActivity::started_now());
        let begun = KvTransaction::snapshot(1, 1, 7, "acme", "app", "a", "2026-12-01T00:00:00Z");
        let key = KvTransactionKey {
            resource: identity(1, "a"),
            session_id: 7,
            tx_id: 1,
        };
        model.publish_transaction(key.clone(), begun, activity.clone());
        activity.finish_request(true);
        activity.finish_request(false);
        activity.age_for_tests(std::time::Duration::from_secs(301));

        // Act
        let listed = model.kv_transactions(Some("acme"));
        model.withdraw_transaction(&key);
        let remaining = model.kv_transactions(None);

        // Assert
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].operations_count, 1);
        assert!(listed[0].idle_seconds >= 301);
        assert!(remaining.is_empty());
    }
}
