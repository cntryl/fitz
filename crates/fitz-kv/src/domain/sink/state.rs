//! KV domain sink state for session-scoped transaction dispatch.
//
// Committed KV writes flow straight to Midge and persist according to the
// `WriteOptions` selected when the transaction commits. Active `tx_id`
// handles, resource locks, and admin snapshot entries are separate live
// in-memory state owned by the current broker process. `cleanup_session`
// intentionally discards that state on disconnect, and broker restart clears
// it wholesale instead of attempting transaction recovery.

use super::commands::KvDomainCommand;
use super::deferral::KvDeferredRequests;
use super::locks::{KvResourceLockKey, KvResourceLockOwner};
use super::open_commits::KvOpenCommits;
use super::unsettled_writes::KvUnsettledWrites;
use super::waiting_requests::KvWaitingRequests;
use fitz_core::runtime::{CleanedUpSessions, LastAnswer, Router};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

/// Domain-owned cross-family transaction index for gauges and admin inventory.
/// Gauge writes share the same lock as mutations so concurrent families cannot
/// publish an older count after a newer one.
#[derive(Default)]
pub(super) struct KvActiveTransactions {
    by_transaction: parking_lot::Mutex<HashMap<(u64, u64), KvResourceLockKey>>,
}

impl KvActiveTransactions {
    #[cfg(test)]
    pub(super) fn lock_for_tests(
        &self,
    ) -> parking_lot::MutexGuard<'_, HashMap<(u64, u64), KvResourceLockKey>> {
        self.by_transaction.lock()
    }

    pub(super) fn open(
        &self,
        session_id: u64,
        tx_id: u64,
        resource: KvResourceLockKey,
        metrics: Option<&crate::domain::metrics::KvMetrics>,
    ) {
        let mut active = self.by_transaction.lock();
        active.insert((session_id, tx_id), resource);
        if let Some(metrics) = metrics {
            metrics.set_active_transactions(active.len());
        }
    }

    /// Returns the resource of the transaction unless it was already closed.
    pub(super) fn close(
        &self,
        session_id: u64,
        tx_id: u64,
        metrics: Option<&crate::domain::metrics::KvMetrics>,
    ) -> Option<KvResourceLockKey> {
        let mut active = self.by_transaction.lock();
        let resource = active.remove(&(session_id, tx_id));
        if let Some(metrics) = metrics {
            metrics.set_active_transactions(active.len());
        }
        resource
    }

    pub(super) fn count(&self) -> usize {
        self.by_transaction.lock().len()
    }

    pub(super) fn count_for_resource(&self, resource_key: &KvResourceLockKey) -> usize {
        self.by_transaction
            .lock()
            .values()
            .filter(|active_key| *active_key == resource_key)
            .count()
    }

    pub(super) fn refresh_gauge(&self, metrics: &crate::domain::metrics::KvMetrics) {
        let active = self.by_transaction.lock();
        metrics.set_active_transactions(active.len());
    }
}

pub(super) struct KvFamilyState {
    pub(super) activity: Option<fitz_core::observability::activity::Writer>,
    pub(super) store: crate::domain::store::KvStore,
    pub(super) actors: HashMap<u64, crate::domain::KvActor>,
    pub(super) resource_locks: HashMap<KvResourceLockKey, KvResourceLockOwner>,
    pub(super) open_commits: KvOpenCommits,
    /// Longest a COMMIT waits for a place in storage and for storage memory.
    pub(super) admission_limit: std::time::Duration,
    /// Longest to wait for open commits when the family stops.
    pub(super) stop_limit: std::time::Duration,
    /// When all families stop waiting, once one of them has started to.
    pub(super) stop_deadline: Arc<OnceLock<std::time::Instant>>,
    pub(super) deferred_requests: KvDeferredRequests,
    pub(super) unsettled_writes: Arc<KvUnsettledWrites>,
    pub(super) waiting_requests: Arc<KvWaitingRequests>,
    pub(super) watch_registries: HashMap<u64, crate::domain::watch_registry::KvWatchRegistry>,
    pub(super) cleaned_up_sessions: CleanedUpSessions,
    pub(super) router: Arc<Router>,
    pub(super) projection: Arc<crate::domain::admin_projection::KvAdminProjection>,
    pub(super) active_transactions: Arc<KvActiveTransactions>,
    pub(super) metrics: Option<crate::domain::metrics::KvMetrics>,
    pub(super) sync_write_policy: fitz_storage::domains::WritePolicy,
    pub(super) buffered_write_policy: fitz_storage::domains::WritePolicy,
    pub(super) idle_transaction_ttl: std::time::Duration,
    pub(super) max_message_bytes: usize,
    /// Resources whose inventory estimate must be re-flagged for rescan.
    pub(super) pending_inventory_repairs:
        HashMap<KvResourceLockKey, (u32, crate::domain::KvResourceScope)>,
    /// Earliest time the next repair retry may run after a failed attempt.
    pub(super) next_inventory_repair_at: Option<std::time::Instant>,
}

pub(super) struct KvFamilyRuntime<'a> {
    pub(super) core: &'a mut KvFamilyState,
}

#[derive(Clone)]
pub(super) struct KvDomainConfig {
    pub(super) store: crate::domain::store::KvStore,
    pub(super) router: Arc<Router>,
    pub(super) last_answer: Arc<LastAnswer>,
    pub(super) projection: Arc<crate::domain::admin_projection::KvAdminProjection>,
    pub(super) active_transactions: Arc<KvActiveTransactions>,
    pub(super) unsettled_writes: Arc<KvUnsettledWrites>,
    pub(super) waiting_requests: Arc<KvWaitingRequests>,
    /// The open commits that each family may have.
    pub(super) commit_places: usize,
    pub(super) stop_deadline: Arc<OnceLock<std::time::Instant>>,
    pub(super) metrics: Option<crate::domain::metrics::KvMetrics>,
    pub(super) sync_write_policy: fitz_storage::domains::WritePolicy,
    pub(super) buffered_write_policy: fitz_storage::domains::WritePolicy,
    pub(super) idle_transaction_ttl: std::time::Duration,
    pub(super) max_message_bytes: usize,
}

pub struct KvDomain {
    pub(super) family_runtime: fitz_core::runtime::FamilyActorPoolRuntime<KvDomainCommand>,
    pub(super) route_families: Vec<fitz_core::runtime::routing::RouteFamily>,
    pub(super) active: Arc<std::sync::atomic::AtomicBool>,
    /// One flag per route family, set while its maintenance is queued or running.
    pub(super) maintenance_taken: Vec<Arc<std::sync::atomic::AtomicBool>>,
    pub(super) config: KvDomainConfig,
}
