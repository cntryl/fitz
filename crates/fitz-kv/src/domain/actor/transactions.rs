//! Transaction creation, completion, rollback, and idle expiry.

use super::{ActiveKvTx, KvActor, KvInventoryDelta};
use crate::control::admin::KvTransactionActivity;
use crate::domain::key_layout;
use crate::domain::store::{KvStore, KvTransaction, SubmittedCommit};
use crate::domain::{KvError, KvResourceScope, KvResponse, TxMode};
use fitz_core::auth::validate_realm_format;
use std::sync::Arc;
use std::time::Duration;

/// Longest a COMMIT waits for storage memory when it is run on the actor
/// itself. A family serves other requests meanwhile.
const DIRECT_ADMISSION_LIMIT: Duration = Duration::from_secs(30);

/// Whether the inventory estimate followed a stored commit.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum KvEstimate {
    Updated,
    NeedsRepair,
}

/// What COMMIT needs besides the writes themselves.
pub(crate) struct KvCommit {
    pub(crate) scope: KvResourceScope,
    /// Write operations that the transaction accepted.
    pub(crate) mutation_count: u64,
    pub(crate) column_family: u32,
    inventory_delta: KvInventoryDelta,
    write_policy: fitz_storage::domains::WritePolicy,
    mode: TxMode,
}

impl KvCommit {
    /// Whether storage has nothing to do for it.
    pub(crate) const fn is_read_only(&self) -> bool {
        matches!(self.mode, TxMode::ReadOnly)
    }

    /// Whether storage answers only after a round trip to the cloud provider.
    pub(crate) const fn waits_for_cloud(&self) -> bool {
        matches!(
            self.write_policy,
            fitz_storage::domains::WritePolicy::CloudStrict
        )
    }
}

impl KvActor {
    pub(crate) fn with_write_policies(
        mut self,
        sync: fitz_storage::domains::WritePolicy,
        buffered: fitz_storage::domains::WritePolicy,
    ) -> Self {
        self.cloud_persistence = sync.is_cloud() || buffered.is_cloud();
        self
    }

    pub(super) fn handle_begin(&mut self, scope: KvResourceScope, mode: TxMode) -> KvResponse {
        if validate_realm_format(&scope.realm).is_err() {
            return KvResponse::Error {
                error: KvError::InvalidRealm,
            };
        }

        let Ok(column_family) = key_layout::resolve_column_family(scope.route_family) else {
            return KvResponse::Error {
                error: KvError::InvalidRouteFamily,
            };
        };
        let Some(next_tx_id) = self.next_tx_id.checked_add(1) else {
            return KvResponse::Error {
                error: KvError::InvalidRequest("transaction ID space exhausted".to_string()),
            };
        };

        match self.store.begin(column_family, mode) {
            Ok(tx) => {
                let tx_id = self.next_tx_id;
                self.next_tx_id = next_tx_id;
                let scoped_prefix =
                    key_layout::realm_resource_prefix(&scope.realm, &scope.area, &scope.resource);
                self.transactions.insert(
                    tx_id,
                    ActiveKvTx {
                        scope,
                        scoped_prefix,
                        column_family,
                        tx,
                        mode,
                        mutation_count: 0,
                        activity: Arc::new(KvTransactionActivity::started_now()),
                        inventory_delta: KvInventoryDelta::default(),
                    },
                );
                KvResponse::BeginOk { tx_id }
            }
            Err(error) => KvResponse::Error { error },
        }
    }

    pub(super) fn handle_commit(
        &mut self,
        tx_id: u64,
        scope: &KvResourceScope,
        persistence: fitz_storage::domains::CommitPersistence,
    ) -> KvResponse {
        let committed = self
            .take_for_commit(tx_id, scope, persistence, None)
            .and_then(|(commit, tx)| {
                Self::submit_commit(&commit, tx, DIRECT_ADMISSION_LIMIT)
                    .and_then(SubmittedCommit::wait)
                    .map_err(KvError::aborted)?;
                if Self::update_estimate(&self.store, &commit) == KvEstimate::NeedsRepair {
                    self.inventory_repairs
                        .push((commit.column_family, commit.scope));
                }
                Ok(())
            });
        match committed {
            Ok(()) => KvResponse::CommitOk,
            Err(error) => KvResponse::Error { error },
        }
    }

    /// Take a transaction out of the session, so that no later request reaches
    /// it. It then either commits or ends.
    ///
    /// # Errors
    ///
    /// Returns an error, and keeps the transaction, when the request does not
    /// match one that is open.
    pub(crate) fn take_for_commit(
        &mut self,
        tx_id: u64,
        scope: &KvResourceScope,
        persistence: fitz_storage::domains::CommitPersistence,
        expected_write_count: Option<u64>,
    ) -> Result<(KvCommit, KvTransaction), KvError> {
        let taken = self.take_transaction(tx_id, scope, expected_write_count);
        if taken.is_err() {
            self.finish_request(tx_id, false);
        }
        let active = taken?;
        let commit = KvCommit {
            scope: active.scope,
            mutation_count: active.mutation_count,
            column_family: active.column_family,
            inventory_delta: active.inventory_delta,
            write_policy: persistence.storage_policy(self.cloud_persistence),
            mode: active.mode,
        };
        Ok((commit, active.tx))
    }

    fn take_transaction(
        &mut self,
        tx_id: u64,
        scope: &KvResourceScope,
        expected_write_count: Option<u64>,
    ) -> Result<ActiveKvTx, KvError> {
        let active = self.transactions.get(&tx_id).ok_or(KvError::InvalidTxId)?;
        Self::validate_operation_scope(active, scope)?;
        if let Some(expected) = expected_write_count.filter(|&n| n != active.mutation_count) {
            return Err(KvError::WriteCountMismatch {
                expected,
                accepted: active.mutation_count,
            });
        }
        self.transactions.remove(&tx_id).ok_or(KvError::InvalidTxId)
    }

    /// Hand the writes in `tx` to storage, which waits up to `limit` for room.
    ///
    /// # Errors
    ///
    /// Returns [`KvError::Busy`] or [`KvError::Aborted`] when the client can
    /// repeat the transaction, [`KvError::OutcomeUnknown`] when it may still be
    /// applied, and otherwise the reason why storage refused it.
    pub(crate) fn submit_commit(
        commit: &KvCommit,
        mut tx: KvTransaction,
        limit: Duration,
    ) -> Result<SubmittedCommit, KvError> {
        if !commit.inventory_delta.is_empty() {
            Self::stage_outdated_estimate(&mut tx, &commit.scope)
                .map_err(|error| KvError::Aborted(error.to_string()))?;
        }
        tx.submit(commit.write_policy, limit)
    }

    /// Let the inventory estimate follow a stored commit. It needs nothing of
    /// the session, so it can run on any thread.
    pub(crate) fn update_estimate(store: &KvStore, commit: &KvCommit) -> KvEstimate {
        #[cfg(test)]
        Self::panic_after_data_commit_if_requested_for_tests();

        if let Err(error) = Self::apply_inventory_delta(
            store,
            commit.column_family,
            &commit.scope,
            &commit.inventory_delta,
            Self::inventory_write_policy(commit.write_policy),
        ) {
            tracing::warn!(
                ?error,
                scope = %commit.scope.realm,
                resource = %commit.scope.resource,
                "KV inventory estimate update failed after successful data commit; queued a repair that marks the estimate for rescan"
            );
            return KvEstimate::NeedsRepair;
        }
        KvEstimate::Updated
    }

    pub(super) fn handle_rollback(&mut self, tx_id: u64, scope: &KvResourceScope) -> KvResponse {
        match self.take_transaction(tx_id, scope, None) {
            Ok(_) => KvResponse::RollbackOk,
            Err(error) => KvResponse::Error { error },
        }
    }

    pub(crate) fn rollback_transaction(&mut self, tx_id: u64) {
        self.transactions.remove(&tx_id);
    }
}
