//! Read-only crate-internal views over live transaction state.

use super::KvActor;
use crate::control::admin::KvTransactionActivity;
use crate::domain::KvResourceScope;
use fitz_core::runtime::routing::RouteFamily;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Named transaction data used only by actor-state regression tests.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct KvTransactionSnapshot {
    pub(crate) tx_id: u64,
    pub(crate) scope: KvResourceScope,
}

impl KvActor {
    pub(crate) fn transaction_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.transactions.keys().copied()
    }

    /// Transactions whose client had been quiet for at least `ttl` at `now`.
    pub(crate) fn idle_transactions(
        &self,
        now: Instant,
        ttl: Duration,
    ) -> impl Iterator<Item = u64> + '_ {
        self.transactions
            .iter()
            .filter(move |(_, tx)| tx.activity.idle_for(now) >= ttl)
            .map(|(tx_id, _)| *tx_id)
    }

    #[must_use]
    pub(crate) fn activity_for_tx(&self, tx_id: u64) -> Option<&Arc<KvTransactionActivity>> {
        self.transactions.get(&tx_id).map(|tx| &tx.activity)
    }

    #[must_use]
    pub(crate) fn route_family_for_tx(&self, tx_id: u64) -> Option<RouteFamily> {
        let tx = self.transactions.get(&tx_id)?;
        Some(tx.scope.route_family)
    }

    #[must_use]
    pub(crate) fn resource_scope_for_tx(&self, tx_id: u64) -> Option<KvResourceScope> {
        self.transactions.get(&tx_id).map(|tx| tx.scope.clone())
    }

    #[must_use]
    #[cfg(test)]
    pub(crate) fn active_transaction_snapshots(&self) -> Vec<KvTransactionSnapshot> {
        self.transactions
            .iter()
            .map(|(tx_id, tx)| KvTransactionSnapshot {
                tx_id: *tx_id,
                scope: tx.scope.clone(),
            })
            .collect()
    }

    #[must_use]
    #[cfg(test)]
    pub(crate) fn transaction_count(&self) -> usize {
        self.transactions.len()
    }
}
