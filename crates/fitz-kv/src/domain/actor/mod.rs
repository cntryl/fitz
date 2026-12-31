//! KV transaction state machine over Midge.
//!
//! Committed values are durable according to the transaction write policy.
//! Open transaction handles and uncommitted mutations are session-scoped,
//! broker-local state and disappear on cleanup or restart.

use std::collections::HashMap;
use std::sync::Arc;

use crate::control::admin::KvTransactionActivity;
use crate::prelude::Actor;
use fitz_core::runtime::actor::Context;

use super::protocol::{KvMessage, KvResourceScope, KvResponse, TxMode};

mod get_batch;
mod introspection;
mod inventory_delta;
mod mutations;
mod scan;
mod snapshot;
mod transaction_access;
mod transactions;

use inventory_delta::KvInventoryDelta;
#[cfg(test)]
use scan::MAX_SCAN_ITEMS;
pub(crate) use transactions::{KvCommit, KvEstimate};

#[cfg(test)]
use super::protocol::{KvError, ScanQuery};
#[cfg(test)]
use bytes::Bytes;

/// One live transaction bound to a single KV resource.
struct ActiveKvTx {
    scope: KvResourceScope,
    scoped_prefix: Vec<u8>,
    column_family: u32,
    tx: super::store::KvTransaction,
    mode: TxMode,
    mutation_count: u64,
    activity: Arc<KvTransactionActivity>,
    inventory_delta: KvInventoryDelta,
}

/// Session-scoped KV transaction state.
pub struct KvActor {
    store: super::store::KvStore,
    cloud_persistence: bool,
    max_message_bytes: usize,
    transactions: HashMap<u64, ActiveKvTx>,
    next_tx_id: u64,
    /// Resources whose post-commit inventory estimate update failed; the sink
    /// drains these and retries marking the estimate incomplete.
    inventory_repairs: Vec<(u32, KvResourceScope)>,
}

impl KvActor {
    #[must_use]
    #[allow(private_bounds)]
    pub fn new(store: impl Into<super::store::KvStore>) -> Self {
        Self {
            store: store.into(),
            cloud_persistence: false,
            max_message_bytes: fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
            transactions: HashMap::new(),
            next_tx_id: 1,
            inventory_repairs: Vec::new(),
        }
    }

    pub fn handle(&mut self, message: KvMessage) -> KvResponse {
        let tx_id = message.tx_id();
        let ends_transaction = matches!(
            message,
            KvMessage::Commit { .. } | KvMessage::Rollback { .. }
        );
        let response = self.run(message);
        if let Some(tx_id) = tx_id {
            let accepted = !matches!(response, KvResponse::Error { .. });
            self.finish_request(tx_id, accepted && !ends_transaction);
        }
        response
    }

    /// The client of an open transaction is quiet from now on.
    fn finish_request(&self, tx_id: u64, ran_operation: bool) {
        if let Some(active) = self.transactions.get(&tx_id) {
            active.activity.finish_request(ran_operation);
        }
    }

    fn run(&mut self, message: KvMessage) -> KvResponse {
        match message {
            KvMessage::GetBatch {
                route_family,
                items,
            } => self.handle_get_batch(route_family, &items),
            KvMessage::Begin { scope, mode } => self.handle_begin(scope, mode),
            KvMessage::Commit {
                tx_id,
                scope,
                persistence,
            } => self.handle_commit(tx_id, &scope, persistence),
            KvMessage::Rollback { tx_id, scope } => self.handle_rollback(tx_id, &scope),
            KvMessage::Get { tx_id, scope, key } => self.handle_get(tx_id, &scope, &key),
            KvMessage::Put {
                tx_id,
                scope,
                key,
                value,
            } => self.handle_put(tx_id, &scope, &key, &value),
            KvMessage::Insert {
                tx_id,
                scope,
                key,
                value,
            } => self.handle_insert(tx_id, &scope, &key, &value),
            KvMessage::Delete { tx_id, scope, key } => self.handle_delete(tx_id, &scope, &key),
            KvMessage::DeleteRange {
                tx_id,
                scope,
                start,
                end,
            } => self.handle_delete_range(tx_id, &scope, &start, &end),
            KvMessage::Scan {
                tx_id,
                scope,
                query,
            } => self.handle_scan(tx_id, &scope, &query),
        }
    }

    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.max_message_bytes = max_message_bytes;
        self
    }
}

impl Actor for KvActor {
    type Message = KvMessage;

    fn receive(&mut self, message: Self::Message, context: &mut Context<Self>) {
        let response = self.handle(message);
        let _ = context.reply(response);
    }
}

#[cfg(test)]
mod tests;
