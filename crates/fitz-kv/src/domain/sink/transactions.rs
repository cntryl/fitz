//! BEGIN, ROLLBACK, data operations, and the end of a transaction.

use super::locks::{KvResourceLockKey, KvResourceLockOwner};
use super::parked_commits::KvReply;
use super::state::KvFamilyRuntime;
use crate::domain::{KvDropScope, KvError, KvMessage, KvResourceScope, KvResponse, TxMode};
use fitz_core::runtime::{DeliveryError, Envelope};
use std::time::Instant;

impl KvFamilyRuntime<'_> {
    pub(super) fn handle_actor_operation_frame(
        &mut self,
        envelope: &Envelope,
        reply: KvReply,
        received_at: Instant,
        message: KvMessage,
    ) -> Result<(), DeliveryError> {
        let session_id = reply.meta.session_id;
        if !matches!(
            message,
            KvMessage::Begin {
                mode: TxMode::ReadWrite,
                ..
            }
        ) {
            self.expire_idle_transactions_for_session(session_id, received_at);
        }

        let response = match message {
            KvMessage::Begin { scope, mode } => {
                self.begin_transaction(session_id, scope, mode, received_at)
            }
            KvMessage::Commit {
                tx_id,
                scope,
                persistence,
            } => {
                let actor = self.actor_for_session(session_id, "commit");
                match actor.take_for_commit(tx_id, &scope, persistence) {
                    Ok((commit, tx)) => {
                        return self.commit_or_park(envelope, reply, tx_id, commit, tx);
                    }
                    Err(error) => KvResponse::Error { error },
                }
            }
            message => self.handle_transaction_operation(reply, message),
        };
        self.repair_inventory_after_operation(session_id);
        if matches!(
            &response,
            KvResponse::Error {
                error: KvError::InvalidTxId,
            }
        ) {
            self.counter_inc("fitz_kv_invalid_transaction_rejects_total");
        }

        let route_result =
            self.route_kv_response(envelope, reply.meta, &response, reply.request_started);
        if let (Err(_), KvResponse::BeginOk { tx_id }) = (&route_result, response) {
            self.roll_back_transaction(session_id, tx_id);
        }
        route_result
    }

    /// Run a request that needs nothing but its session's actor.
    fn handle_transaction_operation(&mut self, reply: KvReply, message: KvMessage) -> KvResponse {
        let session_id = reply.meta.session_id;
        let tx_id = message.tx_id();
        let response = self
            .actor_for_session(session_id, "other operation")
            .handle(message);
        match (&response, tx_id) {
            (KvResponse::RollbackOk, Some(tx_id)) => {
                self.counter_inc("fitz_kv_rollbacks_total");
                self.forget_transaction(session_id, tx_id);
            }
            (KvResponse::GetResult { .. } | KvResponse::ScanResult { .. }, Some(tx_id)) => {
                if let Some(resource_key) = self.resource_key_for_tx(session_id, tx_id) {
                    self.record_read_latency(&resource_key, reply.operation_started);
                }
            }
            _ => {}
        }
        response
    }

    fn begin_transaction(
        &mut self,
        session_id: u64,
        scope: KvResourceScope,
        mode: TxMode,
        received_at: Instant,
    ) -> KvResponse {
        let resource = KvResourceLockKey::from_scope(&scope);
        if mode == TxMode::ReadWrite {
            self.expire_resource_lock_if_idle(&resource, received_at);
            let admitted = self
                .ensure_resource_unlocked(session_id, &resource)
                .and_then(|()| self.ensure_scope_settled(&KvDropScope::of_resource(&scope)));
            if let Err(error) = admitted {
                return KvResponse::Error { error };
            }
        }

        let actor = self.actor_for_session(session_id, "begin");
        let response = actor.handle(KvMessage::Begin { scope, mode });
        let KvResponse::BeginOk { tx_id } = response else {
            return response;
        };
        if let Some(activity) = actor.activity_for_tx(tx_id).cloned() {
            let key = resource.transaction_key(session_id, tx_id);
            self.core
                .projection
                .publish_transaction(key, mode, activity);
        }
        if mode == TxMode::ReadWrite {
            self.core
                .resource_locks
                .insert(resource.clone(), KvResourceLockOwner { session_id, tx_id });
        }
        self.core
            .active_transactions
            .open(session_id, tx_id, resource, self.core.metrics.as_ref());
        response
    }

    pub(super) fn expire_idle_transactions_for_session(&mut self, session_id: u64, now: Instant) {
        let ttl = self.core.idle_transaction_ttl;
        let idle: Vec<_> = self
            .core
            .actors
            .get(&session_id)
            .map(|actor| actor.idle_transactions(now, ttl).collect())
            .unwrap_or_default();
        for tx_id in idle {
            self.roll_back_transaction(session_id, tx_id);
        }
    }

    /// End a transaction that its client did not end itself.
    pub(super) fn roll_back_transaction(&mut self, session_id: u64, tx_id: u64) {
        if let Some(actor) = self.core.actors.get_mut(&session_id) {
            actor.rollback_transaction(tx_id);
        }
        self.forget_transaction(session_id, tx_id);
    }

    /// Release what the family holds for a transaction that has ended, and
    /// return the resource it was bound to.
    pub(super) fn forget_transaction(
        &mut self,
        session_id: u64,
        tx_id: u64,
    ) -> Option<KvResourceLockKey> {
        let resource =
            self.core
                .active_transactions
                .close(session_id, tx_id, self.core.metrics.as_ref())?;
        self.release_resource_lock(&resource, session_id, tx_id);
        self.core
            .projection
            .withdraw_transaction(&resource.transaction_key(session_id, tx_id));
        self.core.retry_parked_commits = true;
        Some(resource)
    }

    fn resource_key_for_tx(&self, session_id: u64, tx_id: u64) -> Option<KvResourceLockKey> {
        self.core
            .actors
            .get(&session_id)
            .and_then(|actor| actor.resource_scope_for_tx(tx_id))
            .map(|scope| KvResourceLockKey::from_scope(&scope))
    }
}
