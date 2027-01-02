//! COMMIT and its answer.
//!
//! Storage keeps a commit that it has no room for and applies it later, without
//! the transaction's snapshot, which could hold the very memory it waits for.
//! The family's thread does not wait for that: the ROLLBACK or the expiry that
//! frees the memory would then wait behind the COMMIT.

use super::state::KvFamilyRuntime;
use crate::domain::actor::{KvCommit, KvEstimate};
use crate::domain::store::{KvTransaction, ADMISSION_PROBE};
use crate::domain::{KvActor, KvDropScope, KvError, KvResponse};
use fitz_core::runtime::{ClientFrameMeta, DeliveryError, Envelope};
use std::time::{Duration, Instant};

/// Longest a COMMIT waits for a place in storage and for storage memory before
/// the client is told to repeat its transaction.
pub(super) const ADMISSION_LIMIT: Duration = Duration::from_secs(30);

/// Whom to answer, and since when that client has been waiting.
#[derive(Clone, Copy)]
pub(super) struct KvReply {
    pub(super) meta: ClientFrameMeta,
    pub(super) request_started: Instant,
    pub(super) operation_started: Instant,
}

/// A COMMIT that is answered later, because storage still works on it.
pub(super) struct KvCommitRequest {
    pub(super) envelope: Envelope,
    pub(super) reply: KvReply,
    pub(super) tx_id: u64,
    pub(super) commit: KvCommit,
}

impl KvCommitRequest {
    fn new(envelope: &Envelope, reply: KvReply, tx_id: u64, commit: KvCommit) -> Self {
        Self {
            envelope: envelope.clone_for_deferred_reply(),
            reply,
            tx_id,
            commit,
        }
    }
}

impl KvFamilyRuntime<'_> {
    /// Commit a transaction that its session has handed over. The answer comes
    /// later when storage needs longer than the other requests should wait.
    pub(super) fn commit_transaction(
        &mut self,
        envelope: &Envelope,
        reply: KvReply,
        tx_id: u64,
        commit: KvCommit,
        tx: KvTransaction,
    ) -> Result<(), DeliveryError> {
        if !commit.is_read_only() && self.core.open_commits.is_full() {
            let request = KvCommitRequest::new(envelope, reply, tx_id, commit);
            let submit_by = Instant::now() + self.core.admission_limit;
            self.core.open_commits.queue(request, tx, submit_by);
            return Ok(());
        }
        // Storage applies the commits of a family in order, so this one is not
        // faster than an earlier one that already took too long.
        let patience = if commit.waits_for_cloud() || self.core.open_commits.has_slow_one() {
            Duration::ZERO
        } else {
            ADMISSION_PROBE
        };
        let result = KvActor::submit_commit(&commit, tx, self.core.admission_limit);
        let result = match result.map(|mut submitted| (submitted.wait_for(patience), submitted)) {
            Ok((Some(result), _)) => result,
            Ok((None, submitted)) => {
                let request = KvCommitRequest::new(envelope, reply, tx_id, commit);
                self.answer_when_stored(request, submitted);
                return Ok(());
            }
            Err(error) => Err(error),
        };
        let result = result.map(|()| KvActor::update_estimate(&self.core.store, &commit));
        self.answer_commit(envelope, reply, tx_id, &commit, result)
    }

    /// Answer a COMMIT that was not answered while its request was delivered.
    pub(super) fn answer_request(
        &mut self,
        request: &KvCommitRequest,
        result: Result<(), KvError>,
    ) {
        let _operation = request.envelope.enter_operation();
        let resource = KvDropScope::of_resource(&request.commit.scope);
        self.core.open_commits.forget_cloud_commit(&resource);
        let result = result.map(|()| KvActor::update_estimate(&self.core.store, &request.commit));
        if let Err(error) = self.answer_commit(
            &request.envelope,
            request.reply,
            request.tx_id,
            &request.commit,
            result,
        ) {
            tracing::warn!(domain = "kv", error = %error, "KV answer to a delayed COMMIT was not delivered");
        }
    }

    /// End a transaction with the outcome of its commit and tell its client.
    fn answer_commit(
        &mut self,
        envelope: &Envelope,
        reply: KvReply,
        tx_id: u64,
        commit: &KvCommit,
        result: Result<KvEstimate, KvError>,
    ) -> Result<(), DeliveryError> {
        let session_id = reply.meta.session_id;
        if result.is_ok() && commit.mutation_count > 0 {
            if let Some(activity) = &self.core.activity {
                activity.record(commit.mutation_count, 0);
            }
        }
        if matches!(result, Ok(KvEstimate::NeedsRepair)) {
            self.keep_inventory_repair(commit.column_family, commit.scope.clone());
        }
        let resource = self.forget_transaction(session_id, tx_id);
        self.repair_inventory_after_operation(session_id);
        let response = if let Err(error) = result.map_err(KvError::aborted) {
            if matches!(&error, KvError::OutcomeUnknown(_)) {
                if let Some(activity) = &self.core.activity {
                    activity.interrupt();
                }
            }
            self.counter_inc("fitz_kv_commits_failed_total");
            self.close_scope_if_unsettled(&error, KvDropScope::of_resource(&commit.scope));
            KvResponse::Error { error }
        } else {
            if let Some(resource) = resource.filter(|_| commit.mutation_count > 0) {
                self.record_write_latency(&resource, reply.operation_started);
                self.route_kv_notification(&resource, commit.mutation_count);
            }
            KvResponse::CommitOk
        };
        // The session may end before its cleanup command reaches the family.
        if envelope.is_closed_session_work(session_id) {
            return Ok(());
        }
        self.route_kv_response(envelope, reply.meta, &response, reply.request_started)
    }
}
