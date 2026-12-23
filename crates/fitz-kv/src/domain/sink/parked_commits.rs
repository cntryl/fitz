//! COMMIT, including those that wait for storage memory.
//!
//! The family's thread cannot wait for memory itself. The ROLLBACK or the
//! expiry that frees it would then wait behind the COMMIT. A parked commit
//! keeps its write lock but no open transaction, whose snapshot could hold the
//! very memory it waits for.

use super::state::KvFamilyRuntime;
use crate::domain::actor::KvCommit;
use crate::domain::store::{DetachedWrites, KvTransaction, ADMISSION_PROBE};
use crate::domain::{KvDropScope, KvError, KvResponse};
use fitz_core::runtime::{ClientFrameMeta, DeliveryError, Envelope};
use std::time::{Duration, Instant};

/// Longest a COMMIT waits for storage memory before the client is told to
/// repeat its transaction.
const PARK_LIMIT: Duration = Duration::from_secs(30);

/// Longest a retry waits for storage to report room. Another one follows soon.
const RETRY_PROBE: Duration = Duration::from_millis(25);

/// Longest one pass spends on parked commits before other requests get a turn.
const RETRY_PASS_LIMIT: Duration = Duration::from_millis(50);

/// Whom to answer, and since when that client has been waiting.
#[derive(Clone, Copy)]
pub(super) struct KvReply {
    pub(super) meta: ClientFrameMeta,
    pub(super) request_started: Instant,
    pub(super) operation_started: Instant,
}

pub(super) struct KvParkedCommit {
    envelope: Envelope,
    reply: KvReply,
    pub(super) tx_id: u64,
    commit: KvCommit,
    writes: DetachedWrites,
    give_up_at: Instant,
}

impl KvParkedCommit {
    pub(super) const fn session_id(&self) -> u64 {
        self.reply.meta.session_id
    }

    #[cfg(test)]
    pub(super) fn give_up_now_for_tests(&mut self) {
        self.give_up_at = Instant::now();
    }
}

impl KvFamilyRuntime<'_> {
    /// Commit a transaction that its session has handed over, or park it.
    pub(super) fn commit_or_park(
        &mut self,
        envelope: &Envelope,
        reply: KvReply,
        tx_id: u64,
        commit: KvCommit,
        tx: KvTransaction,
    ) -> Result<(), DeliveryError> {
        // Storage without room for a parked commit has none for this one either.
        let admitted = if self.core.parked_commits.is_empty() {
            tx.is_admitted(ADMISSION_PROBE)
        } else {
            Ok(false)
        };
        let result = match admitted {
            Ok(true) => self
                .actor_for_session(reply.meta.session_id, "commit")
                .finish_commit(&commit, tx),
            Ok(false) => match tx.detach() {
                Ok(Some(writes)) => {
                    self.core.parked_commits.push_back(KvParkedCommit {
                        envelope: envelope.clone_for_deferred_reply(),
                        reply,
                        tx_id,
                        commit,
                        writes,
                        give_up_at: Instant::now() + PARK_LIMIT,
                    });
                    // That may already have freed all the memory it needs.
                    self.core.retry_parked_commits = true;
                    return Ok(());
                }
                Ok(None) => Err(KvError::Aborted(
                    "storage has no memory for a transaction of this size".to_string(),
                )),
                Err(error) => Err(KvError::Aborted(error.to_string())),
            },
            Err(error) => Err(KvError::Aborted(error.to_string())),
        };
        self.answer_commit(envelope, reply, tx_id, &commit, result)
    }

    /// Submit parked commits, oldest first, while storage has room for them.
    pub(super) fn retry_parked_commits(&mut self) {
        let started = Instant::now();
        while started.elapsed() < RETRY_PASS_LIMIT {
            let Some(parked) = self.core.parked_commits.pop_front() else {
                break;
            };
            let result = self.retry_parked_commit(&parked);
            if matches!(result, Err(KvError::Busy(_))) && started < parked.give_up_at {
                self.core.parked_commits.push_front(parked);
                break;
            }
            let _operation = parked.envelope.enter_operation();
            if let Err(error) = self.answer_commit(
                &parked.envelope,
                parked.reply,
                parked.tx_id,
                &parked.commit,
                result,
            ) {
                tracing::warn!(domain = "kv", error = %error, "KV answer to a parked COMMIT was not delivered");
            }
        }
        self.core.retry_parked_commits = false;
    }

    /// Returns [`KvError::Busy`] when the commit has to keep waiting.
    fn retry_parked_commit(&mut self, parked: &KvParkedCommit) -> Result<(), KvError> {
        let store = &self.core.store;
        let has_room = store.has_write_room(parked.commit.column_family, RETRY_PROBE);
        // An error here says nothing about the commit, which was not submitted.
        if !has_room.unwrap_or(false) {
            return Err(KvError::Busy(
                "storage had no memory for it in time".to_string(),
            ));
        }
        let tx = store
            .reattach(&parked.writes)
            .map_err(|error| KvError::Aborted(error.to_string()))?;
        self.actor_for_session(parked.session_id(), "commit")
            .finish_commit(&parked.commit, tx)
    }

    /// End a transaction with the outcome of its commit and tell its client.
    fn answer_commit(
        &mut self,
        envelope: &Envelope,
        reply: KvReply,
        tx_id: u64,
        commit: &KvCommit,
        result: Result<(), KvError>,
    ) -> Result<(), DeliveryError> {
        let session_id = reply.meta.session_id;
        let resource = self.forget_transaction(session_id, tx_id);
        self.repair_inventory_after_operation(session_id);
        if let Err(error) = result.map_err(KvError::aborted) {
            self.counter_inc("fitz_kv_commits_failed_total");
            self.close_scope_if_unsettled(&error, KvDropScope::of_resource(&commit.scope));
            return self.route_kv_response(
                envelope,
                reply.meta,
                &KvResponse::Error { error },
                reply.request_started,
            );
        }
        if let Some(resource) = resource.filter(|_| commit.mutation_count > 0) {
            self.record_write_latency(&resource, reply.operation_started);
            self.route_kv_notification(&resource, commit.mutation_count);
        }
        self.route_kv_response(
            envelope,
            reply.meta,
            &KvResponse::CommitOk,
            reply.request_started,
        )
    }
}
