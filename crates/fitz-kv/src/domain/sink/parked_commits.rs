//! COMMIT, including those that wait for storage memory.
//!
//! The family's thread cannot wait for memory itself. The ROLLBACK or the
//! expiry that frees it would then wait behind the COMMIT. A parked commit
//! keeps its write lock but no open transaction, whose snapshot could hold the
//! very memory it waits for.

use super::cloud_commits::KvCloudRequest;
use super::state::KvFamilyRuntime;
use crate::domain::actor::KvCommit;
use crate::domain::store::{DetachedWrites, KvTransaction, ADMISSION_PROBE, MAX_DETACHED_BYTES};
use crate::domain::{KvDropScope, KvError, KvResponse};
use fitz_core::runtime::{ClientFrameMeta, DeliveryError, Envelope};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Longest a COMMIT waits for storage memory before the client is told to
/// repeat its transaction.
const PARK_LIMIT: Duration = Duration::from_secs(30);

/// Longest a retry waits for storage to report room. Another one follows soon.
const RETRY_PROBE: Duration = Duration::from_millis(25);

/// Rest after a retry that found no room, so that the family spends most of
/// its time on requests, one of which may free the memory.
const RETRY_PAUSE: Duration = Duration::from_millis(100);

/// Longest one pass submits parked commits before other requests get a turn.
const RETRY_PASS_LIMIT: Duration = Duration::from_millis(50);

/// Whom to answer, and since when that client has been waiting.
#[derive(Clone, Copy)]
pub(super) struct KvReply {
    pub(super) meta: ClientFrameMeta,
    pub(super) request_started: Instant,
    pub(super) operation_started: Instant,
}

/// A COMMIT that is answered later, because it waits or runs elsewhere.
pub(super) struct KvCommitRequest {
    pub(super) envelope: Envelope,
    pub(super) reply: KvReply,
    pub(super) tx_id: u64,
    pub(super) commit: Arc<KvCommit>,
}

pub(super) struct KvParkedCommit {
    pub(super) request: KvCommitRequest,
    writes: DetachedWrites,
    give_up_at: Instant,
}

/// The commits of one family that wait for storage memory, oldest first.
#[derive(Default)]
pub(super) struct KvParkedCommits {
    waiting: VecDeque<Arc<KvParkedCommit>>,
    /// The commit that a retry works on. One that is still here after the retry
    /// was interrupted by a failure of the family.
    in_retry: Option<Arc<KvParkedCommit>>,
    /// Set after a retry that found no room.
    paused_until: Option<Instant>,
}

impl KvParkedCommit {
    pub(super) const fn bytes(&self) -> usize {
        self.writes.bytes()
    }

    pub(super) fn gives_up(&self) -> bool {
        self.give_up_at <= Instant::now()
    }
}

impl KvParkedCommits {
    fn retry_is_due(&self) -> bool {
        !self.waiting.is_empty()
            && self
                .paused_until
                .is_none_or(|until| until <= Instant::now())
    }

    /// Bytes that may still be parked. They are the broker's own memory, which
    /// storage does not count, so the family's commits share one allowance.
    /// `running` is what those that now run on cloud storage still keep.
    fn free_bytes(&self, running: usize) -> usize {
        let parked = self.waiting.iter().map(|commit| commit.writes.bytes());
        MAX_DETACHED_BYTES.saturating_sub(parked.sum::<usize>() + running)
    }

    /// Take back a commit for which storage had no room after all.
    pub(super) fn park_again(&mut self, parked: Arc<KvParkedCommit>) {
        self.waiting.push_front(parked);
        self.paused_until = Some(Instant::now() + RETRY_PAUSE);
    }

    /// Discard what a session has parked, and return its transactions.
    pub(super) fn discard_session(&mut self, session_id: u64) -> Vec<u64> {
        let mut discarded = Vec::new();
        self.waiting.retain(|parked| {
            let keep = parked.request.reply.meta.session_id != session_id;
            if !keep {
                discarded.push(parked.request.tx_id);
            }
            keep
        });
        discarded
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.waiting.len()
    }

    #[cfg(test)]
    pub(super) fn give_up_now_for_tests(&mut self) {
        for parked in &mut self.waiting {
            Arc::get_mut(parked)
                .expect("no retry is running")
                .give_up_at = Instant::now();
        }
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
        let admitted = if self.core.parked_commits.waiting.is_empty() || !tx.has_writes() {
            tx.is_admitted(ADMISSION_PROBE)
        } else {
            Ok(false)
        };
        let result = match admitted {
            Ok(true) if commit.waits_for_cloud() && tx.has_writes() => {
                let request = KvCommitRequest {
                    envelope: envelope.clone_for_deferred_reply(),
                    reply,
                    tx_id,
                    commit: Arc::new(commit),
                };
                self.submit_to_cloud(KvCloudRequest::Direct(Box::new(request)), tx);
                return Ok(());
            }
            Ok(true) => self
                .actor_for_session(reply.meta.session_id, "commit")
                .finish_commit(&commit, tx),
            Ok(false) => match tx.detach(self.free_parking_bytes()) {
                Ok(Some(writes)) => {
                    let parked = Arc::new(KvParkedCommit {
                        request: KvCommitRequest {
                            envelope: envelope.clone_for_deferred_reply(),
                            reply,
                            tx_id,
                            commit: Arc::new(commit),
                        },
                        writes,
                        give_up_at: Instant::now() + PARK_LIMIT,
                    });
                    self.core.parked_commits.waiting.push_back(parked);
                    // Closing its transaction may already have freed all the
                    // memory it needs. The retry after this request finds out.
                    return Ok(());
                }
                Ok(None) => Err(KvError::Aborted(
                    "storage has no memory for it, and it is too large to wait".to_string(),
                )),
                Err(error) => Err(KvError::Aborted(error.to_string())),
            },
            Err(error) => Err(KvError::Aborted(error.to_string())),
        };
        self.answer_commit(envelope, reply, tx_id, &commit, result)
    }

    fn free_parking_bytes(&self) -> usize {
        let running = self.core.cloud_commits.parked_bytes();
        self.core.parked_commits.free_bytes(running)
    }

    /// Submit parked commits, oldest first, while storage has room for them.
    /// Runs after every request, because each one may have freed the memory.
    pub(super) fn retry_parked_commits(&mut self) {
        if !self.core.parked_commits.retry_is_due() {
            return;
        }
        let started = Instant::now();
        let mut has_room = true;
        while !has_room || started.elapsed() < RETRY_PASS_LIMIT {
            if has_room && self.core.cloud_commits.is_full() {
                break;
            }
            let Some(parked) = self.core.parked_commits.waiting.pop_front() else {
                break;
            };
            self.core.parked_commits.in_retry = Some(parked.clone());
            let gives_up = parked.give_up_at <= started;
            // Before giving up, wait long enough to tell slow storage from full.
            let probe = if gives_up {
                ADMISSION_PROBE
            } else {
                RETRY_PROBE
            };
            let result = if has_room {
                self.retry_parked_commit(&parked, probe).transpose()
            } else {
                Some(Err(no_room()))
            };
            let Some(result) = result else {
                // It runs elsewhere now, and is answered when it ends.
                self.core.parked_commits.in_retry = None;
                continue;
            };
            if matches!(result, Err(KvError::Busy(_))) {
                has_room = false;
                if !gives_up {
                    self.core.parked_commits.in_retry = None;
                    self.core.parked_commits.park_again(parked);
                    break;
                }
            }
            self.answer_request(&parked.request, result);
            self.core.parked_commits.in_retry = None;
        }
    }

    /// Returns `None` when the commit now runs on a thread of its own, and
    /// [`KvError::Busy`] when nothing was submitted for lack of memory.
    fn retry_parked_commit(
        &mut self,
        parked: &Arc<KvParkedCommit>,
        probe: Duration,
    ) -> Result<Option<()>, KvError> {
        let commit = &parked.request.commit;
        let store = &self.core.store;
        let has_room = store.has_write_room(commit.column_family, probe);
        // An error here says nothing about the commit, which was not submitted.
        if !has_room.unwrap_or(false) {
            return Err(no_room());
        }
        let tx = store
            .reattach(&parked.writes)
            .map_err(|error| KvError::Aborted(error.to_string()))?;
        if commit.waits_for_cloud() {
            self.submit_to_cloud(KvCloudRequest::Parked(parked.clone()), tx);
            return Ok(None);
        }
        self.actor_for_session(parked.request.reply.meta.session_id, "commit")
            .finish_commit(commit, tx)
            .map(Some)
    }

    /// Give up on every parked commit, because the family stops serving.
    pub(super) fn abort_parked_commits(&mut self) {
        if let Some(interrupted) = self.core.parked_commits.in_retry.take() {
            let failed = KvError::BackendError("the broker failed during the commit".to_string());
            let unknown = KvError::OutcomeUnknown(Box::new(failed));
            self.answer_request(&interrupted.request, Err(unknown));
        }
        while let Some(parked) = self.core.parked_commits.waiting.pop_front() {
            let stopped = KvError::Aborted("the broker stopped before it could commit".to_string());
            self.answer_request(&parked.request, Err(stopped));
        }
    }

    /// Answer a COMMIT that was not answered while its request was delivered.
    pub(super) fn answer_request(
        &mut self,
        request: &KvCommitRequest,
        result: Result<(), KvError>,
    ) {
        let _operation = request.envelope.enter_operation();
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
        result: Result<(), KvError>,
    ) -> Result<(), DeliveryError> {
        let session_id = reply.meta.session_id;
        if result.is_ok() && commit.mutation_count > 0 {
            if let Some(activity) = &self.core.activity {
                activity.record(commit.mutation_count, 0);
            }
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

fn no_room() -> KvError {
    KvError::Busy("storage had no memory for it in time".to_string())
}
