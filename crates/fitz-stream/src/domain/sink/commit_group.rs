//! Prepare and finalize on the owning family actor. Only an immutable batch
//! and the storage adapter cross the worker boundary.
use super::model::StreamResourceScope;
use super::model::{StreamDomainCommand, StreamFamilyRuntime, StreamFamilyState};
use super::session_owners::StreamSessionOwner;
use super::storage_workers::StorageWorkers;
use crate::domain::actor::PendingSessionCommit;
use crate::domain::protocol::StreamWriteMode;
use crate::domain::store::{GroupCommitItem, StreamStoreError};
use crate::domain::{StreamClientError, StreamClientResponseBody};
use fitz_core::runtime::{ClientFrameMeta, Envelope, FamilyActorIngress};

/// Upper bound on COMMITs sharing one storage transaction.
const MAX_GROUP_COMMITS: usize = 64;

pub(super) struct StagedCommit {
    envelope: Envelope,
    meta: ClientFrameMeta,
    request_started: Option<std::time::Instant>,
    session_id: u64,
    owner: StreamSessionOwner,
    pending: PendingSessionCommit,
    mode: StreamWriteMode,
    staged_at: std::time::Instant,
}

pub(super) type DeliveryReply = fitz_core::runtime::reply_wait::DeliveryReply;

#[derive(Default)]
pub(super) struct CommitGroup {
    pub(super) ingress: Option<FamilyActorIngress<StreamDomainCommand>>,
    /// The delivery reply of the envelope being handled.
    pub(super) delivery_reply: Option<DeliveryReply>,
    pub(super) workers: Option<StorageWorkers>,
    pub(super) busy: bool,
    pub(super) dropping: Option<crate::domain::StreamDropScope>,
    pub(super) resuming: Option<(u64, [u8; 16])>,
    pub(super) deferred: std::collections::VecDeque<super::deferral::Deferred>,
    pub(super) active: Vec<StreamResourceScope>,
    active_replies: Vec<Option<DeliveryReply>>,
    replies: Vec<Option<DeliveryReply>>,
    staged: Vec<StagedCommit>,
    staged_bytes: usize,
    /// Messages still to handle before the staged group must be flushed.
    flush_budget: usize,
}

impl CommitGroup {
    pub(super) fn with_ingress(
        ingress: FamilyActorIngress<StreamDomainCommand>,
        workers: StorageWorkers,
    ) -> Self {
        Self {
            ingress: Some(ingress),
            workers: Some(workers),
            ..Self::default()
        }
    }

    pub(super) fn conflicts(&self, key: &StreamResourceScope) -> bool {
        self.active.contains(key) || self.staged.iter().any(|item| item.owner.key == *key)
    }

    pub(super) fn staged(&self) -> bool {
        !self.staged.is_empty()
    }

    pub(super) fn fits(&self, mode: StreamWriteMode, bytes: usize, limit: usize) -> bool {
        self.staged.is_empty()
            || (mode == StreamWriteMode::Sync
                && self.staged[0].mode == mode
                && self.staged.len() < MAX_GROUP_COMMITS
                && self.staged_bytes.saturating_add(bytes) <= limit)
    }
}

/// The span a group commit runs in. A span made for the group ends with it.
struct CommitSpan {
    entered: tracing::span::EnteredSpan,
    grouped: bool,
}

impl Drop for CommitSpan {
    fn drop(&mut self) {
        if self.grouped {
            fitz_core::observability::operation::end_span(&self.entered);
        }
    }
}

/// Enter the span the shared storage commit belongs under. One staged request
/// keeps its own span. Several get a `fitz.commit_group` span beneath the
/// first traced request, linked to and from every other one.
fn enter_commit_span(staged: &[StagedCommit]) -> Option<CommitSpan> {
    let mut spans = Vec::new();
    for staged in staged {
        if let Some(operation) = staged.envelope.operation() {
            operation.record_commit_queue_wait(staged.staged_at.elapsed());
            spans.extend(operation.span());
        }
    }
    let first = spans.first()?;
    if staged.len() == 1 {
        return Some(CommitSpan {
            entered: first.clone().entered(),
            grouped: false,
        });
    }
    let group = tracing::info_span!(
        target: fitz_core::observability::OPERATION_SPAN_TARGET,
        parent: first,
        "fitz.commit_group",
        fitz.commit_group.requests = staged.len(),
    );
    for other in &spans[1..] {
        group.follows_from(other);
        other.follows_from(&group);
    }
    Some(CommitSpan {
        entered: group.entered(),
        grouped: true,
    })
}

impl StreamFamilyRuntime {
    /// Validate and take the session once. Its owner remains indexed until finalization.
    pub(super) fn commit_or_stage(
        &mut self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        request_started: Option<std::time::Instant>,
        session_id: u64,
        mode: StreamWriteMode,
        expected_write_count: Option<u64>,
    ) -> Option<(StreamClientResponseBody, bool)> {
        let mode = self.core.resolve_write_mode(mode);

        let Some(owner) =
            self.core
                .session_owner_for(meta.session_id, meta.route_family, session_id)
        else {
            self.flush_staged_commits();
            return Some((
                StreamFamilyState::stream_error_response(StreamStoreError::SessionNotFound),
                false,
            ));
        };
        let actor = self
            .core
            .actors
            .get_mut(&owner.key)
            .expect("session owner references a live Stream actor");
        let pending = match actor.take_commit(meta.session_id, session_id, expected_write_count) {
            Ok(pending) => pending,
            Err(error) => {
                self.flush_staged_commits();
                let outcome = self
                    .core
                    .complete_commit_operation(&owner, session_id, Err(error));
                return Some(self.apply_commit_outcome(outcome));
            }
        };
        let waiting = self
            .commit_group
            .ingress
            .as_ref()
            .map_or(0, |ingress| ingress.queued_len(self.core.family));
        if self.commit_group.staged.is_empty() {
            self.commit_group.flush_budget = waiting + 1;
        }
        self.commit_group.staged_bytes += pending.staged_bytes();
        self.commit_group
            .replies
            .push(self.commit_group.delivery_reply.take());
        self.commit_group.staged.push(StagedCommit {
            envelope: envelope.clone_for_deferred_reply(),
            meta,
            request_started,
            session_id,
            owner,
            pending,
            mode,
            staged_at: std::time::Instant::now(),
        });
        None
    }

    /// Count one handled message and flush once the work that was waiting at
    /// staging time is done, or nothing else is queued.
    pub(super) fn after_command(&mut self) {
        if self.commit_group.staged.is_empty() {
            return;
        }
        self.commit_group.flush_budget = self.commit_group.flush_budget.saturating_sub(1);
        let idle = self
            .commit_group
            .ingress
            .as_ref()
            .is_none_or(|ingress| ingress.queued_len(self.core.family) == 0);
        if idle
            || self.commit_group.staged.len() == MAX_GROUP_COMMITS
            || self.commit_group.flush_budget == 0
        {
            self.flush_staged_commits();
        }
    }

    pub(super) fn flush_staged_commits(&mut self) {
        if self.commit_group.busy || self.commit_group.staged.is_empty() {
            return;
        }
        let staged = std::mem::take(&mut self.commit_group.staged);
        self.commit_group.staged_bytes = 0;
        self.commit_group.active = staged.iter().map(|item| item.owner.key.clone()).collect();
        self.commit_group.active_replies = std::mem::take(&mut self.commit_group.replies);
        let store = self.core.stream_store.clone();
        let family = self.core.family.as_u64();
        let captured = store.capture_frontiers(
            family,
            staged
                .iter()
                .map(|item| (item.owner.key.realm.as_str(), item.owner.key.area.as_str())),
        );
        self.persist(move || {
            let results = match captured {
                Ok(()) => persist_group(&store, &staged),
                Err(error) => vec![Err(error); staged.len()],
            };
            Box::new(move |state| {
                store.release_frontiers(family);
                state.finish_group(staged, results);
            })
        });
    }

    fn finish_group(
        &mut self,
        staged: Vec<StagedCommit>,
        results: Vec<Result<crate::domain::store::CommitResponse, String>>,
    ) {
        self.commit_group.active.clear();
        let replies = std::mem::take(&mut self.commit_group.active_replies);
        for ((staged, result), reply) in staged.into_iter().zip(results).zip(replies) {
            let closed = staged
                .envelope
                .is_closed_session_work(staged.meta.session_id);
            if let (true, Err(error)) = (closed, &result) {
                self.core.recount_after_failed_commit(error);
                self.core
                    .counter_inc("fitz_stream_append_sessions_ended_total");
                let key = &staged.owner.key;
                // The COMMIT had taken the session, so its cleanup left the range.
                if let Some(actor) = self.core.actors.remove(key) {
                    actor.release_global_range();
                }
                self.core.session_owners.remove(staged.session_id);
                self.core.recheck_commit_scopes(&key.realm, &key.area);
                self.core.mark_admin_snapshot_dirty();
                if let Some(reply) = reply {
                    reply.send(Ok(()));
                }
                continue;
            }
            let checkpoints = result.as_ref().ok().and_then(|commit| commit.checkpoints);
            let commit_result = self
                .core
                .actors
                .get_mut(&staged.owner.key)
                .expect("staged commit keeps its Stream actor")
                .finish_commit(staged.pending, result)
                .map_err(StreamClientError::from_message);
            let mut outcome = self.core.complete_commit_operation(
                &staged.owner,
                staged.session_id,
                commit_result,
            );
            if let Some((_, commit)) = &mut outcome.committed {
                commit.checkpoints = checkpoints;
            }
            let (response, admin_dirty) = self.apply_commit_outcome(outcome);
            if admin_dirty {
                self.core.mark_committed_admin_snapshot_dirty();
            }
            if !closed {
                self.core.route_operation_response(
                    &staged.envelope,
                    staged.meta,
                    staged.request_started,
                    false,
                    &response,
                    None,
                );
            }
            if let Some(reply) = reply {
                reply.send(Ok(()));
            }
        }
        self.core.dispatch_ready_notifications();
        self.service_watermark_timers();
    }
}

fn persist_group(
    store: &crate::domain::StreamStore,
    staged: &[StagedCommit],
) -> Vec<Result<crate::domain::store::CommitResponse, String>> {
    let _span = enter_commit_span(staged);
    let mut selected = Vec::new();
    let mut results = Vec::with_capacity(staged.len());
    for item in staged {
        if item.envelope.is_closed_session_work(item.meta.session_id) {
            results.push(Err("session closed before storage submission".into()));
        } else {
            let key = &item.owner.key;
            let (params, drop_fence) = item.pending.params(
                key.family.as_u64(),
                &key.realm,
                &key.area,
                &key.resource,
                item.mode,
            );
            selected.push((
                results.len(),
                GroupCommitItem {
                    params,
                    trace_contexts: item.pending.trace_contexts(),
                    drop_fence,
                },
            ));
            results.push(Err("missing commit result".into()));
        }
    }
    let (indices, items): (Vec<_>, Vec<_>) = selected.into_iter().unzip();
    for (index, result) in indices.into_iter().zip(store.commit_records_group(&items)) {
        results[index] = result;
    }
    results
}
