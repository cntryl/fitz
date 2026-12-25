//! Family group commit: Sync COMMITs that arrive while other work is already
//! waiting in the family's mailbox share one storage commit.
//!
//! A COMMIT is staged only when more messages are queued behind it. Staged
//! commits are flushed before any message that could observe them: anything
//! other than BEGIN, APPEND or COMMIT from a client session and for a
//! resource with no staged commit. Every reply, read, watermark and
//! notification therefore sees the state that one-at-a-time commits produce,
//! and each client's responses keep their request order.

use super::model::{StreamDomainCommand, StreamFamilyRuntime, StreamFamilyState};
use super::session_owners::StreamSessionOwner;
use crate::domain::actor::PendingSessionCommit;
use crate::domain::protocol::{StreamMessage, StreamWriteMode};
use crate::domain::store::{GroupCommitItem, StreamStoreError};
use crate::domain::{StreamClientError, StreamClientFrame, StreamClientResponseBody};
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
    /// Sent after the commit, so a family actor that stops or panics first
    /// drops it and ingress reports the delivery as it does for queued work.
    delivery_reply: Option<DeliveryReply>,
    staged_at: std::time::Instant,
}

pub(super) type DeliveryReply =
    crossbeam_channel::Sender<Result<(), fitz_core::runtime::DeliveryError>>;

#[derive(Default)]
pub(super) struct CommitGroup {
    pub(super) ingress: Option<FamilyActorIngress<StreamDomainCommand>>,
    /// The delivery reply of the envelope being handled.
    pub(super) delivery_reply: Option<DeliveryReply>,
    staged: Vec<StagedCommit>,
    staged_bytes: usize,
    /// Messages still to handle before the staged group must be flushed.
    flush_budget: usize,
}

impl CommitGroup {
    pub(super) fn with_ingress(ingress: FamilyActorIngress<StreamDomainCommand>) -> Self {
        Self {
            ingress: Some(ingress),
            ..Self::default()
        }
    }

    /// Whether a staged commit is for `owner`'s resource or, when
    /// `same_session` is set, from the same client session. A COMMIT may join
    /// its session's group because replies keep staging order; a BEGIN or
    /// APPEND would answer ahead of the staged COMMIT.
    fn stages(
        &self,
        client_session_id: u64,
        owner: Option<&StreamSessionOwner>,
        same_session: bool,
    ) -> bool {
        self.staged.iter().any(|staged| {
            (same_session && staged.meta.session_id == client_session_id)
                || owner.is_some_and(|owner| owner.key == staged.owner.key)
        })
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
    /// Take the batch once, before choosing a direct or grouped commit. A
    /// staged commit answers later. Flush earlier commits before an error reply.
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
        if mode != StreamWriteMode::Sync {
            self.flush_staged_commits();
        }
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
        if mode != StreamWriteMode::Sync || (waiting == 0 && self.commit_group.staged.is_empty()) {
            let result = actor
                .commit_pending(pending, mode)
                .map_err(StreamClientError::from_message);
            let outcome = self
                .core
                .complete_commit_operation(&owner, session_id, result);
            return Some(self.apply_commit_outcome(outcome));
        }
        let limit = self.core.stream_store.batch_limits().max_batch_bytes;
        if self.commit_group.staged.len() >= MAX_GROUP_COMMITS
            || self.commit_group.staged_bytes + pending.staged_bytes() > limit
        {
            self.flush_staged_commits();
        }
        if self.commit_group.staged.is_empty() {
            self.commit_group.flush_budget = waiting + 1;
        }
        self.commit_group.staged_bytes += pending.staged_bytes();
        self.commit_group.staged.push(StagedCommit {
            envelope: envelope.clone_for_deferred_reply(),
            meta,
            request_started,
            session_id,
            owner,
            pending,
            delivery_reply: self.commit_group.delivery_reply.take(),
            staged_at: std::time::Instant::now(),
        });
        None
    }

    /// Flush staged commits before `envelope` unless it is a BEGIN, APPEND or
    /// COMMIT that cannot observe them.
    pub(super) fn flush_staged_commits_before(&mut self, envelope: &Envelope) {
        if self.commit_group.staged.is_empty() {
            return;
        }
        let groupable = super::model::StreamFamilyState::request_from_envelope(envelope)
            .is_some_and(|request| {
                let meta = request.meta;
                if meta.route_family != *envelope.destination().family()
                    || envelope
                        .source()
                        .is_some_and(|source| *source.family() != meta.route_family)
                {
                    return false;
                }
                let (owner, same_session) = match request.frame {
                    Ok(StreamClientFrame::Op(StreamMessage::Begin {
                        family_id, route, ..
                    })) if family_id == meta.route_family => (
                        super::model::StreamFamilyState::actor_key_for_route(family_id, &route)
                            .ok()
                            .map(|key| StreamSessionOwner {
                                key,
                                owner_session_id: meta.session_id,
                            }),
                        true,
                    ),
                    Ok(StreamClientFrame::Op(StreamMessage::Append { session_id, .. })) => (
                        self.core
                            .session_owner_for(meta.session_id, meta.route_family, session_id),
                        true,
                    ),
                    Ok(StreamClientFrame::Op(StreamMessage::Commit { session_id, .. })) => (
                        self.core
                            .session_owner_for(meta.session_id, meta.route_family, session_id),
                        false,
                    ),
                    _ => return false,
                };
                // An unknown session or route answers at once with an error.
                owner.is_some_and(|owner| {
                    !self
                        .commit_group
                        .stages(meta.session_id, Some(&owner), same_session)
                })
            });
        if !groupable {
            self.flush_staged_commits();
        }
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
        if idle || self.commit_group.flush_budget == 0 {
            self.flush_staged_commits();
        }
    }

    /// Commit every staged COMMIT in one storage transaction where possible,
    /// then reply to each in staging order.
    pub(super) fn flush_staged_commits(&mut self) {
        if self.commit_group.staged.is_empty() {
            return;
        }
        let staged = std::mem::take(&mut self.commit_group.staged);
        self.commit_group.staged_bytes = 0;
        let results = {
            let items: Vec<GroupCommitItem<'_>> = staged
                .iter()
                .map(|staged| {
                    let (params, drop_fence) = self
                        .core
                        .actors
                        .get(&staged.owner.key)
                        .expect("staged commit keeps its Stream actor")
                        .commit_params(&staged.pending, StreamWriteMode::Sync);
                    GroupCommitItem {
                        params,
                        trace_contexts: staged.pending.trace_contexts(),
                        drop_fence,
                    }
                })
                .collect();
            let _commit_span = enter_commit_span(&staged);
            self.core.stream_store.commit_records_group(&items)
        };
        for (staged, result) in staged.into_iter().zip(results) {
            let commit_result = self
                .core
                .actors
                .get_mut(&staged.owner.key)
                .expect("staged commit keeps its Stream actor")
                .finish_commit(staged.pending, result)
                .map_err(StreamClientError::from_message);
            let outcome = self.core.complete_commit_operation(
                &staged.owner,
                staged.session_id,
                commit_result,
            );
            let (response, admin_dirty) = self.apply_commit_outcome(outcome);
            if admin_dirty {
                self.core.mark_committed_admin_snapshot_dirty();
            }
            self.core.route_operation_response(
                &staged.envelope,
                staged.meta,
                staged.request_started,
                false,
                &response,
                None,
            );
            if let Some(reply) = staged.delivery_reply {
                let _ = reply.send(Ok(()));
            }
        }
        self.core.dispatch_ready_notifications();
        self.service_watermark_timers();
    }
}
