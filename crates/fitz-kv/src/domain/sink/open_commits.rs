//! COMMITs that storage still works on.
//!
//! One takes long when storage has no room for it, or when it needs a round trip
//! to the cloud provider. A thread of its own waits for the outcome, so that the
//! family serves other requests and other commits meanwhile. The family keeps
//! everything else: the write lock until the commit has ended, and the answer.
//! Requests that start on a resource with a cloud commit wait, see
//! [`super::deferral`].

use super::commands::KvDomainCommand;
use super::commits::KvCommitRequest;
use super::state::KvFamilyRuntime;
use crate::domain::actor::KvEstimate;
use crate::domain::store::SubmittedCommit;
use crate::domain::{KvActor, KvDropScope, KvError};
use crossbeam_channel::{unbounded, Receiver, Sender};
use fitz_core::observability::operation::Operation;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{FamilyActorIngress, FamilyActorLane};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::{Duration, Instant};

/// Most threads of one family that wait for commits. The outcome of further
/// ones is looked at when one of them ends.
pub(super) const MAX_THREADS: usize = 16;

/// Longest a family that stops waits for the outcome of its commits.
pub(super) const STOP_LIMIT: Duration = Duration::from_secs(10);

type Ended = (u64, Result<KvEstimate, KvError>);

/// Lets a commit's thread tell the family that a result is there.
#[derive(Clone)]
pub(super) struct KvFamilyWaker {
    ingress: FamilyActorIngress<KvDomainCommand>,
    family: RouteFamily,
}

impl KvFamilyWaker {
    pub(super) const fn new(
        ingress: FamilyActorIngress<KvDomainCommand>,
        family: RouteFamily,
    ) -> Self {
        Self { ingress, family }
    }

    fn wake(&self) {
        // A full lane needs no further command: the family looks for results
        // before each one that waits there.
        let _ = self.ingress.try_enqueue(
            self.family,
            FamilyActorLane::Control,
            KvDomainCommand::CommitEnded,
        );
    }
}

struct KvOpenCommit {
    id: u64,
    request: KvCommitRequest,
    /// Present until a thread waits for it.
    unwatched: Option<SubmittedCommit>,
}

/// The open commits of one family, oldest first.
pub(super) struct KvOpenCommits {
    commits: Vec<KvOpenCommit>,
    last_id: u64,
    ended: (Sender<Ended>, Receiver<Ended>),
    waker: Option<KvFamilyWaker>,
}

impl KvOpenCommits {
    pub(super) fn new(waker: Option<KvFamilyWaker>) -> Self {
        Self {
            commits: Vec::new(),
            last_id: 0,
            ended: unbounded(),
            waker,
        }
    }

    /// Whether a commit is open that storage usually answers at once.
    pub(super) fn has_slow_one(&self) -> bool {
        let mut commits = self.commits.iter();
        commits.any(|open| !open.request.commit.waits_for_cloud())
    }

    /// The resources of commits that the provider has not confirmed yet.
    fn cloud_scopes(&self) -> impl Iterator<Item = &crate::domain::KvResourceScope> {
        let commits = self.commits.iter().map(|open| &open.request.commit);
        commits
            .filter(|commit| commit.waits_for_cloud())
            .map(|commit| &commit.scope)
    }

    pub(super) fn has_cloud_commit(&self) -> bool {
        self.cloud_scopes().next().is_some()
    }

    pub(super) fn has_cloud_commit_in(&self, scope: &KvDropScope) -> bool {
        self.cloud_scopes()
            .any(|resource| scope.matches_resource(resource))
    }

    #[cfg(test)]
    pub(super) const fn len(&self) -> usize {
        self.commits.len()
    }
}

impl KvFamilyRuntime<'_> {
    /// Answer `request` once storage has finished its commit.
    pub(super) fn answer_when_stored(
        &mut self,
        request: KvCommitRequest,
        submitted: SubmittedCommit,
    ) {
        let open = &mut self.core.open_commits;
        open.last_id += 1;
        open.commits.push(KvOpenCommit {
            id: open.last_id,
            request,
            unwatched: Some(submitted),
        });
        self.watch_open_commits();
    }

    /// Start threads for the commits without one, oldest first.
    fn watch_open_commits(&mut self) {
        loop {
            let commits = &mut self.core.open_commits.commits;
            let watched = commits.iter().filter(|open| open.unwatched.is_none());
            if watched.count() >= MAX_THREADS {
                return;
            }
            let Some(next) = commits.iter_mut().find(|open| open.unwatched.is_some()) else {
                return;
            };
            let id = next.id;
            let Some(submitted) = next.unwatched.take() else {
                return;
            };
            if let Err(reason) = self.watch_commit(id, submitted) {
                self.finish_open_commit((id, Err(unknown_outcome(reason))));
            }
        }
    }

    /// Returns an error when no thread can be started. Storage finishes the
    /// commit all the same.
    fn watch_commit(&self, id: u64, submitted: SubmittedCommit) -> Result<(), String> {
        let open = &self.core.open_commits;
        let commit = open.commits.iter().find(|commit| commit.id == id);
        let request = &commit.ok_or("the commit is gone")?.request;
        let commit = request.commit.clone();
        let span = request.envelope.operation().and_then(Operation::span);
        // A broker that stops closes storage while this thread still waits.
        let store = self.core.store.downgrade();
        let ended = open.ended.0.clone();
        let waker = open.waker.clone();
        std::thread::Builder::new()
            .name("kv-commit".to_string())
            .spawn(move || {
                let stored = catch_unwind(AssertUnwindSafe(|| {
                    let _span = span.map(tracing::Span::entered);
                    submitted.wait()?;
                    Ok(store().map_or(KvEstimate::NeedsRepair, |store| {
                        KvActor::update_estimate(&store, &commit)
                    }))
                }));
                let result = stored.unwrap_or_else(|_| {
                    let reason = "the broker failed during the commit";
                    Err(unknown_outcome(reason.to_string()))
                });
                let _ = ended.send((id, result));
                if let Some(waker) = waker {
                    waker.wake();
                }
            })
            .map(drop)
            .map_err(|error| format!("the broker could not wait for the commit: {error}"))
    }

    /// Answer the commits that have ended, and go on with what waited for them.
    pub(super) fn finish_open_commits(&mut self) {
        let mut any_ended = false;
        while let Ok(ended) = self.core.open_commits.ended.1.try_recv() {
            self.finish_open_commit(ended);
            any_ended = true;
        }
        if any_ended {
            self.watch_open_commits();
            self.resume_deferred_requests();
        }
    }

    fn finish_open_commit(&mut self, (id, result): Ended) {
        let commits = &mut self.core.open_commits.commits;
        if let Some(index) = commits.iter().position(|open| open.id == id) {
            let request = commits.remove(index).request;
            self.answer_request(&request, result);
        }
    }

    /// End every open commit, because the family stops serving. Storage cannot
    /// take one back, so its client learns the outcome if that comes soon.
    pub(super) fn end_open_commits(&mut self) {
        let deadline = Instant::now() + self.core.stop_limit;
        while !self.core.open_commits.commits.is_empty() {
            let Ok(ended) = self.core.open_commits.ended.1.recv_deadline(deadline) else {
                break;
            };
            self.finish_open_commit(ended);
            self.watch_open_commits();
        }
        for open in std::mem::take(&mut self.core.open_commits.commits) {
            let reason = "the broker stopped before storage had answered";
            self.answer_request(&open.request, Err(unknown_outcome(reason.to_string())));
        }
    }
}

fn unknown_outcome(reason: String) -> KvError {
    KvError::OutcomeUnknown(Box::new(KvError::BackendError(reason)))
}
