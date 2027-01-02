//! COMMITs that storage still works on.
//!
//! One takes long when storage has no room for it, or when it needs a round trip
//! to the cloud provider. Storage tells the family when it has answered, so that
//! the family serves other requests and other commits meanwhile. The family keeps
//! the write lock until the commit has ended.
//! Requests that start on a resource with a cloud commit wait, see
//! [`super::deferral`].

use super::commands::KvDomainCommand;
use super::commits::KvCommitRequest;
use super::state::KvFamilyRuntime;
use crate::domain::store::SubmittedCommit;
use crate::domain::KvDropScope;
use crossbeam_channel::{unbounded, Receiver, Sender};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{FamilyActorIngress, FamilyActorLane};
use std::time::{Duration, Instant};

/// Longest a family that stops waits for the outcome of its commits.
pub(super) const STOP_LIMIT: Duration = Duration::from_secs(10);

/// Lets storage tell the family that it has answered a commit.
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
    submitted: SubmittedCommit,
}

/// The open commits of one family, oldest first.
pub(super) struct KvOpenCommits {
    commits: Vec<KvOpenCommit>,
    last_id: u64,
    /// The commits that storage has answered.
    answered: (Sender<u64>, Receiver<u64>),
    waker: Option<KvFamilyWaker>,
}

impl KvOpenCommits {
    pub(super) fn new(waker: Option<KvFamilyWaker>) -> Self {
        Self {
            commits: Vec::new(),
            last_id: 0,
            answered: unbounded(),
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

    /// A commit that storage should have answered by now.
    fn overdue(&self) -> Option<u64> {
        // Most commands find no open commit, and need no time.
        let now = self.commits.first().map(|_| Instant::now())?;
        let mut commits = self.commits.iter();
        commits
            .find(|open| open.submitted.is_overdue(now))
            .map(|open| open.id)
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
        let id = open.last_id;
        let answered = open.answered.0.clone();
        let waker = open.waker.clone();
        // This runs on a thread of storage, which must not wait for anything.
        submitted.on_answer(move || {
            let _ = answered.send(id);
            if let Some(waker) = waker {
                waker.wake();
            }
        });
        open.commits.push(KvOpenCommit {
            id,
            request,
            submitted,
        });
    }

    /// Answer the commits that have ended or take too long, and go on with what
    /// waited for them.
    pub(super) fn finish_open_commits(&mut self) {
        let mut any_ended = false;
        while let Ok(id) = self.core.open_commits.answered.1.try_recv() {
            any_ended |= self.finish_open_commit(id);
        }
        while let Some(id) = self.core.open_commits.overdue() {
            any_ended |= self.finish_open_commit(id);
        }
        if any_ended {
            self.resume_deferred_requests();
        }
    }

    /// Returns whether the commit was still open.
    fn finish_open_commit(&mut self, id: u64) -> bool {
        let commits = &mut self.core.open_commits.commits;
        let Some(index) = commits.iter().position(|open| open.id == id) else {
            return false;
        };
        let KvOpenCommit {
            request, submitted, ..
        } = commits.remove(index);
        self.answer_request(&request, submitted.outcome());
        true
    }

    /// End every open commit, because the family stops serving. Storage cannot
    /// take one back, so its client learns the outcome if that comes soon.
    pub(super) fn end_open_commits(&mut self) {
        let deadline = Instant::now() + self.core.stop_limit;
        while !self.core.open_commits.commits.is_empty() {
            let Ok(id) = self.core.open_commits.answered.1.recv_deadline(deadline) else {
                break;
            };
            self.finish_open_commit(id);
        }
        for open in std::mem::take(&mut self.core.open_commits.commits) {
            self.answer_request(&open.request, open.submitted.outcome());
        }
    }
}
