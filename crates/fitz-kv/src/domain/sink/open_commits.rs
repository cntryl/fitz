//! COMMITs that storage still works on.
//!
//! One takes long when storage has no room for it, or when it needs a round trip
//! to the cloud provider. Storage tells the family when it has answered, so that
//! the family serves other requests and other commits meanwhile. The family keeps
//! the write lock until the commit has ended.
//!
//! Storage refuses more than a fixed number of them from all families together.
//! Each family has a share of these places, so that it cannot use up those of
//! the others. Further COMMITs wait in the family, in order.
//!
//! Requests that start on a resource with a cloud commit wait, see
//! [`super::deferral`].

use super::commands::KvDomainCommand;
use super::commits::KvCommitRequest;
use super::state::KvFamilyRuntime;
use crate::domain::store::{KvTransaction, SubmittedCommit};
use crate::domain::{KvActor, KvDropScope, KvError, KvScopeSet};
use crossbeam_channel::{unbounded, Receiver, Sender};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{FamilyActorIngress, FamilyActorLane};
use std::collections::VecDeque;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// Longest a family that fails, or all families of a broker that stops, wait for
/// the outcome of their commits.
pub(super) const STOP_LIMIT: Duration = Duration::from_secs(10);

/// The commits that storage accepts from all families before it has answered
/// any of them.
const STORAGE_PLACES: usize = 1024;

/// Places for everything that is committed one at a time: DROPs, restores and
/// inventory estimates.
const SPARE_PLACES: usize = 128;

/// The open commits that each of `families` may have.
pub(super) fn places_per_family(families: usize) -> usize {
    ((STORAGE_PLACES - SPARE_PLACES) / families.max(1)).max(1)
}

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

/// A COMMIT that storage has not been given yet.
struct KvQueuedCommit {
    request: KvCommitRequest,
    tx: KvTransaction,
    submit_by: Instant,
}

/// The open commits of one family, oldest first.
pub(super) struct KvOpenCommits {
    commits: Vec<KvOpenCommit>,
    /// Those that wait for a place. All are younger than `commits`.
    queued: VecDeque<KvQueuedCommit>,
    /// The resources of all these commits that the provider has to confirm. Each
    /// commit has the write lock of its resource, so no two are the same.
    cloud_resources: KvScopeSet,
    places: usize,
    /// Commits that storage has not answered. The family may have given up on
    /// some of them, but they still take a place.
    unanswered: usize,
    last_id: u64,
    /// The commits that storage has answered.
    answered: (Sender<u64>, Receiver<u64>),
    waker: Option<KvFamilyWaker>,
}

impl KvOpenCommits {
    pub(super) fn new(places: usize, waker: Option<KvFamilyWaker>) -> Self {
        Self {
            commits: Vec::new(),
            queued: VecDeque::new(),
            cloud_resources: KvScopeSet::default(),
            places,
            unanswered: 0,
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

    /// Whether the next COMMIT has to wait for a place or behind one that does.
    pub(super) fn is_full(&self) -> bool {
        self.unanswered >= self.places || !self.queued.is_empty()
    }

    /// Give storage a commit as soon as it is its turn.
    pub(super) fn queue(
        &mut self,
        request: KvCommitRequest,
        tx: KvTransaction,
        submit_by: Instant,
    ) {
        self.note_cloud_commit(&request);
        self.queued.push_back(KvQueuedCommit {
            request,
            tx,
            submit_by,
        });
    }

    /// The oldest queued commit when it can go on or has waited for too long.
    fn next_queued(&mut self) -> Option<KvQueuedCommit> {
        let oldest = self.queued.front()?;
        let is_due = self.unanswered < self.places || Instant::now() >= oldest.submit_by;
        is_due.then(|| self.queued.pop_front()).flatten()
    }

    fn note_cloud_commit(&mut self, request: &KvCommitRequest) {
        if request.commit.waits_for_cloud() {
            let resource = KvDropScope::of_resource(&request.commit.scope);
            self.cloud_resources.insert(resource);
        }
    }

    /// Let requests start on the resource of a commit that has ended.
    pub(super) fn forget_cloud_commit(&mut self, resource: &KvDropScope) {
        self.cloud_resources.remove_resource(resource);
    }

    pub(super) fn has_cloud_commit(&self) -> bool {
        !self.cloud_resources.is_empty()
    }

    pub(super) fn has_cloud_commit_in(&self, scope: &KvDropScope) -> bool {
        self.cloud_resources.overlaps(scope)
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

    #[cfg(test)]
    pub(super) fn limit_places_for_tests(&mut self, places: usize) {
        self.places = places;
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
        open.note_cloud_commit(&request);
        open.last_id += 1;
        let id = open.last_id;
        let answered = open.answered.0.clone();
        let waker = open.waker.clone();
        open.unanswered += 1;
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
            self.core.open_commits.unanswered -= 1;
            any_ended |= self.finish_open_commit(id);
        }
        while let Some(id) = self.core.open_commits.overdue() {
            any_ended |= self.finish_open_commit(id);
        }
        while let Some(queued) = self.core.open_commits.next_queued() {
            any_ended |= self.submit_queued_commit(queued);
        }
        if any_ended {
            self.resume_deferred_requests();
        }
    }

    /// Returns whether the commit has ended already, because it was refused.
    fn submit_queued_commit(&mut self, queued: KvQueuedCommit) -> bool {
        let KvQueuedCommit {
            request,
            tx,
            submit_by,
        } = queued;
        let limit = submit_by.saturating_duration_since(Instant::now());
        let submitted = if limit.is_zero() {
            Err(KvError::Busy(
                "the route family has too many open commits".to_string(),
            ))
        } else {
            KvActor::submit_commit(&request.commit, tx, limit)
        };
        match submitted {
            Ok(submitted) => {
                self.answer_when_stored(request, submitted);
                false
            }
            Err(error) => {
                self.answer_request(&request, Err(error));
                true
            }
        }
    }

    /// End the queued commits of a session, or all of them. Storage has not
    /// seen them, so nothing of them is applied. Returns whether there were any.
    pub(super) fn abort_queued_commits(&mut self, session_id: Option<u64>) -> bool {
        let (ended, kept): (VecDeque<_>, _) = std::mem::take(&mut self.core.open_commits.queued)
            .into_iter()
            .partition(|queued| {
                session_id.is_none_or(|id| queued.request.reply.meta.session_id == id)
            });
        self.core.open_commits.queued = kept;
        for queued in &ended {
            let reason = "the session or the route family has ended".to_string();
            self.answer_request(&queued.request, Err(KvError::Aborted(reason)));
        }
        !ended.is_empty()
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
    /// take one back, so its client learns the outcome if that comes soon. The
    /// first family that waits sets the `deadline` for all that share it.
    pub(super) fn end_open_commits(&mut self, deadline: &OnceLock<Instant>) {
        self.abort_queued_commits(None);
        let stop_limit = self.core.stop_limit;
        while !self.core.open_commits.commits.is_empty() {
            let deadline = *deadline.get_or_init(|| Instant::now() + stop_limit);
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
