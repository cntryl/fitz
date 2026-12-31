//! COMMITs that wait for the cloud provider.
//!
//! Such a commit takes a round trip to the provider. It runs on a thread of its
//! own, so that the family serves other requests and other commits meanwhile.
//! The family keeps everything else: the write lock until the commit has ended,
//! and the answer. Requests that start on the same resource wait, see
//! [`super::deferral`].

use super::commands::KvDomainCommand;
use super::parked_commits::{KvCommitRequest, KvParkedCommit};
use super::state::KvFamilyRuntime;
use crate::domain::actor::KvEstimate;
use crate::domain::store::KvTransaction;
use crate::domain::{KvActor, KvDropScope, KvError};
use crossbeam_channel::{unbounded, Receiver, Sender};
use fitz_core::observability::operation::Operation;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{FamilyActorIngress, FamilyActorLane};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

/// Most commits of one family that run at the same time. Further ones wait for
/// one of them to end.
pub(super) const MAX_RUNNING: usize = 16;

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
            KvDomainCommand::CloudCommitEnded,
        );
    }
}

/// Where a commit came from, which decides what happens if storage refuses it.
pub(super) enum KvCloudRequest {
    Direct(Box<KvCommitRequest>),
    /// Waited for storage memory, and does so again if there is none after all.
    Parked(Arc<KvParkedCommit>),
}

impl KvCloudRequest {
    fn request(&self) -> &KvCommitRequest {
        match self {
            Self::Direct(request) => request,
            Self::Parked(parked) => &parked.request,
        }
    }

    fn is_abandoned(&self) -> bool {
        let request = self.request();
        let session_id = request.reply.meta.session_id;
        request.envelope.is_closed_session_work(session_id)
    }
}

struct KvCloudCommit {
    id: u64,
    request: KvCloudRequest,
    /// Present until the commit runs.
    waiting: Option<KvTransaction>,
}

/// The cloud commits of one family, oldest first.
pub(super) struct KvCloudCommits {
    commits: Vec<KvCloudCommit>,
    last_id: u64,
    ended: (Sender<Ended>, Receiver<Ended>),
    waker: Option<KvFamilyWaker>,
}

impl KvCloudCommits {
    pub(super) fn new(waker: Option<KvFamilyWaker>) -> Self {
        Self {
            commits: Vec::new(),
            last_id: 0,
            ended: unbounded(),
            waker,
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.commits.is_empty()
    }

    pub(super) fn is_full(&self) -> bool {
        self.commits.len() >= MAX_RUNNING
    }

    /// Bytes that commits from the parking keep, in case they return there.
    pub(super) fn parked_bytes(&self) -> usize {
        let requests = self.commits.iter().map(|commit| &commit.request);
        requests
            .map(|request| match request {
                KvCloudRequest::Direct(_) => 0,
                KvCloudRequest::Parked(parked) => parked.bytes(),
            })
            .sum()
    }

    /// Whether a commit to a resource in `scope` has not ended yet.
    pub(super) fn overlap(&self, scope: &KvDropScope) -> bool {
        let mut commits = self.commits.iter();
        commits.any(|commit| scope.matches_resource(&commit.request.request().commit.scope))
    }
}

impl KvFamilyRuntime<'_> {
    /// Commit `tx`, which storage has admitted, on a thread of its own.
    pub(super) fn submit_to_cloud(&mut self, request: KvCloudRequest, tx: KvTransaction) {
        let commits = &mut self.core.cloud_commits;
        commits.last_id += 1;
        commits.commits.push(KvCloudCommit {
            id: commits.last_id,
            request,
            waiting: Some(tx),
        });
        self.start_cloud_commits();
    }

    /// Start waiting commits, oldest first, up to the limit.
    fn start_cloud_commits(&mut self) {
        loop {
            let commits = &mut self.core.cloud_commits.commits;
            let running = commits.iter().filter(|commit| commit.waiting.is_none());
            if running.count() >= MAX_RUNNING {
                return;
            }
            let Some(next) = commits.iter_mut().find(|commit| commit.waiting.is_some()) else {
                return;
            };
            let id = next.id;
            let abandoned = next.request.is_abandoned();
            let Some(tx) = next.waiting.take() else {
                return;
            };
            let refused = if abandoned {
                Some("the session has ended".to_string())
            } else {
                self.spawn_cloud_commit(id, tx).err()
            };
            if let Some(reason) = refused {
                self.finish_cloud_commit((id, Err(KvError::Aborted(reason))));
            }
        }
    }

    /// Returns an error, and submits nothing, when no thread can be started.
    fn spawn_cloud_commit(&self, id: u64, tx: KvTransaction) -> Result<(), String> {
        let commits = &self.core.cloud_commits;
        let commit = commits.commits.iter().find(|commit| commit.id == id);
        let request = commit.ok_or("the commit is gone")?.request.request();
        let commit = request.commit.clone();
        let span = request.envelope.operation().and_then(Operation::span);
        let store = self.core.store.clone();
        let ended = commits.ended.0.clone();
        let waker = commits.waker.clone();
        std::thread::Builder::new()
            .name("kv-cloud-commit".to_string())
            .spawn(move || {
                let stored = catch_unwind(AssertUnwindSafe(|| {
                    let _span = span.map(tracing::Span::entered);
                    KvActor::store_commit(&store, &commit, tx)
                }));
                let result = stored.unwrap_or_else(|_| {
                    let failed = "the broker failed during the commit".to_string();
                    let failed = KvError::BackendError(failed);
                    Err(KvError::OutcomeUnknown(Box::new(failed)))
                });
                // The family may be the last user of the storage engine then.
                drop(store);
                let _ = ended.send((id, result));
                if let Some(waker) = waker {
                    waker.wake();
                }
            })
            .map(drop)
            .map_err(|error| format!("the broker could not start the commit: {error}"))
    }

    /// Answer the commits that have ended, and go on with what waited for them.
    pub(super) fn finish_cloud_commits(&mut self) {
        let mut any_ended = false;
        while let Ok(ended) = self.core.cloud_commits.ended.1.try_recv() {
            self.finish_cloud_commit(ended);
            any_ended = true;
        }
        if any_ended {
            self.start_cloud_commits();
            self.resume_deferred_requests();
        }
    }

    fn finish_cloud_commit(&mut self, (id, result): Ended) {
        let commits = &mut self.core.cloud_commits.commits;
        let Some(index) = commits.iter().position(|commit| commit.id == id) else {
            return;
        };
        let request = commits.remove(index).request;
        if let (KvCloudRequest::Parked(parked), Err(KvError::Busy(_))) = (&request, &result) {
            if !parked.gives_up() && !request.is_abandoned() {
                self.core.parked_commits.park_again(parked.clone());
                return;
            }
        }
        let request = request.request();
        if matches!(result, Ok(KvEstimate::NeedsRepair)) {
            let commit = &request.commit;
            self.keep_inventory_repair(commit.column_family, commit.scope.clone());
        }
        self.answer_request(request, result.map(drop));
    }

    /// End every cloud commit, because the family stops serving. One that runs
    /// is waited for, so that its client learns the outcome.
    pub(super) fn end_cloud_commits(&mut self) {
        let commits = &mut self.core.cloud_commits.commits;
        let waiting = commits.extract_if(.., |commit| commit.waiting.is_some());
        for commit in waiting.collect::<Vec<_>>() {
            let stopped = KvError::Aborted("the broker stopped before it could commit".to_string());
            self.answer_request(commit.request.request(), Err(stopped));
        }
        while !self.core.cloud_commits.is_empty() {
            let Ok(ended) = self.core.cloud_commits.ended.1.recv() else {
                return;
            };
            self.finish_cloud_commit(ended);
        }
    }
}
