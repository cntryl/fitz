//! Requests that wait for a cloud commit to end.
//!
//! Storage may show a commit before the provider has confirmed it. A request
//! that starts on the same resource must not see it earlier, and a writer finds
//! the resource locked. Both wait until the commit has ended, as if it still ran
//! on the family's thread. Requests of open transactions go on: their snapshots
//! are older.

use super::commands::KvDomainCommand;
use super::state::KvFamilyRuntime;
use crate::domain::{KvClientFrame, KvDropScope, KvMessage, KvScopeSet};
use std::collections::{HashSet, VecDeque};

/// The requests of one family that wait, in the order of their arrival.
#[derive(Default)]
pub(super) struct KvDeferredRequests {
    requests: VecDeque<(KvDomainCommand, Resources)>,
    /// What later requests must not touch before the waiting ones have run.
    held: KvScopeSet,
    holds_family: bool,
}

/// What a request reads or changes as soon as it runs.
enum Resources {
    /// One resource, for BEGIN.
    One(KvDropScope),
    /// Several at once. Such a request could wait forever for a moment in which
    /// no commit touches any of them, so later requests line up behind it.
    Several(HashSet<KvDropScope>),
    WholeFamily,
}

impl KvDeferredRequests {
    fn push(&mut self, command: KvDomainCommand, resources: Resources) {
        match &resources {
            Resources::One(_) => {}
            Resources::Several(scopes) => {
                for scope in scopes {
                    self.held.insert(scope.clone());
                }
            }
            Resources::WholeFamily => self.holds_family = true,
        }
        self.requests.push_back((command, resources));
    }

    fn holds(&self, scope: &KvDropScope) -> bool {
        self.holds_family || self.held.overlaps(scope)
    }

    fn holds_any(&self) -> bool {
        self.holds_family || !self.held.is_empty()
    }

    #[cfg(test)]
    pub(super) fn held_len(&self) -> usize {
        self.held.len()
    }
}

impl KvFamilyRuntime<'_> {
    pub(super) fn run_or_defer(&mut self, command: KvDomainCommand) {
        // Nothing waits without a cloud commit that has not ended.
        if !self.core.open_commits.has_cloud_commit() {
            return self.run(command);
        }
        match Self::resources_of(&command) {
            Some(resources) if self.must_wait(&resources) => {
                self.core.deferred_requests.push(command, resources);
            }
            _ => self.run(command),
        }
    }

    /// Run the requests that no longer have to wait.
    pub(super) fn resume_deferred_requests(&mut self) {
        let deferred = std::mem::take(&mut self.core.deferred_requests);
        for (command, resources) in deferred.requests {
            if self.must_wait(&resources) {
                self.core.deferred_requests.push(command, resources);
            } else {
                self.run(command);
            }
        }
    }

    fn must_wait(&self, resources: &Resources) -> bool {
        let commits = &self.core.open_commits;
        let earlier = &self.core.deferred_requests;
        let is_taken =
            |scope: &KvDropScope| commits.has_cloud_commit_in(scope) || earlier.holds(scope);
        match resources {
            Resources::One(scope) => is_taken(scope),
            Resources::Several(scopes) => scopes.iter().any(is_taken),
            Resources::WholeFamily => commits.has_cloud_commit() || earlier.holds_any(),
        }
    }

    fn resources_of(command: &KvDomainCommand) -> Option<Resources> {
        let request = match command {
            KvDomainCommand::Deliver(envelope, _) => Self::request_from_envelope(envelope)?,
            KvDomainCommand::CaptureSnapshot(..) | KvDomainCommand::RestoreSnapshot(..) => {
                return Some(Resources::WholeFamily)
            }
            _ => return None,
        };
        match request.frame.ok()? {
            KvClientFrame::Op(KvMessage::Begin { scope, .. }) => {
                Some(Resources::One(KvDropScope::of_resource(&scope)))
            }
            KvClientFrame::Op(KvMessage::GetBatch { items, .. }) => {
                // Many keys are often in few resources.
                let resources: HashSet<_> = items.iter().map(|item| &item.scope).collect();
                let scopes = resources.into_iter().map(KvDropScope::of_resource);
                Some(Resources::Several(scopes.collect()))
            }
            KvClientFrame::Drop(request) => Some(Resources::Several([request.scope].into())),
            _ => None,
        }
    }
}
