//! Requests that wait for a cloud commit to end.
//!
//! Storage may show a commit before the provider has confirmed it. A request
//! that starts on the same resource must not see it earlier, and a writer finds
//! the resource locked. Both wait until the commit has ended, as if it still ran
//! on the family's thread. Requests of open transactions go on: their snapshots
//! are older.

use super::commands::KvDomainCommand;
use super::state::KvFamilyRuntime;
use crate::domain::{KvClientFrame, KvDropScope, KvMessage};
use std::collections::VecDeque;

/// The requests of one family that wait, in the order of their arrival.
#[derive(Default)]
pub(super) struct KvDeferredRequests(VecDeque<(KvDomainCommand, Resources)>);

/// What a request reads or changes as soon as it runs.
enum Resources {
    /// One resource, for BEGIN.
    One(KvDropScope),
    /// Several at once. Such a request could wait forever for a moment in which
    /// no commit touches any of them, so later requests line up behind it.
    Several(Vec<KvDropScope>),
    WholeFamily,
}

impl Resources {
    fn scopes(&self) -> Option<&[KvDropScope]> {
        match self {
            Self::One(scope) => Some(std::slice::from_ref(scope)),
            Self::Several(scopes) => Some(scopes),
            Self::WholeFamily => None,
        }
    }

    fn overlaps(&self, other: &Self) -> bool {
        let (Some(scopes), Some(others)) = (self.scopes(), other.scopes()) else {
            return true;
        };
        scopes
            .iter()
            .any(|scope| others.iter().any(|other| scope.overlaps(other)))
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
                let deferred = &mut self.core.deferred_requests.0;
                deferred.push_back((command, resources));
            }
            _ => self.run(command),
        }
    }

    /// Run the requests that no longer have to wait.
    pub(super) fn resume_deferred_requests(&mut self) {
        for (command, resources) in std::mem::take(&mut self.core.deferred_requests.0) {
            if self.must_wait(&resources) {
                let deferred = &mut self.core.deferred_requests.0;
                deferred.push_back((command, resources));
            } else {
                self.run(command);
            }
        }
    }

    fn must_wait(&self, resources: &Resources) -> bool {
        let commits = &self.core.open_commits;
        let behind_commit = resources
            .scopes()
            .map_or(commits.has_cloud_commit(), |scopes| {
                scopes
                    .iter()
                    .any(|scope| commits.has_cloud_commit_in(scope))
            });
        behind_commit
            || self
                .core
                .deferred_requests
                .0
                .iter()
                .filter(|(_, earlier)| !matches!(earlier, Resources::One(_)))
                .any(|(_, earlier)| resources.overlaps(earlier))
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
                let scopes = items
                    .iter()
                    .map(|item| KvDropScope::of_resource(&item.scope));
                Some(Resources::Several(scopes.collect()))
            }
            KvClientFrame::Drop(request) => Some(Resources::Several(vec![request.scope])),
            _ => None,
        }
    }
}
