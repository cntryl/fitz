//! Deferred deliveries keep their original reply and admission credit. Revisit
//! them in arrival order after each storage completion, skipping blocked keys.
use super::model::{
    StreamDomainCommand as Command, StreamFamilyRuntime, StreamFamilyState, StreamResourceScope,
};
use crate::domain::{
    protocol::StreamReadFilterRequest as Filter, StreamClientFrame as Frame, StreamMessage as Op,
};
use fitz_core::runtime::Envelope;

pub(super) struct Deferred {
    command: Command,
    dependency: DeferredKey,
}

#[derive(Default)]
struct DeferredKey {
    key: Option<StreamResourceScope>,
    filter: Option<(u64, [u8; 16])>,
    drop_scope: Option<crate::domain::StreamDropScope>,
}

impl StreamFamilyRuntime {
    fn conflict(&mut self, envelope: &Envelope) -> Option<DeferredKey> {
        let request = StreamFamilyState::request_from_envelope(envelope)?;
        let meta = request.meta;
        if envelope.is_closed_session_work(meta.session_id) {
            return None;
        }
        let group = &self.commit_group;
        let mut full = false;
        let mut filter = None;
        let key = match request.frame.ok()? {
            Frame::Op(
                Op::Begin { route, .. }
                | Op::Read { route, .. }
                | Op::Last { route, .. }
                | Op::GetMetadata { route, .. },
            ) => StreamFamilyState::actor_key_for_route(meta.route_family, &route).ok()?,
            Frame::ReadFilter(Filter::Read { route, handle, .. }) => {
                filter = Some((meta.session_id, handle));
                StreamFamilyState::actor_key_for_route(meta.route_family, &route).ok()?
            }
            Frame::Op(
                ref op @ (Op::Append { session_id, .. }
                | Op::Commit { session_id, .. }
                | Op::Rollback { session_id }),
            ) => {
                let owner =
                    self.core
                        .session_owner_for(meta.session_id, meta.route_family, session_id)?;
                if let Op::Commit { mode, .. } = op {
                    let bytes = self.core.actors.get(&owner.key)?.pending_bytes();
                    // Older control work gets the next turn even under a
                    // continuous stream of writes to independent resources.
                    full = group.deferred.iter().any(|d| {
                        d.dependency.key.is_none()
                            || matches!(d.command, Command::RestoreSnapshotBatch { .. })
                    }) || !group.fits(
                        self.core.resolve_write_mode(*mode),
                        bytes,
                        self.core.stream_store.batch_limits().max_batch_bytes,
                    );
                }
                owner.key
            }
            Frame::Drop(request) => {
                return Some(DeferredKey {
                    drop_scope: Some(request.scope),
                    ..DeferredKey::default()
                });
            }
            _ => return None,
        };
        let overlaps = |scope: &crate::domain::StreamDropScope| {
            scope.matches_parts(key.family, &key.realm, &key.area, &key.resource)
        };
        let queued = group.deferred.iter().any(|prior| {
            prior.dependency.key.as_ref() == Some(&key)
                || prior.dependency.drop_scope.as_ref().is_some_and(overlaps)
        });
        let dropping = group.dropping.as_ref().is_some_and(overlaps);
        (full || queued || dropping || group.conflicts(&key)).then_some(DeferredKey {
            key: Some(key),
            filter,
            drop_scope: None,
        })
    }

    pub(super) fn ready(&mut self, command: Command) -> Option<Command> {
        if !self.commit_group.busy && !self.commit_group.staged() {
            return Some(command);
        }
        let dependency = match &command {
            Command::Deliver(envelope, _) => self.conflict(envelope),
            #[cfg(test)]
            Command::InspectForTests(..) | Command::SyncAdminSnapshot(..) => {
                Some(DeferredKey::default())
            }
            Command::RestoreSnapshotBatch { route, .. } => Some(DeferredKey {
                key: StreamFamilyState::actor_key_for_route(
                    self.core.family,
                    &fitz_core::runtime::routing::Route::new(route),
                )
                .ok(),
                ..DeferredKey::default()
            }),
            Command::RefreshAdminSnapshotIfDirty(..)
            | Command::CountStoredEvents(..)
            | Command::ContinueMaintenance
            | Command::RunMaintenance { .. } => Some(DeferredKey::default()),
            _ => None,
        };
        let Some(dependency) = dependency else {
            return Some(command);
        };
        if let Some((owner, handle)) = dependency.filter {
            if !self.core.read_filters.pin(
                owner,
                handle,
                self.commit_group.resuming == dependency.filter,
            ) {
                return Some(command);
            }
        }
        self.commit_group.deferred.push_back(Deferred {
            command,
            dependency,
        });
        None
    }

    pub(super) fn resume(&mut self) {
        let waiting = std::mem::take(&mut self.commit_group.deferred);
        for Deferred {
            command,
            dependency,
        } in waiting
        {
            let filter = dependency.filter;
            self.commit_group.resuming = filter;
            if let Some(command) = self.ready(command) {
                self.execute(self.core.family, command);
            }
            self.commit_group.resuming = None;
            if let Some((owner, handle)) = filter {
                self.core.read_filters.unpin(owner, handle);
            }
        }
    }

    pub(super) fn discard_disconnected(&mut self) {
        self.commit_group.deferred.retain_mut(|pending| {
            let Command::Deliver(envelope, _) = &pending.command else {
                return true;
            };
            let Some(request) = StreamFamilyState::request_from_envelope(envelope) else {
                return true;
            };
            let closed = envelope.is_closed_session_work(request.meta.session_id);
            if closed {
                if let Some((owner, handle)) = pending.dependency.filter {
                    self.core.read_filters.unpin(owner, handle);
                }
            }
            !closed
        });
    }
}
