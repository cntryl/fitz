//! Family command protocol and synchronous internal controls.

#[cfg(test)]
use super::locks::KvResourceLockKey;
use super::state::KvDomain;
use std::time::Duration;

pub(super) enum KvDomainCommand {
    /// A client request, counted as waiting until the family has served it.
    Deliver(
        fitz_core::runtime::GuardedRequest,
        Option<super::waiting_requests::KvWaitingRequest>,
    ),
    CleanupSession(u64, crossbeam_channel::Sender<()>),
    /// A cloud commit has ended. Its result waits in the family's state.
    CloudCommitEnded,
    /// End idle transactions and retry parked commits.
    Maintain(fitz_core::runtime::PeriodicPermit),
    CaptureSnapshot(
        crate::snapshot::SnapshotSelector,
        crossbeam_channel::Sender<Result<crate::snapshot::SnapshotArtifact, String>>,
    ),
    RestoreSnapshot(
        crate::snapshot::SnapshotArtifact,
        crossbeam_channel::Sender<Result<Vec<String>, String>>,
    ),
    #[cfg(test)]
    SyncAdminSnapshot(crossbeam_channel::Sender<()>),
    #[cfg(test)]
    ReadLatencySnapshots(
        KvResourceLockKey,
        crossbeam_channel::Sender<(
            crate::control::admin::KvLatencySnapshot,
            crate::control::admin::KvLatencySnapshot,
        )>,
    ),
    #[cfg(test)]
    /// Ask the family worker to resolve explicit COMMIT persistence.
    ResolveCommitPersistence(
        fitz_storage::domains::CommitPersistence,
        crossbeam_channel::Sender<fitz_storage::domains::WritePolicy>,
    ),
    PanicForFailpoint,
    #[cfg(test)]
    BlockForTests(
        crossbeam_channel::Sender<()>,
        crossbeam_channel::Receiver<()>,
    ),
    #[cfg(test)]
    InspectForTests(
        Box<dyn FnOnce(&mut super::state::KvFamilyState) + Send>,
        crossbeam_channel::Sender<()>,
    ),
}

impl KvDomain {
    #[cfg(test)]
    pub(super) fn request_actor<T>(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        operation: &'static str,
        build_command: impl FnOnce(crossbeam_channel::Sender<T>) -> KvDomainCommand,
    ) -> Option<T> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            build_command(reply_tx),
        ) {
            tracing::warn!(domain = "kv", operation, error = %error, "KV family command enqueue failed");
            return None;
        }

        match reply_rx.recv_timeout(Duration::from_secs(1)) {
            Ok(reply) => Some(reply),
            Err(error) => {
                tracing::warn!(domain = "kv", operation, error = %error, "KV family command reply failed");
                None
            }
        }
    }

    /// Remove the live state that a disconnected session has in one family.
    ///
    /// A session lives in one family. Waiting for the others as well would let
    /// a failed one keep this session's locks held.
    ///
    /// # Errors
    ///
    /// Returns the actor enqueue failure or a bounded reply-wait failure when
    /// cleanup execution cannot be confirmed.
    pub fn cleanup_session(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        session_id: u64,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            KvDomainCommand::CleanupSession(session_id, reply_tx),
        )?;
        reply_rx
            .recv_timeout(Duration::from_secs(1))
            .map_err(fitz_core::runtime::reply_wait::map_reply_wait_error)
    }

    #[cfg(test)]
    pub(super) fn block_actor_for_tests(
        &self,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.try_send(
            self.route_families[0],
            fitz_core::runtime::FamilyActorLane::Control,
            KvDomainCommand::BlockForTests(entered, release),
        )
        .expect("enqueue KV family test block");
    }

    #[cfg(test)]
    pub(super) fn inspect_for_tests(
        &self,
        inspect: impl FnOnce(&mut super::state::KvFamilyState) + Send + 'static,
    ) {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.try_send(
            self.route_families[0],
            fitz_core::runtime::FamilyActorLane::Control,
            KvDomainCommand::InspectForTests(Box::new(inspect), reply_tx),
        )
        .expect("enqueue KV actor inspection");
        reply_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("receive KV actor inspection reply");
    }

    /// Return the number of active KV transactions across all route families.
    #[must_use]
    pub fn active_transaction_count(&self) -> usize {
        self.config.active_transactions.count()
    }
}
