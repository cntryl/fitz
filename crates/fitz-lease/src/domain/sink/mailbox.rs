//! Mailbox-lane routing and the family runtime's command loop.

use super::model::{LeaseDomain, LeaseDomainCommand, LeaseFamilyRuntime};
use fitz_core::runtime::SessionScoped as _;
use fitz_core::runtime::{DeliveryError, Envelope, MailboxSink};

impl MailboxSink for LeaseDomain {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        if let Some(session_id) = fitz_core::runtime::session_cleanup_id(&envelope) {
            return self.cleanup_family_session(*envelope.destination().family(), session_id);
        }
        let family = *envelope.destination().family();
        self.enqueue(
            family,
            fitz_core::runtime::FamilyActorLane::Normal,
            LeaseDomainCommand::Deliver(self.config.last_answer.guard(envelope)),
        )
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        if let Some(session_id) = fitz_core::runtime::session_cleanup_id(&envelope) {
            return self.cleanup_family_session(*envelope.destination().family(), session_id);
        }
        let family = *envelope.destination().family();
        self.enqueue(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            LeaseDomainCommand::Deliver(self.config.last_answer.guard(envelope)),
        )
    }
}

impl LeaseFamilyRuntime<'_> {
    pub(super) fn receive(&mut self, msg: LeaseDomainCommand) {
        let runtime = self;
        match msg {
            LeaseDomainCommand::Deliver(envelope) => {
                if let Err(error) = runtime.deliver_envelope(&envelope) {
                    tracing::warn!(domain = "lease", error = %error, "Lease actor delivery failed");
                }
                envelope.release();
            }
            LeaseDomainCommand::CleanupSession(session_id, reply) => {
                runtime.cleanup_session(session_id);
                let _ = reply.send(());
            }
            #[cfg(any(test, feature = "test-support"))]
            LeaseDomainCommand::ReadLiveCounts(reply) => {
                let _ = reply.send(runtime.live_counts());
            }
            LeaseDomainCommand::ReadWaiters(reply) => {
                reply.send(runtime.admin_waiters());
            }
            LeaseDomainCommand::SweepExpiredState(_permit) => {
                runtime.sweep_expired_state();
            }
            #[cfg(any(test, feature = "benchkit"))]
            LeaseDomainCommand::ApplyAcquireForBench(request, reply) => {
                let _ = reply.send(runtime.handle_acquire(request));
            }
            #[cfg(any(test, feature = "benchkit"))]
            LeaseDomainCommand::ApplyReleaseForBench(key, owner_id, fencing_token, reply) => {
                let _ = reply.send(runtime.handle_release(&key, owner_id.as_str(), fencing_token));
            }
            #[cfg(test)]
            LeaseDomainCommand::ApplyAcquireForTests(request, reply) => {
                let _ = reply.send(runtime.handle_acquire(request));
            }
            #[cfg(test)]
            LeaseDomainCommand::ApplyExtendForTests(
                key,
                owner_id,
                fencing_token,
                ttl_secs,
                reply,
            ) => {
                let _ = reply.send(runtime.handle_extend(
                    &key,
                    owner_id.as_str(),
                    fencing_token,
                    ttl_secs,
                ));
            }
            #[cfg(test)]
            LeaseDomainCommand::ExpireLeaseForTests(key, reply) => {
                let past = std::time::Instant::now()
                    .checked_sub(std::time::Duration::from_millis(1))
                    .expect("past instant");
                let _ = reply.send(runtime.core.leases.renew(&key, past));
            }
            #[cfg(test)]
            LeaseDomainCommand::ReadPendingWaiterCountForTests(key, reply) => {
                let _ = reply.send(runtime.pending_waiter_count(&key));
            }
            #[cfg(test)]
            LeaseDomainCommand::ApplyListForTests(
                family_id,
                pattern,
                cursor,
                limit,
                session_id,
                reply,
            ) => {
                runtime
                    .apply_list_for_tests(family_id, &pattern, cursor, limit, session_id, &reply);
            }
            LeaseDomainCommand::PanicForFailpoint => {
                panic!("injected Lease domain actor panic");
            }
            #[cfg(test)]
            LeaseDomainCommand::BlockForTests(entered, release) => {
                let _ = entered.send(());
                let _ = release.recv();
            }
            #[cfg(test)]
            LeaseDomainCommand::InspectForTests(inspect, reply) => {
                inspect(runtime.core);
                let _ = reply.send(());
            }
            #[cfg(test)]
            LeaseDomainCommand::SweepListSnapshotsForTests(reply) => {
                runtime.sweep_idle_list_snapshots();
                let _ = reply.send(());
            }
        }
    }

    #[cfg(test)]
    fn apply_list_for_tests(
        &mut self,
        family_id: fitz_core::runtime::routing::RouteFamily,
        pattern: &fitz_core::runtime::routing::Route,
        cursor: Option<crate::domain::protocol::LeaseListCursor>,
        limit: Option<u32>,
        session_id: u64,
        reply: &crossbeam_channel::Sender<crate::domain::protocol::LeaseResponse>,
    ) {
        let response = self.handle_list(family_id, pattern, cursor, limit, session_id);
        self.finish_list_response_delivery(
            family_id,
            pattern.as_str(),
            cursor,
            session_id,
            &response,
            true,
        );
        let _ = reply.send(response);
    }
}
