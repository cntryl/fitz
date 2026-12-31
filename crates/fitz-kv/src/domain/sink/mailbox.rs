//! Mailbox boundary for the managed KV domain actor.

use super::commands::KvDomainCommand;
use super::state::{KvDomain, KvFamilyRuntime};
use fitz_core::runtime::SessionScoped as _;
use fitz_core::runtime::{DeliveryError, Envelope, MailboxSink};

impl MailboxSink for KvDomain {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let family = *envelope.destination().family();
        if let Some(session_id) = fitz_core::runtime::session_cleanup_id(&envelope) {
            return self.cleanup_session(family, session_id);
        }
        let waiting = self.config.waiting_requests.add(family, &envelope);
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Normal,
            KvDomainCommand::Deliver(self.config.last_answer.guard(envelope), waiting),
        )
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let family = *envelope.destination().family();
        if let Some(session_id) = fitz_core::runtime::session_cleanup_id(&envelope) {
            return self.cleanup_session(family, session_id);
        }
        let waiting = self.config.waiting_requests.add(family, &envelope);
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            KvDomainCommand::Deliver(self.config.last_answer.guard(envelope), waiting),
        )
    }
}

impl KvFamilyRuntime<'_> {
    pub(super) fn receive(&mut self, msg: KvDomainCommand) {
        self.finish_cloud_commits();
        self.run_or_defer(msg);
        self.retry_parked_commits();
    }

    pub(super) fn run(&mut self, msg: KvDomainCommand) {
        match msg {
            // Every command first looks for results.
            KvDomainCommand::CloudCommitEnded => {}
            KvDomainCommand::Deliver(request, _waiting) => {
                if let Err(error) = self.deliver_envelope(&request) {
                    tracing::warn!(domain = "kv", error = %error, "KV actor delivery failed");
                }
                request.release();
            }
            KvDomainCommand::CleanupSession(session_id, reply) => {
                self.cleanup_session(session_id);
                let _ = reply.send(());
            }
            KvDomainCommand::Maintain(_permit) => self.maintain(),
            KvDomainCommand::CaptureSnapshot(selector, reply) => {
                let _ = reply.send(self.capture_kv_snapshot(&selector));
            }
            KvDomainCommand::RestoreSnapshot(artifact, reply) => {
                let _ = reply.send(self.restore_kv_snapshot(artifact));
            }
            #[cfg(test)]
            KvDomainCommand::SyncAdminSnapshot(reply) => {
                self.sync_admin_snapshot();
                let _ = reply.send(());
            }
            #[cfg(test)]
            KvDomainCommand::ReadLatencySnapshots(resource_key, reply) => {
                let _ = reply.send(self.latency_snapshots(&resource_key));
            }
            #[cfg(test)]
            KvDomainCommand::ResolveCommitPersistence(persistence, reply) => {
                let _ = reply.send(self.resolve_commit_persistence(persistence));
            }
            KvDomainCommand::PanicForFailpoint => {
                panic!("injected KV domain actor panic");
            }
            #[cfg(test)]
            KvDomainCommand::BlockForTests(entered, release) => {
                let _ = entered.send(());
                let _ = release.recv();
            }
            #[cfg(test)]
            KvDomainCommand::InspectForTests(inspect, reply) => {
                inspect(self.core);
                let _ = reply.send(());
            }
        }
    }
}
