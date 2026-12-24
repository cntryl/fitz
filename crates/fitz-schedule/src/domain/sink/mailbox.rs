//! Mailbox-lane routing and the domain actor's message loop.

use super::model::{ScheduleDomain, ScheduleDomainCommand, ScheduleDomainRuntime};
use fitz_core::runtime::SessionScoped as _;
use fitz_core::runtime::{DeliveryError, Envelope, FamilyActorLane, MailboxSink};

impl MailboxSink for ScheduleDomain {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let family = *envelope.destination().family();
        if let Some(session_id) = fitz_core::runtime::session_cleanup_id(&envelope) {
            return self.cleanup_session(family, session_id);
        }
        self.try_send(
            family,
            FamilyActorLane::Normal,
            ScheduleDomainCommand::Deliver(self.config.last_answer.guard(envelope)),
        )
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let family = *envelope.destination().family();
        if let Some(session_id) = fitz_core::runtime::session_cleanup_id(&envelope) {
            return self.cleanup_session(family, session_id);
        }
        self.try_send(
            family,
            FamilyActorLane::Control,
            ScheduleDomainCommand::Deliver(self.config.last_answer.guard(envelope)),
        )
    }
}

impl ScheduleDomainRuntime<'_> {
    pub(super) fn receive(&mut self, msg: ScheduleDomainCommand) {
        match msg {
            ScheduleDomainCommand::Deliver(envelope) => {
                if let Err(error) = self.deliver_envelope(&envelope) {
                    tracing::warn!(domain = "schedule", error = %error, "Schedule actor delivery failed");
                }
                envelope.release();
            }
            ScheduleDomainCommand::CleanupSession(session_id, reply) => {
                self.cleanup_session(session_id);
                self.publish_live_counts();
                let _ = reply.send(());
            }
            #[cfg(test)]
            ScheduleDomainCommand::ReadLiveCounts(reply) => {
                let _ = reply.send(self.live_counts());
            }
            ScheduleDomainCommand::ReadPendingClaims(route_family, reply) => {
                reply.send(self.admin_pending_claims(route_family));
            }
            ScheduleDomainCommand::RefreshAdminSnapshotIfDirty(reply) => {
                self.refresh_admin_snapshot_if_dirty();
                let _ = reply.send(());
            }
            ScheduleDomainCommand::ScanDueSchedules(permit) => {
                self.scan_due_schedules();
                // Held until the scan ends, so ticks that pass during a slow scan
                // do not queue another one ahead of waiting client requests.
                drop(permit);
            }
            ScheduleDomainCommand::ContinueDueScan => {
                self.core.follow_up_scan_queued = false;
                self.scan_due_schedules();
            }
            ScheduleDomainCommand::PreloadPersistedFamilies(reply) => {
                let preloaded = self.preload_persisted_families();
                self.publish_live_counts();
                let _ = reply.send(preloaded);
            }
            ScheduleDomainCommand::BenchPublishEvent(event, reply) => {
                self.bench_publish_event(&event);
                self.publish_live_counts();
                let _ = reply.send(());
            }
            ScheduleDomainCommand::ForceDueScanForTests(ready_count, reply) => {
                self.force_due_scan_for_tests(ready_count);
                self.publish_live_counts();
                let _ = reply.send(());
            }
            ScheduleDomainCommand::RunNow(route, deadline, reply) => {
                if std::time::Instant::now() >= deadline {
                    reply.send(Err(super::model::ScheduleRunNowError::CommandExpired));
                } else {
                    let outcome = self.run_now(&route);
                    self.publish_live_counts();
                    reply.send(outcome);
                }
            }
            ScheduleDomainCommand::PanicForFailpoint => {
                panic!("injected Schedule domain actor panic");
            }
            #[cfg(any(test, feature = "test-support"))]
            ScheduleDomainCommand::BlockForTests(entered, release) => {
                let _ = entered.send(());
                let _ = release.recv();
            }
            #[cfg(test)]
            ScheduleDomainCommand::InspectForTests(inspect, reply) => {
                inspect(self.core);
                self.publish_live_counts();
                let _ = reply.send(());
            }
        }
    }
}
