use super::commit_group::DeliveryReply;
use super::model::{StreamDomainCommand, StreamFamilyRuntime};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{DeliveryError, Envelope, FamilyActorIngress, FamilyActorLane};
use std::time::{Duration, Instant};

/// Maintenance time one family may use per tick, so at most a fifth of its time.
const MAINTENANCE_TIME_PER_TICK: Duration = Duration::from_millis(200);

/// Progress of the current maintenance tick. Each further slice is a command
/// behind the client commands that already wait, and at most one is queued.
pub(super) struct MaintenanceTurn {
    budget: Duration,
    spent: Duration,
    more: bool,
    queued: bool,
}

impl Default for MaintenanceTurn {
    fn default() -> Self {
        Self {
            budget: MAINTENANCE_TIME_PER_TICK,
            spent: Duration::ZERO,
            more: false,
            queued: false,
        }
    }
}

#[cfg(test)]
impl MaintenanceTurn {
    pub(super) const fn is_queued(&self) -> bool {
        self.queued
    }

    pub(super) const fn set_budget_for_tests(&mut self, budget: Duration) {
        self.budget = budget;
    }
}

impl StreamFamilyRuntime {
    pub(super) fn run_command(&mut self, family: RouteFamily, command: StreamDomainCommand) {
        let is_delivery = matches!(command, StreamDomainCommand::Deliver(..));
        // These observations do not depend on staged commits.
        if !is_delivery
            && !matches!(
                command,
                StreamDomainCommand::ContinueDelivery
                    | StreamDomainCommand::ReadResourceActivity(..)
                    | StreamDomainCommand::ReadInventoryGroups { .. }
                    | StreamDomainCommand::ReadInventoryActivity { .. }
            )
        {
            self.flush_staged_commits();
        }
        match command {
            StreamDomainCommand::ContinueDelivery => self.continuation_queued = false,
            StreamDomainCommand::Deliver(envelope, reply) => self.deliver(family, &envelope, reply),
            #[cfg(test)]
            StreamDomainCommand::ReadLiveCounts(reply) => {
                let _ = reply.send(self.core.live_counts());
            }
            StreamDomainCommand::ReadResourceActivity(scopes, reply) => {
                let _ = reply.send(
                    scopes
                        .iter()
                        .map(|scope| self.core.inventory_resource_activity(scope))
                        .collect(),
                );
            }
            StreamDomainCommand::ReadInventoryGroups { realm, reply } => {
                let _ = reply.send(self.core.subscriptions.inventory_groups(realm.as_deref()));
            }
            StreamDomainCommand::ReadInventoryActivity { realm, area, reply } => {
                let _ = reply.send(self.core.read_inventory_activity(&realm, &area));
            }
            StreamDomainCommand::RestoreSnapshotBatch {
                route,
                expected_offset,
                fence,
                events,
                reply,
            } => {
                let result = self.restore_snapshot_batch(&route, expected_offset, fence, &events);
                self.service_watermark_timers();
                let _ = reply.send(result);
            }
            StreamDomainCommand::RefreshAdminSnapshotIfDirty(reply) => {
                self.core.refresh_admin_snapshot_if_dirty();
                let _ = reply.send(());
            }
            StreamDomainCommand::CountStoredEvents(reply) => {
                self.core.count_stored_events();
                let _ = reply.send(());
            }
            StreamDomainCommand::ContinueMaintenance => {
                self.maintenance_turn.queued = false;
                self.run_maintenance_slice();
            }
            StreamDomainCommand::RunMaintenance {
                family: requested_family,
                reply,
            } => {
                if requested_family == family.as_u64() {
                    self.maintenance_turn.spent = Duration::ZERO;
                    self.run_maintenance_slice();
                    self.core.recheck_parked_slice();
                    self.service_watermark_timers();
                }
                if let Some(reply) = reply {
                    let _ = reply.send(());
                }
            }
            #[cfg(test)]
            StreamDomainCommand::SyncAdminSnapshot(reply) => {
                self.core.sync_admin_snapshot();
                let _ = reply.send(());
            }
            StreamDomainCommand::PanicForFailpoint => {
                panic!("injected Stream family actor panic");
            }
            #[cfg(test)]
            StreamDomainCommand::BlockForTests(entered, release) => {
                let _ = entered.send(());
                let _ = release.recv();
            }
            #[cfg(test)]
            StreamDomainCommand::InspectForTests(inspect, reply) => {
                inspect(self);
                let _ = reply.send(());
            }
        }
        if !is_delivery {
            self.core.dispatch_ready_notifications();
        }
    }

    fn deliver(&mut self, family: RouteFamily, envelope: &Envelope, reply: DeliveryReply) {
        let result = if *envelope.destination().family() == family {
            self.commit_group.delivery_reply = Some(reply);
            self.deliver_envelope(envelope)
        } else {
            self.flush_staged_commits();
            Err(DeliveryError::ActorStopped)
        };
        self.core.dispatch_ready_notifications();
        // The counts must agree with the answer before the caller has it.
        self.core.refresh_metrics_gauges();
        // A staged COMMIT keeps its delivery reply until it commits.
        if let Some(reply) = self.commit_group.delivery_reply.take() {
            let _ = reply.send(result);
        }
        // A continuously busy family never reaches the idle
        // handler, so service watermark coordination here as
        // well; otherwise commits queue up, overflow, and the
        // dropped ranges leave the area watermark stuck.
        self.service_watermark_timers();
    }

    fn run_maintenance_slice(&mut self) {
        let started = Instant::now();
        self.maintenance_turn.more = self.core.run_maintenance_slice(self.core.family.as_u64());
        self.maintenance_turn.spent += started.elapsed();
    }

    pub(super) fn offer_continuation(&mut self, ingress: &FamilyActorIngress<StreamDomainCommand>) {
        let turn = &mut self.maintenance_turn;
        if turn.more && !turn.queued && turn.spent < turn.budget {
            turn.more = false;
            turn.queued = ingress
                .try_enqueue(
                    self.core.family,
                    FamilyActorLane::Normal,
                    StreamDomainCommand::ContinueMaintenance,
                )
                .is_ok();
        }
        if !self.continuation_queued && self.core.delivery.has_ready() {
            self.continuation_queued = ingress
                .try_enqueue(
                    self.core.family,
                    FamilyActorLane::Normal,
                    StreamDomainCommand::ContinueDelivery,
                )
                .is_ok();
        }
    }
}
