use super::commit_group::DeliveryReply;
use super::model::{StreamDomainCommand, StreamFamilyRuntime};
use super::storage_workers::Finalize;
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

impl MaintenanceTurn {
    fn can_continue(&self) -> bool {
        self.more && self.spent < self.budget
    }

    // An inspection deferred during storage can run after the slice has
    // completed but before this actor turn offers its continuation.
    #[cfg(test)]
    pub(super) fn has_pending_slice(&self) -> bool {
        self.queued || self.can_continue()
    }

    #[cfg(test)]
    pub(super) const fn set_budget_for_tests(&mut self, budget: Duration) {
        self.budget = budget;
    }
}

impl StreamFamilyRuntime {
    pub(super) fn run_command(&mut self, family: RouteFamily, command: StreamDomainCommand) {
        if let Some(command) = self.ready(command) {
            self.execute(family, command);
        }
    }

    pub(super) fn execute(&mut self, family: RouteFamily, command: StreamDomainCommand) {
        let is_delivery = matches!(command, StreamDomainCommand::Deliver(..));
        match command {
            StreamDomainCommand::StorageComplete(finalize) => {
                self.commit_group.busy = false;
                finalize.expect("Stream storage worker failed")(self);
                self.flush_staged_commits();
                self.resume();
            }
            StreamDomainCommand::ContinueDelivery => self.continuation_queued = false,
            StreamDomainCommand::Deliver(envelope, reply) => self.deliver(family, &envelope, reply),
            #[cfg(test)]
            StreamDomainCommand::ReadLiveCounts(reply) => {
                let _ = reply.send(self.core.live_counts());
            }
            StreamDomainCommand::ReadResourceActivity(scopes, reply) => {
                reply.send(
                    scopes
                        .iter()
                        .map(|scope| self.core.inventory_resource_activity(scope))
                        .collect(),
                );
            }
            StreamDomainCommand::ReadInventoryGroups { realm, reply } => {
                reply.send(self.core.subscriptions.inventory_groups(realm.as_deref()));
            }
            StreamDomainCommand::ReadInventoryActivity { realm, area, reply } => {
                reply.send(self.core.read_inventory_activity(&realm, &area));
            }
            StreamDomainCommand::RestoreSnapshotBatch {
                route,
                expected_offset,
                fence,
                events,
                reply,
            } => {
                self.restore_snapshot_batch(&route, expected_offset, fence, events, reply);
            }
            StreamDomainCommand::RefreshAdminSnapshotIfDirty(ticket) => {
                ticket.run(|| self.core.refresh_admin_snapshot_if_dirty());
            }
            StreamDomainCommand::CountStoredEvents(reply) => {
                self.core.count_stored_events();
                let _ = reply.send(());
            }
            StreamDomainCommand::ContinueMaintenance => {
                self.maintenance_turn.queued = false;
                self.run_maintenance_slice(None, None);
            }
            StreamDomainCommand::RunMaintenance {
                family: requested_family,
                permit,
                reply,
            } => {
                if requested_family == family.as_u64() {
                    self.maintenance_turn.spent = Duration::ZERO;
                    self.run_maintenance_slice(Some(permit), reply);
                } else if let Some(reply) = reply {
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
            reply.send(result);
        }
        // A continuously busy family never reaches the idle
        // handler, so service watermark coordination here as
        // well; otherwise commits queue up, overflow, and the
        // dropped ranges leave the area watermark stuck.
        self.service_watermark_timers();
    }

    fn run_maintenance_slice(
        &mut self,
        permit: Option<fitz_core::runtime::PeriodicPermit>,
        reply: Option<crossbeam_channel::Sender<()>>,
    ) {
        let started = Instant::now();
        let family = self.core.family.as_u64();
        let (uncounted, compact) = self.core.prepare_maintenance(family);
        let store = self.core.stream_store.clone();
        let finish = move |compacting, outcome| -> Finalize {
            Box::new(move |state| {
                state.maintenance_turn.queued = false;
                state.maintenance_turn.more = state
                    .core
                    .finish_maintenance(family, uncounted, compacting, outcome);
                state.maintenance_turn.spent += started.elapsed();
                if permit.is_some() {
                    state.core.recheck_parked_slice();
                    state.service_watermark_timers();
                }
                drop(permit);
                if let Some(reply) = reply {
                    let _ = reply.send(());
                }
            })
        };
        if !compact {
            finish(Instant::now(), None)(self);
            return;
        }
        self.maintenance_turn.queued = true;
        self.persist(move || {
            let compacting = Instant::now();
            finish(compacting, Some(store.run_maintenance_classified(family)))
        });
    }

    pub(super) fn offer_continuation(&mut self, ingress: &FamilyActorIngress<StreamDomainCommand>) {
        let turn = &mut self.maintenance_turn;
        if !turn.queued && turn.can_continue() {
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
