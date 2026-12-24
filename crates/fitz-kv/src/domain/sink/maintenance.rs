//! Periodic work of a family: ending idle transactions and retrying commits.

use super::commands::KvDomainCommand;
use super::state::{KvDomain, KvFamilyRuntime};
use fitz_core::runtime::routing::{session_inbox_address, RouteFamily};
use fitz_core::runtime::{FamilyActorLane, PeriodicPermit};
use std::time::Instant;

/// Most transactions that one run ends, so requests behind it are not held up.
const MAX_EXPIRED_PER_RUN: usize = 256;

impl KvDomain {
    /// Ask every family to end its idle transactions and retry parked commits.
    /// A family still busy with the previous request is skipped.
    ///
    /// The request overtakes client requests, so that a family with a full
    /// mailbox can still free the memory that those requests wait for.
    pub fn run_maintenance(&self) {
        for (family, taken) in self.route_families.iter().zip(&self.maintenance_taken) {
            // A failed family is logged once when it fails and serves nothing.
            if self.family_runtime.is_family_failed(*family) {
                continue;
            }
            let Some(permit) = PeriodicPermit::try_acquire(taken) else {
                continue;
            };
            if let Err(error) = self.try_send(
                *family,
                FamilyActorLane::Control,
                KvDomainCommand::Maintain(permit),
            ) {
                tracing::debug!(domain = "kv", route_family = family.id(), error = %error, "KV maintenance enqueue failed");
            }
        }
    }
}

impl KvFamilyRuntime<'_> {
    /// Whether the client of an open transaction has been quiet for too long.
    /// One that waits to commit is not idle: its session has already handed it
    /// over.
    pub(super) fn is_idle(&self, session_id: u64, tx_id: u64) -> bool {
        let Some(actor) = self.core.actors.get(&session_id) else {
            return false;
        };
        let (Some(activity), Some(family)) = (
            actor.activity_for_tx(tx_id),
            actor.route_family_for_tx(tx_id),
        ) else {
            return false;
        };
        let ttl = self.core.idle_transaction_ttl;
        activity.idle_for(Instant::now()) >= ttl
            && activity.idle_for(self.waiting_since(family, session_id)) >= ttl
    }

    /// Arrival of the oldest request that a session still waits for, or now.
    ///
    /// The connection is asked first. A request leaves it only for the mailbox,
    /// so asking in the other order could miss one on its way.
    fn waiting_since(&self, family: RouteFamily, session_id: u64) -> Instant {
        let inbox = self
            .core
            .router
            .resolve_sink(&session_inbox_address(family, session_id));
        let in_connection = inbox.and_then(|inbox| inbox.unfinished_frames_since());
        let in_mailbox = self.core.waiting_requests.since(family, session_id);
        let oldest = in_connection.into_iter().chain(in_mailbox).min();
        oldest.unwrap_or_else(Instant::now)
    }

    pub(super) fn maintain(&mut self) {
        let (now, ttl) = (Instant::now(), self.core.idle_transaction_ttl);
        let idle: Vec<_> = self
            .core
            .actors
            .iter()
            .flat_map(|(session_id, actor)| {
                let idle = actor.idle_transactions(now, ttl);
                idle.map(|tx_id| (*session_id, tx_id))
            })
            .filter(|(session_id, tx_id)| self.is_idle(*session_id, *tx_id))
            .take(MAX_EXPIRED_PER_RUN)
            .collect();
        for (session_id, tx_id) in idle {
            self.roll_back_transaction(session_id, tx_id);
        }
    }
}
