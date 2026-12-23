//! Periodic work of a family: ending idle transactions and retrying commits.

use super::commands::KvDomainCommand;
use super::state::{KvDomain, KvFamilyRuntime};
use fitz_core::runtime::routing::session_inbox_address;
use fitz_core::runtime::{FamilyActorLane, PeriodicPermit};
use std::time::Instant;

/// Most transactions that one run ends, so requests behind it are not held up.
const MAX_EXPIRED_PER_RUN: usize = 256;

impl KvDomain {
    /// Ask every family to end its idle transactions and retry parked commits.
    /// A family still busy with the previous request is skipped.
    ///
    /// The request waits in line with client requests. A client whose request
    /// arrived first is therefore served first and no longer counts as idle.
    pub fn run_maintenance(&self) {
        for (family, taken) in self.route_families.iter().zip(&self.maintenance_taken) {
            let Some(permit) = PeriodicPermit::try_acquire(taken) else {
                continue;
            };
            if let Err(error) = self.try_send(
                *family,
                FamilyActorLane::Normal,
                KvDomainCommand::Maintain(Instant::now(), permit),
            ) {
                tracing::debug!(domain = "kv", route_family = family.id(), error = %error, "KV maintenance enqueue failed");
            }
        }
    }
}

impl KvFamilyRuntime<'_> {
    /// Whether the client of an open transaction had been quiet for too long at
    /// `now`. One that waits to commit is not idle: its session has already
    /// handed it over.
    pub(super) fn is_idle(&self, session_id: u64, tx_id: u64, now: Instant) -> bool {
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
        if activity.idle_for(now) < ttl {
            return false;
        }
        // The session may still be busy with a frame for another domain. A
        // request for this transaction could then be waiting behind it.
        let inbox = self
            .core
            .router
            .resolve_sink(&session_inbox_address(family, session_id));
        inbox
            .and_then(|inbox| inbox.frame_in_progress_received_at())
            .is_none_or(|heard_until| activity.idle_for(heard_until.min(now)) >= ttl)
    }

    pub(super) fn maintain(&mut self, requested_at: Instant) {
        self.core.served_until = Some(requested_at);
        let ttl = self.core.idle_transaction_ttl;
        let idle: Vec<_> = self
            .core
            .actors
            .iter()
            .flat_map(|(session_id, actor)| {
                let idle = actor.idle_transactions(requested_at, ttl);
                idle.map(|tx_id| (*session_id, tx_id))
            })
            .filter(|(session_id, tx_id)| self.is_idle(*session_id, *tx_id, requested_at))
            .take(MAX_EXPIRED_PER_RUN)
            .collect();
        for (session_id, tx_id) in idle {
            self.roll_back_transaction(session_id, tx_id);
        }
    }
}
