//! Periodic work of a family: ending idle transactions and retrying commits.

use super::commands::KvDomainCommand;
use super::state::{KvDomain, KvFamilyRuntime};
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
    pub(super) fn maintain(&mut self, requested_at: Instant) {
        let ttl = self.core.idle_transaction_ttl;
        let idle: Vec<_> = self
            .core
            .actors
            .iter()
            .flat_map(|(session_id, actor)| {
                let idle = actor.idle_transactions(requested_at, ttl);
                idle.map(|tx_id| (*session_id, tx_id))
            })
            .take(MAX_EXPIRED_PER_RUN)
            .collect();
        for (session_id, tx_id) in idle {
            self.roll_back_transaction(session_id, tx_id);
        }
        self.core.retry_parked_commits = true;
    }
}
