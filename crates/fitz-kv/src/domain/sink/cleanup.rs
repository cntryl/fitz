//! Release of KV session state.
//!
//! The cleanup protocol (mark-before-release, stale-request rejection) is
//! owned by [`fitz_core::runtime::SessionScoped`]; this file only releases state,
//! also when the family itself stops or fails.

use super::deferral::KvDeferredRequests;
use super::state::{KvFamilyRuntime, KvFamilyState};
use fitz_core::runtime::{CleanedUpSessions, SessionScoped};

impl SessionScoped for KvFamilyRuntime<'_> {
    fn cleaned_up_sessions(&mut self) -> &mut CleanedUpSessions {
        &mut self.core.cleaned_up_sessions
    }

    /// Remove all live KV state owned by a disconnected session.
    fn release_session_resources(&mut self, session_id: u64) {
        let mut ended: Vec<u64> = self
            .core
            .actors
            .remove(&session_id)
            .map_or_default(|actor| actor.transaction_ids().collect());
        ended.extend(self.core.parked_commits.discard_session(session_id));
        for tx_id in ended {
            self.forget_transaction(session_id, tx_id);
        }

        {
            let watch_registries = &mut self.core.watch_registries;
            for registry in watch_registries.values_mut() {
                registry.remove_session(session_id);
            }
            watch_registries.retain(|_, registry| !registry.is_empty());
        }

        tracing::debug!(
            domain = "kv",
            session = session_id,
            "All KV transactions, resource locks, watches, and admin state released for session"
        );
        self.refresh_metrics_gauges();
    }
}

impl KvFamilyRuntime<'_> {
    /// End everything that is still open, because the family will never serve
    /// another request. Its transactions would otherwise keep storage memory
    /// that all families share, and its parked commits would stay unanswered.
    pub(super) fn abandon(&mut self) {
        self.end_cloud_commits();
        self.abort_parked_commits();
        // Each of them answers its client when it is dropped.
        self.core.deferred_requests = KvDeferredRequests::default();
        let sessions: Vec<u64> = self.core.actors.keys().copied().collect();
        for session_id in sessions {
            self.release_session_resources(session_id);
        }
        // What is still locked belongs to a COMMIT that never returned.
        let interrupted: Vec<_> = self.core.resource_locks.values().copied().collect();
        for owner in interrupted {
            self.forget_transaction(owner.session_id, owner.tx_id);
        }
        // Its watches are gone with it, though the pool keeps this state.
        self.core.watch_registries.clear();
        if let Some(metrics) = &self.core.metrics {
            metrics.set_subscription_count(0);
        }
    }
}

impl Drop for KvFamilyState {
    fn drop(&mut self) {
        let mut runtime = KvFamilyRuntime { core: self };
        runtime.end_cloud_commits();
        runtime.abort_parked_commits();
    }
}
