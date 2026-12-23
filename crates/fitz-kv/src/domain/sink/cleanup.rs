//! Release of KV session state on disconnect.
//!
//! The cleanup protocol (mark-before-release, stale-request rejection) is
//! owned by [`fitz_core::runtime::SessionScoped`]; this file only releases state.

use super::state::KvFamilyRuntime;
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
            .map(|actor| actor.transaction_ids().collect())
            .unwrap_or_default();
        self.core.parked_commits.retain(|parked| {
            let keep = parked.session_id() != session_id;
            if !keep {
                ended.push(parked.tx_id);
            }
            keep
        });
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
