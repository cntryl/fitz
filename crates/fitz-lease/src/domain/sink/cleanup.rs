//! Release of Lease session state on disconnect.
//!
//! The cleanup protocol (mark-before-release, stale-request rejection) is
//! owned by [`fitz_core::runtime::SessionScoped`]; this file only releases state.

use super::model::LeaseFamilyRuntime;
use fitz_core::runtime::{CleanedUpSessions, SessionScoped};
use std::time::Instant;

impl SessionScoped for LeaseFamilyRuntime<'_> {
    fn cleaned_up_sessions(&mut self) -> &mut CleanedUpSessions {
        &mut self.core.cleaned_up_sessions
    }

    /// Drops session waiters before ownership and grants released keys in FIFO order.
    fn release_session_resources(&mut self, session_id: u64) {
        let now = Instant::now();
        let tracked_keys = self
            .core
            .session_leases
            .remove(&session_id)
            .map_or_else(Default::default, |keys| {
                keys.into_iter().collect::<Vec<_>>()
            });
        let removed_waiters = self.remove_session_waiters(session_id);

        let mut removed = Vec::with_capacity(tracked_keys.len());
        for key in tracked_keys {
            if let Some(state) = self.core.leases.remove(&key) {
                removed.push((key, state));
            }
        }

        let removed_subscriptions = self.unsubscribe_all(session_id);
        self.remove_list_snapshots_for_session(session_id);
        for (key, state) in &removed {
            self.forget_lease(key, state, now);
        }
        for (key, state) in &removed {
            let _ = self.advance_waiter_queue(key, state.freed_at(now), now);
        }

        tracing::debug!(
            domain = "lease",
            session = session_id,
            count_removed = removed.len(),
            waiters_removed = removed_waiters,
            subscriptions_removed = removed_subscriptions,
            "Lease: released all leases for disconnected session"
        );
        self.refresh_metrics_gauges();
    }
}

impl LeaseFamilyRuntime<'_> {
    /// Removes every queued waiter owned by the session before empty queues are dropped.
    pub(in crate::domain::sink) fn remove_session_waiters(&mut self, session_id: u64) -> usize {
        let waiter_refs = self
            .core
            .session_waiters
            .remove(&session_id)
            .map_or_else(Default::default, |waiters| {
                waiters.into_iter().collect::<Vec<_>>()
            });

        if waiter_refs.is_empty() {
            return 0;
        }

        let mut removed = 0;
        for waiter in waiter_refs {
            let queues = &mut self.core.pending_acquires;
            if let Some(pending) = queues.remove(&waiter.key, waiter.queued_token) {
                self.core
                    .state_budget
                    .release_waiter(waiter.key.family.as_u64());
                if let Some(request) = pending.request {
                    request.release();
                }
                removed += 1;
            }
        }

        removed
    }

    pub(super) fn unsubscribe_all(&mut self, session_id: u64) -> usize {
        let families = &mut self.core.families;
        let mut removed = 0;
        for (family_id, state) in families.iter_mut() {
            removed += state.remove_session(
                fitz_core::runtime::routing::RouteFamily::try_from(*family_id)
                    .expect("lease family IDs originate from RouteFamily"),
                session_id,
            );
        }
        families.retain(|_, state| !state.is_empty());
        removed
    }
}
