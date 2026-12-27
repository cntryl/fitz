//! TTL expiry: reaping timed-out waiters and expired leases, and advancing
//! each key's FIFO wait queue once it becomes free.

use super::model::{LeaseFamilyRuntime, PendingAcquire};
use crate::domain::protocol::{LeaseKey, LeaseResponse};
use std::time::Instant;

impl LeaseFamilyRuntime<'_> {
    /// Times out `key`'s waiters whose wait has ended by `at`. Returns whether
    /// there were any.
    fn time_out_waiters(&mut self, key: &LeaseKey, at: Instant) -> bool {
        let expired = self.core.pending_acquires.take_expired_for(key, at);
        for waiter in &expired {
            self.time_out_waiter(key, waiter);
        }
        !expired.is_empty()
    }

    fn time_out_waiter(&mut self, key: &LeaseKey, waiter: &PendingAcquire) {
        self.core.state_budget.release_waiter(key.family.as_u64());
        self.untrack_session_waiter(waiter.owner_session_id, key, waiter.queued_token);
        self.counter_inc("fitz_lease_acquire_timeouts_total");
        let _ = self.send_waiter_response(waiter, &LeaseResponse::Timeout);
    }

    /// Reads the queue depth while preserving FIFO order for the key.
    pub(in crate::domain::sink) fn pending_waiter_count(&self, key: &LeaseKey) -> usize {
        self.core.pending_acquires.depth(key)
    }

    /// Grants a key that became free at `freed_at` to the oldest waiter that
    /// was still waiting then and can receive it, and times out the others whose
    /// wait has ended by `now`. Returns whether any waiter left.
    ///
    /// The broker can notice an expired lease late. A waiter whose wait ended in
    /// between was still owed the key when it became free.
    pub(super) fn advance_waiter_queue(
        &mut self,
        key: &LeaseKey,
        freed_at: Instant,
        now: Instant,
    ) -> bool {
        let mut changed = self.time_out_waiters(key, freed_at);

        while !self.core.leases.contains_key(key) {
            let Some(waiter) = self.core.pending_acquires.pop(key) else {
                break;
            };
            changed = true;
            self.core.state_budget.release_waiter(key.family.as_u64());
            self.untrack_session_waiter(waiter.owner_session_id, key, waiter.queued_token);
            self.grant_to_waiter(key, &waiter, now);
        }
        changed |= self.time_out_waiters(key, now);
        if !self.core.leases.contains_key(key) && self.core.pending_acquires.depth(key) == 0 {
            self.release_held_key(key);
        }
        changed
    }

    /// Makes `waiter` the holder and tells it so. The key stays free when the
    /// grant is impossible or undeliverable, so a disconnected waiter does not
    /// hold up the next live one.
    fn grant_to_waiter(&mut self, key: &LeaseKey, waiter: &PendingAcquire, now: Instant) {
        let Ok(expiry) = Self::lease_expiry(now, waiter.ttl_secs) else {
            let _ = self.send_waiter_response(
                waiter,
                &LeaseResponse::Error(
                    "queued ttl_secs exceeds the supported lease duration".to_string(),
                ),
            );
            return;
        };
        // Fleet observers hear about the new holder before the waiter does,
        // matching an immediate acquisition.
        self.grant_lease(
            key,
            waiter.owner_session_id,
            waiter.owner_id.clone(),
            waiter.queued_token,
            now,
            expiry,
        );
        let granted = LeaseResponse::Acquired {
            fencing_token: waiter.queued_token,
        };
        if self.send_waiter_response(waiter, &granted) {
            self.core.activity.record(1, 0);
            // A queued waiter is only created behind an existing holder, so a
            // delivered grant completes an ownership handoff to a genuinely
            // different owner.
            self.counter_inc("fitz_lease_ownership_churn_total");
        } else if let Some(state) = self.core.leases.remove(key) {
            self.forget_lease(key, &state, now);
        }
    }

    /// Ends expired leases, handing each key to its next waiter, and then times
    /// out the waiters of leases that are still held.
    pub fn sweep_expired_state(&mut self) {
        let now = Instant::now();

        for (key, state) in self.core.leases.take_expired(now) {
            self.free_key(&key, &state, now);
        }

        for (key, waiter) in self.core.pending_acquires.take_expired(now) {
            self.time_out_waiter(&key, &waiter);
        }

        self.sweep_idle_list_snapshots();
        self.refresh_metrics_gauges();
    }
}
