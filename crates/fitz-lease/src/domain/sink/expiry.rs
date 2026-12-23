//! TTL expiry: reaping timed-out waiters and expired leases, and advancing
//! each key's FIFO wait queue once it becomes free.

use super::model::{LeaseFamilyRuntime, PendingAcquire};
use crate::domain::protocol::{LeaseKey, LeaseResponse};
use std::time::Instant;

impl LeaseFamilyRuntime<'_> {
    fn time_out_waiter(&mut self, key: &LeaseKey, waiter: &PendingAcquire) {
        self.untrack_session_waiter(waiter.owner_session_id, key, waiter.queued_token);
        self.counter_inc("fitz_lease_acquire_timeouts_total");
        let _ = self.send_waiter_response(waiter, &LeaseResponse::Timeout);
    }

    /// Reads the queue depth while preserving FIFO order for the key.
    pub(in crate::domain::sink) fn pending_waiter_count(&self, key: &LeaseKey) -> usize {
        self.core.pending_acquires.depth(key)
    }

    /// Removes expired waiters and, while the key is free, grants it to the
    /// oldest waiter that can receive it. Returns whether any waiter left.
    pub(super) fn advance_waiter_queue(&mut self, key: &LeaseKey, now: Instant) -> bool {
        let expired = self.core.pending_acquires.take_expired_for(key, now);
        let mut changed = !expired.is_empty();
        for waiter in &expired {
            self.time_out_waiter(key, waiter);
        }

        while !self.core.leases.contains_key(key) {
            let Some(waiter) = self.core.pending_acquires.pop(key) else {
                break;
            };
            changed = true;
            self.untrack_session_waiter(waiter.owner_session_id, key, waiter.queued_token);
            self.grant_to_waiter(key, &waiter, now);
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
            // A queued waiter is only created behind an existing holder, so a
            // delivered grant completes an ownership handoff to a genuinely
            // different owner.
            self.counter_inc("fitz_lease_ownership_churn_total");
        } else {
            self.core.leases.remove(key);
            self.forget_lease(key, waiter.owner_session_id);
        }
    }

    /// Reaps waiters before leases, then advances each newly available FIFO queue.
    pub fn sweep_expired_state(&mut self) {
        let now = Instant::now();

        for (key, waiter) in self.core.pending_acquires.take_expired(now) {
            self.time_out_waiter(&key, &waiter);
        }

        for (key, state) in self.core.leases.take_expired(now) {
            self.counter_inc("fitz_lease_forced_releases_total");
            self.free_key(&key, state.owner_session_id, now);
        }

        self.sweep_idle_list_snapshots();
        self.refresh_metrics_gauges();
    }
}
