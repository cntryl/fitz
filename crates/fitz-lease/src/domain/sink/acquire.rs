//! Lease acquire/extend/release/query business logic: authorization,
//! ownership mutation, and FIFO waiter queuing.

use super::model::{
    LeaseAcquireRequest, LeaseFamilyRuntime, PendingAcquire, SinkLeaseState, LEASE_MAX_QUEUE_DEPTH,
    LEASE_MAX_WAIT_SECONDS,
};
use crate::control::admin::LeaseRecord;
use crate::domain::protocol::{LeaseKey, LeaseResponse};
use fitz_core::runtime::routing::RouteAddress;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseAuthorization {
    Missing,
    Expired,
    NotOwner,
    /// The token is not the live one, which only the holder is told.
    Fenced {
        current_token: Option<u64>,
    },
    Authorized,
}

/// Decides whether the caller may renew or release the lease.
///
/// Tokens only grow, so a caller with an older one than the live lease is behind
/// it: if it ever held the lease, it was superseded. That needs no memory of who
/// held it before. A newer token was never granted for this key (a queued waiter
/// already knows its own), so its owner is told only that it holds nothing.
fn authorize_owned_lease(
    state: Option<&SinkLeaseState>,
    owner_id: &str,
    fencing_token: u64,
    now: Instant,
) -> LeaseAuthorization {
    let Some(state) = state else {
        return LeaseAuthorization::Missing;
    };
    let is_owner = state.record.owner_id == owner_id;
    if state.expiry <= now {
        LeaseAuthorization::Expired
    } else if is_owner && state.record.fencing_token != fencing_token {
        LeaseAuthorization::Fenced {
            current_token: Some(state.record.fencing_token),
        }
    } else if is_owner {
        LeaseAuthorization::Authorized
    } else if fencing_token < state.record.fencing_token {
        LeaseAuthorization::Fenced {
            current_token: None,
        }
    } else {
        LeaseAuthorization::NotOwner
    }
}

impl LeaseFamilyRuntime<'_> {
    pub(super) fn finish_acquire_delivery(
        &mut self,
        key: &LeaseKey,
        envelope: &fitz_core::runtime::Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        response: &LeaseResponse,
        delivered: bool,
    ) {
        if !delivered {
            self.rollback_undeliverable_acquire(key, meta.session_id, response);
        } else if matches!(response, LeaseResponse::Acquired { .. }) {
            self.core.activity.record(1, 0);
        } else if let LeaseResponse::Queued { fencing_token } = response {
            let request = self.core.last_answer.hold(envelope, meta);
            self.core
                .pending_acquires
                .hold_request(key, *fencing_token, request);
        }
    }

    fn rollback_undeliverable_acquire(
        &mut self,
        key: &LeaseKey,
        session_id: u64,
        response: &LeaseResponse,
    ) {
        match response {
            LeaseResponse::Acquired { fencing_token } => {
                let still_held = self.core.leases.get(key).is_some_and(|state| {
                    state.owner_session_id == session_id
                        && state.record.fencing_token == *fencing_token
                });
                if still_held {
                    self.end_lease(key, Instant::now());
                }
            }
            LeaseResponse::Queued { fencing_token } => {
                let queues = &mut self.core.pending_acquires;
                if queues.remove(key, *fencing_token).is_some() {
                    self.core.state_budget.release_waiter(key.family.as_u64());
                    self.untrack_session_waiter(session_id, key, *fencing_token);
                    self.refresh_metrics_gauges();
                }
            }
            _ => {}
        }
    }

    /// Makes `session_id` the holder of a free key and shows it to observers.
    pub(super) fn grant_lease(
        &mut self,
        key: &LeaseKey,
        session_id: u64,
        owner_id: String,
        fencing_token: u64,
        now: Instant,
        expiry: Instant,
    ) {
        debug_assert!(self.core.reserved_held_keys.contains(key));
        let record = Arc::new(LeaseRecord::new(owner_id, fencing_token, now, expiry));
        self.core.leases.insert(
            key.clone(),
            SinkLeaseState {
                owner_session_id: session_id,
                expiry,
                record: record.clone(),
            },
        );
        self.track_session_lease(session_id, key);
        self.core
            .admin_read_model
            .publish_lease(key.clone(), record);
        // A key just gained a holder: fleet observers watching this route
        // (exact or wildcard) need to see the new membership, per
        // routing-design.md §7.5.
        self.notify_lease_change(key);
    }

    /// Drops everything that refers to a lease already removed from the family.
    /// Whoever notices an expired lease first ends it, so expiry is counted here.
    pub(super) fn forget_lease(&mut self, key: &LeaseKey, ended: &SinkLeaseState, now: Instant) {
        if ended.expiry <= now {
            self.counter_inc("fitz_lease_forced_releases_total");
        }
        self.untrack_session_lease(ended.owner_session_id, key);
        self.core.admin_read_model.withdraw_lease(key);
        self.notify_lease_change(key);
    }

    /// Forgets a removed lease and offers its key to the next waiter.
    pub(super) fn free_key(&mut self, key: &LeaseKey, ended: &SinkLeaseState, now: Instant) {
        self.forget_lease(key, ended, now);
        self.advance_waiter_queue(key, ended.freed_at(now), now);
    }

    pub(super) fn try_reserve_held_key(&mut self, key: &LeaseKey) -> bool {
        if self.core.reserved_held_keys.contains(key) {
            return true;
        }
        if !self
            .core
            .state_budget
            .try_reserve_held_key(key.family.as_u64())
        {
            return false;
        }
        self.core.reserved_held_keys.insert(key.clone());
        true
    }

    pub(super) fn release_held_key(&mut self, key: &LeaseKey) {
        if self.core.reserved_held_keys.remove(key) {
            self.core.state_budget.release_held_key(key.family.as_u64());
        }
    }

    fn end_lease(&mut self, key: &LeaseKey, now: Instant) {
        if let Some(state) = self.core.leases.remove(key) {
            self.free_key(key, &state, now);
            self.refresh_metrics_gauges();
        }
    }

    pub(super) fn next_fencing_token(next_token: &AtomicU64) -> Option<u64> {
        next_token
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .ok()
    }

    pub(super) fn handle_acquire(&mut self, mut request: LeaseAcquireRequest) -> LeaseResponse {
        let now = Instant::now();
        let expiry = match Self::lease_expiry(now, request.ttl_secs) {
            Ok(expiry) => expiry,
            Err(response) => return response,
        };

        if request.wait_seconds > LEASE_MAX_WAIT_SECONDS {
            return LeaseResponse::Error(format!(
                "wait_seconds must not exceed {LEASE_MAX_WAIT_SECONDS}"
            ));
        }

        let prepared_count_changed = self.settle_expired_lease(&request.key, now);

        let response = match self.core.leases.get(&request.key) {
            None => {
                if !self.try_reserve_held_key(&request.key) {
                    if prepared_count_changed {
                        self.refresh_metrics_gauges();
                    }
                    return LeaseResponse::Busy;
                }
                let Some(fencing_token) = Self::next_fencing_token(&self.core.next_token) else {
                    self.release_held_key(&request.key);
                    return LeaseResponse::Error("fencing token space exhausted".to_string());
                };
                self.grant_lease(
                    &request.key,
                    request.owner_session_id,
                    request.owner_id,
                    fencing_token,
                    now,
                    expiry,
                );
                LeaseResponse::Acquired { fencing_token }
            }
            Some(state) if state.record.owner_id == request.owner_id => {
                LeaseResponse::AlreadyHeld {
                    fencing_token: state.record.fencing_token,
                }
            }
            Some(state) => match request.reply_destination.take() {
                Some(reply_destination) if request.wait_seconds > 0 => {
                    self.queue_acquire_waiter(request, reply_destination, now)
                }
                _ => LeaseResponse::HeldByOther {
                    current_owner: state.record.owner_id.clone(),
                },
            },
        };

        if prepared_count_changed
            || matches!(
                response,
                LeaseResponse::Acquired { .. } | LeaseResponse::Queued { .. }
            )
        {
            self.refresh_metrics_gauges();
        }

        response
    }

    /// Ends the key's lease if it has expired, and hands the key to its next
    /// waiter. Returns whether any count changed.
    fn settle_expired_lease(&mut self, key: &LeaseKey, now: Instant) -> bool {
        match self.core.leases.get(key) {
            Some(state) if state.expiry > now => return false,
            Some(_) => {}
            None => return self.advance_waiter_queue(key, now, now),
        }
        if let Some(state) = self.core.leases.remove(key) {
            self.free_key(key, &state, now);
        }
        true
    }

    fn queue_acquire_waiter(
        &mut self,
        request: LeaseAcquireRequest,
        reply_destination: RouteAddress,
        now: Instant,
    ) -> LeaseResponse {
        if let Some(queue) = self.core.pending_acquires.get(&request.key) {
            if let Some(existing) = queue
                .iter()
                .find(|waiter| waiter.owner_id == request.owner_id)
            {
                return LeaseResponse::AlreadyQueued {
                    fencing_token: existing.queued_token,
                };
            }

            if queue.len() >= LEASE_MAX_QUEUE_DEPTH {
                return LeaseResponse::QueueFull {
                    pending_count: queue.len(),
                };
            }
        }

        if !self
            .core
            .state_budget
            .try_reserve_waiter(request.key.family.as_u64())
        {
            return LeaseResponse::Busy;
        }
        let Some(queued_token) = Self::next_fencing_token(&self.core.next_token) else {
            self.core
                .state_budget
                .release_waiter(request.key.family.as_u64());
            return LeaseResponse::Error("fencing token space exhausted".to_string());
        };
        self.track_session_waiter(request.owner_session_id, &request.key, queued_token);
        self.core.pending_acquires.push(
            request.key,
            PendingAcquire {
                request: None,
                correlation: request.correlation,
                owner_session_id: request.owner_session_id,
                owner_id: request.owner_id,
                reply_destination,
                reply_source: request.reply_source,
                channel: request.channel,
                route_family: request.route_family,
                queued_token,
                ttl_secs: request.ttl_secs,
                expires_at: now + Duration::from_secs(u64::from(request.wait_seconds)),
            },
        );

        LeaseResponse::Queued {
            fencing_token: queued_token,
        }
    }

    pub(super) fn handle_extend(
        &mut self,
        key: &LeaseKey,
        owner_id: &str,
        fencing_token: u64,
        ttl_secs: u64,
    ) -> LeaseResponse {
        let now = Instant::now();
        let expiry = match Self::lease_expiry(now, ttl_secs) {
            Ok(expiry) => expiry,
            Err(response) => return response,
        };

        match authorize_owned_lease(self.core.leases.get(key), owner_id, fencing_token, now) {
            LeaseAuthorization::Missing | LeaseAuthorization::NotOwner => LeaseResponse::NotHeld,
            LeaseAuthorization::Expired => {
                self.end_lease(key, now);
                LeaseResponse::Expired
            }
            LeaseAuthorization::Fenced { current_token } => {
                self.counter_inc("fitz_lease_invalid_token_rejects_total");
                LeaseResponse::Fenced { current_token }
            }
            LeaseAuthorization::Authorized => {
                // Renewal proves continued ownership; it must not mint a new
                // fencing token. The token identifies who currently holds the
                // lease and should only advance on a new acquisition, not on
                // every renewal. Rotating it here made "token changed" ambiguous
                // between "still the same owner, renewed" and "superseded by a
                // new acquirer", which defeats the purpose of the fencing check
                // for clients that fail closed on any token change.
                self.core.leases.renew(key, expiry);
                LeaseResponse::Extended { fencing_token }
            }
        }
    }

    pub(super) fn handle_release(
        &mut self,
        key: &LeaseKey,
        owner_id: &str,
        fencing_token: u64,
    ) -> LeaseResponse {
        let now = Instant::now();

        match authorize_owned_lease(self.core.leases.get(key), owner_id, fencing_token, now) {
            LeaseAuthorization::Missing => LeaseResponse::Released,
            LeaseAuthorization::Authorized => {
                self.core.activity.record(0, 1);
                self.end_lease(key, now);
                LeaseResponse::Released
            }
            LeaseAuthorization::Expired => {
                self.end_lease(key, now);
                LeaseResponse::Released
            }
            LeaseAuthorization::NotOwner => LeaseResponse::NotHeld,
            LeaseAuthorization::Fenced { current_token } => {
                self.counter_inc("fitz_lease_invalid_token_rejects_total");
                LeaseResponse::Fenced { current_token }
            }
        }
    }

    pub(super) fn handle_query(&mut self, key: &LeaseKey) -> LeaseResponse {
        let now = Instant::now();
        if self.settle_expired_lease(key, now) {
            self.refresh_metrics_gauges();
        }
        match self.core.leases.get(key) {
            None => LeaseResponse::NotFound,
            Some(state) => LeaseResponse::Status {
                owner_id: state.record.owner_id.clone(),
                fencing_token: state.record.fencing_token,
                expires_in_secs: state.expiry.duration_since(now).as_secs(),
                pending_waiters: self.pending_waiter_count(key),
            },
        }
    }
}

#[cfg(test)]
mod tests;
