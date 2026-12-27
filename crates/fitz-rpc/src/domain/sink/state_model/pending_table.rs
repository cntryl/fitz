use super::{
    BinaryHeap, ExpiringPendingRequest, FxBuildHasher, HashMap, HashSet, Route, RouteFamily,
    RpcCallPhase, RpcCancellationDisposition, RpcCorrelationKey, RpcFastMap,
    RpcPendingCleanupResult, RpcPendingDispatchInfo, RpcPendingErrorDelivery, RpcPendingRequest,
    RpcQueuedRequest, RpcRegistrationId, RpcWorkerKey, RPC_MAX_CANCELLATION_GRACE_DEFERRAL,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

const EXPIRATION_HEAP_STALE_ENTRY_ALLOWANCE: usize = 256;
const EXPIRATION_HEAP_LIVE_ENTRY_MULTIPLIER: usize = 2;

/// Owns live queued and dispatched requests and their expiration indexes.
pub(in crate::domain::sink) struct RpcPendingTable {
    pending: RpcFastMap<RpcCorrelationKey, RpcPendingRequest>,
    /// Cancelled calls whose registration was removed before cleanup. Index
    /// just these calls so new registrations need no scan of pending work.
    unregistered: RpcFastMap<RpcWorkerKey, HashSet<RpcCorrelationKey>>,
    worker_invocations: RpcFastMap<RpcCorrelationKey, RpcCorrelationKey>,
    expirations: BinaryHeap<ExpiringPendingRequest>,
    route_counts: RpcFastMap<(RouteFamily, Route), usize>,
    queued: RpcFastMap<RpcCorrelationKey, RpcQueuedRequest>,
    queued_bytes: RpcFastMap<RouteFamily, usize>,
    queue_byte_limit: usize,
    queued_expirations: BinaryHeap<ExpiringPendingRequest>,
}

#[derive(Debug)]
pub(in crate::domain::sink) enum RpcPendingResponseDisposition {
    Missing,
    WrongWorker {
        owner_worker_session_id: u64,
    },
    Forward {
        pending: RpcPendingDispatchInfo,
        stream_end: bool,
    },
    CancelledResponse {
        stream_end: bool,
    },
    InvalidSequence {
        pending: RpcPendingDispatchInfo,
        expected_seq: u64,
    },
}

impl RpcPendingTable {
    pub(in crate::domain::sink) fn new() -> Self {
        Self {
            pending: HashMap::with_capacity_and_hasher(256, FxBuildHasher),
            unregistered: HashMap::with_hasher(FxBuildHasher),
            worker_invocations: HashMap::with_capacity_and_hasher(256, FxBuildHasher),
            expirations: BinaryHeap::with_capacity(256),
            route_counts: HashMap::with_capacity_and_hasher(64, FxBuildHasher),
            queued: HashMap::with_capacity_and_hasher(256, FxBuildHasher),
            queued_bytes: HashMap::with_hasher(FxBuildHasher),
            queue_byte_limit: super::constants::RPC_MAX_QUEUED_BYTES,
            queued_expirations: BinaryHeap::with_capacity(256),
        }
    }

    pub(super) fn can_queue(
        &self,
        request: &crate::domain::RpcRequest,
        trace_context: Option<&bytes::Bytes>,
    ) -> bool {
        let used = self
            .queued_bytes
            .get(&request.family_id)
            .copied()
            .unwrap_or(0);
        let remaining = self.queue_byte_limit.saturating_sub(used);
        RpcQueuedRequest::retained_bytes(request, trace_context) <= remaining
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn set_queue_byte_limit(&mut self, limit: usize) {
        self.queue_byte_limit = limit;
    }

    pub(in crate::domain::sink) fn track_queued_for_family(
        &mut self,
        family: RouteFamily,
        correlation_id: uuid::Uuid,
        queued: RpcQueuedRequest,
    ) {
        let key = RpcCorrelationKey {
            family,
            correlation_id,
        };
        self.queued_expirations.push(ExpiringPendingRequest {
            expires_at: queued.expires_at,
            key,
        });
        let used = self.queued_bytes.entry(family).or_default();
        let bytes = queued.bytes();
        if let Some(previous) = self.queued.insert(key, queued) {
            *used -= previous.bytes();
        }
        *used += bytes;
        self.compact_queued_expirations_if_needed();
    }

    /// Remember that ingress answered and counted an admitted call.
    pub(in crate::domain::sink) fn mark_answered_by_ingress(&mut self, key: &RpcCorrelationKey) {
        if let Some(queued) = self.queued.get_mut(key) {
            queued.answered_by_ingress = true;
        } else if let Some(pending) = self.pending.get_mut(key) {
            pending.dispatch_info.answered_by_ingress = true;
        }
    }

    /// Whether the caller of `key` still waits for an answer.
    pub(in crate::domain::sink) fn caller_waits(&self, key: &RpcCorrelationKey) -> bool {
        self.pending.get(key).map_or_else(
            || {
                self.queued
                    .get(key)
                    .is_some_and(|queued| !queued.answered_by_ingress)
            },
            |pending| {
                pending.dispatch_info.caller_inbox_addr.is_some()
                    && !pending.dispatch_info.answered_by_ingress
            },
        )
    }

    pub(in crate::domain::sink) fn remove_queued_for_family(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> Option<RpcQueuedRequest> {
        let queued = self.queued.remove(&RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        })?;
        let used = self.queued_bytes.get_mut(&family).expect("tracked family");
        *used -= queued.bytes();
        if *used == 0 {
            self.queued_bytes.remove(&family);
        }
        self.compact_queued_expirations_if_needed();
        Some(queued)
    }

    pub(in crate::domain::sink) fn queued_caller_session_id(
        &self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> Option<u64> {
        self.queued
            .get(&RpcCorrelationKey {
                family,
                correlation_id: *correlation_id,
            })
            .map(|queued| queued.caller_session_id)
    }

    pub(in crate::domain::sink) fn cancel_pending_for_caller(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        caller_session_id: u64,
        expires_at: Instant,
    ) -> RpcCancellationDisposition {
        let key = RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        };
        let Some(pending) = self
            .pending
            .get(&key)
            .filter(|pending| pending.dispatch_info.caller_session_id == caller_session_id)
        else {
            return RpcCancellationDisposition::UnauthorizedOrUnknown;
        };
        match pending.phase {
            RpcCallPhase::Live => {}
            RpcCallPhase::CleanupConfirmed => return RpcCancellationDisposition::WorkerFinished,
            RpcCallPhase::AwaitingCleanup | RpcCallPhase::CloseRequested => {
                return RpcCancellationDisposition::AlreadyCancelled;
            }
        }
        let worker_session_id = pending.worker_session_id;
        let supports_cancellation = pending.supports_cancellation;
        if supports_cancellation {
            self.begin_cancellation(key, expires_at);
        }
        RpcCancellationDisposition::Dispatched {
            worker_session_id,
            supports_cancellation,
        }
    }

    /// Detaches the caller of a live call and starts the cancellation grace.
    ///
    /// The call stays in the table, holding its worker's slot, until the worker
    /// confirms cleanup or its session is cleaned up.
    pub(in crate::domain::sink) fn begin_cancellation(
        &mut self,
        key: RpcCorrelationKey,
        expires_at: Instant,
    ) {
        let Some(pending) = self.pending.get_mut(&key) else {
            return;
        };
        pending.phase = RpcCallPhase::AwaitingCleanup;
        pending.dispatch_info.caller_inbox_addr = None;
        pending.expires_at = expires_at;
        self.expirations
            .push(ExpiringPendingRequest { expires_at, key });
        self.compact_pending_expirations_if_needed();
    }

    /// Finds the call that a worker with cancellation support received under
    /// `invocation_id`.
    pub(in crate::domain::sink) fn cancellable_invocation_mut(
        &mut self,
        family: RouteFamily,
        invocation_id: &uuid::Uuid,
        worker_session_id: u64,
    ) -> Option<(RpcCorrelationKey, &mut RpcPendingRequest)> {
        let key = *self.worker_invocations.get(&RpcCorrelationKey {
            family,
            correlation_id: *invocation_id,
        })?;
        let pending = self.pending.get_mut(&key)?;
        (pending.worker_session_id == worker_session_id && pending.supports_cancellation)
            .then_some((key, pending))
    }

    pub(in crate::domain::sink) fn mark_close_requested(
        &mut self,
        key: RpcCorrelationKey,
    ) -> Option<u64> {
        let pending = self.pending.get_mut(&key)?;
        if pending.phase != RpcCallPhase::AwaitingCleanup {
            return None;
        }
        pending.phase = RpcCallPhase::CloseRequested;
        let worker_session_id = pending.worker_session_id;
        Some(worker_session_id)
    }

    pub(in crate::domain::sink) fn mark_worker_close_requested(
        &mut self,
        family: RouteFamily,
        worker_session_id: u64,
    ) {
        for (key, pending) in &mut self.pending {
            if key.family == family
                && pending.worker_session_id == worker_session_id
                && pending.phase == RpcCallPhase::AwaitingCleanup
            {
                pending.phase = RpcCallPhase::CloseRequested;
            }
        }
    }

    /// Records the worker's frame-loop busy time when a cancellation grace starts.
    pub(in crate::domain::sink) fn start_grace_busy_accounting(
        &mut self,
        key: RpcCorrelationKey,
        busy_time: Option<std::time::Duration>,
    ) {
        if let Some(pending) = self.pending.get_mut(&key) {
            if pending.phase == RpcCallPhase::AwaitingCleanup {
                pending.grace_busy_baseline = busy_time;
            }
        }
    }

    /// Pushes an expired grace back by the time the worker's frame loop spent
    /// busy since the grace was last credited, so the grace only runs while the
    /// loop is free to read the cleanup ACK. Total deferral per cancellation is
    /// capped at `RPC_MAX_CANCELLATION_GRACE_DEFERRAL`; once the cap is reached
    /// this returns `false`, allowing the caller to request worker close.
    /// Returns whether it was deferred.
    pub(in crate::domain::sink) fn defer_grace_for_busy_frame_loop(
        &mut self,
        key: RpcCorrelationKey,
        busy_time: Option<std::time::Duration>,
    ) -> bool {
        let Some(pending) = self.pending.get_mut(&key) else {
            return false;
        };
        let (Some(busy_time), Some(baseline)) = (busy_time, pending.grace_busy_baseline) else {
            return false;
        };
        let remaining_ceiling =
            RPC_MAX_CANCELLATION_GRACE_DEFERRAL.saturating_sub(pending.grace_deferred);
        let unpaid = busy_time.saturating_sub(baseline).min(remaining_ceiling);
        if unpaid.is_zero() {
            return false;
        }
        pending.grace_busy_baseline = Some(busy_time);
        pending.grace_deferred += unpaid;
        pending.expires_at += unpaid;
        let expires_at = pending.expires_at;
        self.expirations
            .push(ExpiringPendingRequest { expires_at, key });
        self.compact_pending_expirations_if_needed();
        true
    }

    pub(in crate::domain::sink) fn retry_close_for_worker(
        &mut self,
        family: RouteFamily,
        worker_session_id: u64,
        expires_at: Instant,
    ) {
        let keys: Vec<_> = self
            .pending
            .iter_mut()
            .filter_map(|(key, pending)| {
                if key.family == family
                    && pending.worker_session_id == worker_session_id
                    && pending.phase.awaits_cleanup()
                {
                    pending.phase = RpcCallPhase::AwaitingCleanup;
                    pending.grace_busy_baseline = None;
                    pending.expires_at = expires_at;
                    Some(*key)
                } else {
                    None
                }
            })
            .collect();
        self.expirations.extend(
            keys.into_iter()
                .map(|key| ExpiringPendingRequest { expires_at, key }),
        );
        self.compact_pending_expirations_if_needed();
    }

    pub(in crate::domain::sink) fn queued_keys_for_session(
        &self,
        session_id: u64,
    ) -> Vec<RpcCorrelationKey> {
        self.queued
            .iter()
            .filter_map(|(key, queued)| (queued.caller_session_id == session_id).then_some(*key))
            .collect()
    }

    pub(in crate::domain::sink) fn contains_correlation_in_family(
        &self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> bool {
        let key = RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        };
        self.pending.contains_key(&key)
            || self.queued.contains_key(&key)
            || self.worker_invocations.contains_key(&key)
    }

    pub(in crate::domain::sink) fn live_len(&self) -> usize {
        self.pending.len() + self.queued.len()
    }

    /// Reserves one unit of global pending capacity without oversubscribing the shared limit.
    pub(in crate::domain::sink) fn reserve_global_capacity(
        &self,
        global_pending_count: Option<&AtomicUsize>,
        global_pending_capacity: usize,
    ) -> Option<bool> {
        let Some(global_pending_count) = global_pending_count else {
            return (self.live_len() < global_pending_capacity).then_some(false);
        };
        let mut current = global_pending_count.load(Ordering::Acquire);
        loop {
            if current >= global_pending_capacity {
                return None;
            }
            match global_pending_count.compare_exchange_weak(
                current,
                current.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(true),
                Err(observed) => current = observed,
            }
        }
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn queued_len(&self) -> usize {
        self.queued.len()
    }

    pub(in crate::domain::sink) fn iter_queued(
        &self,
    ) -> impl Iterator<Item = (&RpcCorrelationKey, &RpcQueuedRequest)> {
        self.queued.iter()
    }

    pub(in crate::domain::sink) fn iter_pending(
        &self,
    ) -> impl Iterator<Item = (&RpcCorrelationKey, &RpcPendingRequest)> {
        self.pending.iter()
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn get_pending(
        &self,
        key: &RpcCorrelationKey,
    ) -> Option<&RpcPendingRequest> {
        self.pending.get(key)
    }

    pub(in crate::domain::sink) fn pending_for_key(
        &self,
        key: &RpcCorrelationKey,
    ) -> Option<&RpcPendingRequest> {
        self.pending.get(key)
    }

    pub(in crate::domain::sink) fn next_expired_pending_key(
        &mut self,
        now: Instant,
    ) -> Option<RpcCorrelationKey> {
        while self
            .expirations
            .peek()
            .is_some_and(|entry| entry.expires_at <= now)
        {
            let expiring = self.expirations.pop().expect("pending expiration entry");
            if self.pending.get(&expiring.key).is_some_and(|pending| {
                pending.phase != RpcCallPhase::CloseRequested
                    && pending.expires_at == expiring.expires_at
            }) {
                return Some(expiring.key);
            }
        }
        None
    }

    pub(in crate::domain::sink) fn next_expired_queued_key(
        &mut self,
        now: Instant,
    ) -> Option<RpcCorrelationKey> {
        while self
            .queued_expirations
            .peek()
            .is_some_and(|entry| entry.expires_at <= now)
        {
            let expiring = self
                .queued_expirations
                .pop()
                .expect("queued expiration entry");
            if self
                .queued
                .get(&expiring.key)
                .is_some_and(|queued| queued.expires_at == expiring.expires_at)
            {
                return Some(expiring.key);
            }
        }
        None
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn track_pending(
        &mut self,
        correlation_id: uuid::Uuid,
        pending: RpcPendingRequest,
    ) -> usize {
        self.track_pending_for_family(RouteFamily::new(1), correlation_id, pending)
    }

    pub(in crate::domain::sink) fn track_pending_for_family(
        &mut self,
        family: RouteFamily,
        correlation_id: uuid::Uuid,
        mut pending: RpcPendingRequest,
    ) -> usize {
        let key = RpcCorrelationKey {
            family,
            correlation_id,
        };
        let expires_at = pending.expires_at;
        let route = pending.dispatch_info.route.clone();
        pending.dispatch_info.worker_correlation_id = if pending.supports_cancellation {
            loop {
                let id = uuid::Uuid::new_v4();
                if !self.contains_correlation_in_family(family, &id) && id != correlation_id {
                    break id;
                }
            }
        } else {
            correlation_id
        };
        let invocation = RpcCorrelationKey {
            family,
            correlation_id: pending.dispatch_info.worker_correlation_id,
        };
        if let Some(replaced) = self.pending.insert(key, pending) {
            self.worker_invocations.remove(&RpcCorrelationKey {
                family,
                correlation_id: replaced.dispatch_info.worker_correlation_id,
            });
            self.decrement_route_count(family, &replaced.dispatch_info.route);
        }
        self.worker_invocations.insert(invocation, key);
        *self.route_counts.entry((family, route)).or_default() += 1;
        self.expirations
            .push(ExpiringPendingRequest { expires_at, key });
        self.compact_pending_expirations_if_needed();
        self.pending.len()
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn pending_for_response(
        &mut self,
        correlation_id: &uuid::Uuid,
        worker_session_id: u64,
        seq: u64,
        stream_end: bool,
    ) -> RpcPendingResponseDisposition {
        self.pending_for_response_in_family(
            RouteFamily::new(1),
            correlation_id,
            worker_session_id,
            seq,
            stream_end,
        )
    }

    pub(in crate::domain::sink) fn pending_for_response_in_family(
        &self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        worker_session_id: u64,
        seq: u64,
        stream_end: bool,
    ) -> RpcPendingResponseDisposition {
        let key = RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        };
        let Some(pending) = self.pending.get(&key) else {
            return RpcPendingResponseDisposition::Missing;
        };
        if pending.worker_session_id != worker_session_id {
            return RpcPendingResponseDisposition::WrongWorker {
                owner_worker_session_id: pending.worker_session_id,
            };
        }

        if pending.phase.awaits_cleanup() {
            // A terminal frame does not prove that the handler's cleanup has
            // finished. Retain execution credit until its cleanup acknowledgment
            // or worker session cleanup, including cancel/completion races.
            return RpcPendingResponseDisposition::CancelledResponse { stream_end };
        }

        let expected_seq = pending.next_expected_seq;
        let sequence_exhausted = !stream_end && expected_seq == u64::MAX;
        if seq != expected_seq || sequence_exhausted {
            return RpcPendingResponseDisposition::InvalidSequence {
                pending: pending.dispatch_info(),
                expected_seq,
            };
        }

        // Deliberately does not advance the sequence or drop the request here.
        // Delivery can still fail, and a stream whose cursor moved past a
        // chunk the caller never received presents later chunks as
        // contiguous. `commit_response_delivery` runs once the chunk is
        // actually handed over.
        RpcPendingResponseDisposition::Forward {
            pending: pending.dispatch_info(),
            stream_end,
        }
    }

    /// Advance past a chunk the caller has actually received.
    ///
    /// Returns `false` when the request is already gone. A `stream_end` chunk
    /// completes the request and drops it.
    pub(in crate::domain::sink) fn commit_response_delivery(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        stream_end: bool,
    ) -> bool {
        let key = RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        };
        if stream_end {
            return self.remove(&key).is_some();
        }
        let Some(pending) = self.pending.get_mut(&key) else {
            return false;
        };
        pending.next_expected_seq = pending.next_expected_seq.saturating_add(1);
        pending.delivery_retries = 0;
        true
    }

    /// Record that a chunk could not be handed to the caller, returning how
    /// many consecutive delivery failures this request has now seen.
    ///
    /// The sequence stays put, so the worker may resend the same chunk.
    pub(in crate::domain::sink) fn record_delivery_failure(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> u32 {
        let key = RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        };
        let Some(pending) = self.pending.get_mut(&key) else {
            return u32::MAX;
        };
        pending.delivery_retries = pending.delivery_retries.saturating_add(1);
        pending.delivery_retries
    }

    pub(in crate::domain::sink) fn has_pending_for_route(
        &self,
        family: RouteFamily,
        route: &Route,
    ) -> bool {
        self.route_counts.contains_key(&(family, route.clone()))
    }

    pub(in crate::domain::sink) fn remove(
        &mut self,
        key: &RpcCorrelationKey,
    ) -> Option<RpcPendingRequest> {
        let pending = self.pending.remove(key)?;
        if pending.phase.awaits_cleanup() && !self.unregistered.is_empty() {
            let worker = RpcWorkerKey::from_parts(&pending.worker_addr, pending.worker_session_id);
            if let Some(calls) = self.unregistered.get_mut(&worker) {
                calls.remove(key);
                if calls.is_empty() {
                    self.unregistered.remove(&worker);
                }
            }
        }
        self.worker_invocations.remove(&RpcCorrelationKey {
            family: key.family,
            correlation_id: pending.dispatch_info.worker_correlation_id,
        });
        self.decrement_route_count(key.family, &pending.dispatch_info.route);
        self.compact_pending_expirations_if_needed();
        Some(pending)
    }

    pub(in crate::domain::sink) fn resolve_worker_response_correlation(
        &self,
        family: RouteFamily,
        worker_session_id: u64,
        worker_id: uuid::Uuid,
    ) -> Option<uuid::Uuid> {
        self.worker_invocations
            .get(&RpcCorrelationKey {
                family,
                correlation_id: worker_id,
            })
            .filter(|key| {
                self.pending
                    .get(key)
                    .is_some_and(|pending| pending.worker_session_id == worker_session_id)
            })
            .map(|key| key.correlation_id)
            .or_else(|| {
                // Preserve legacy wrong-worker diagnostics without accepting a
                // caller correlation as a negotiated invocation identity.
                self.pending
                    .get(&RpcCorrelationKey {
                        family,
                        correlation_id: worker_id,
                    })
                    .filter(|pending| !pending.supports_cancellation)
                    .map(|_| worker_id)
            })
    }

    fn compact_pending_expirations_if_needed(&mut self) {
        let limit = expiration_heap_limit(self.pending.len());
        if self.expirations.len() <= limit {
            return;
        }
        self.expirations = self
            .pending
            .iter()
            .map(|(key, pending)| ExpiringPendingRequest {
                expires_at: pending.expires_at,
                key: *key,
            })
            .collect();
    }

    fn compact_queued_expirations_if_needed(&mut self) {
        let limit = expiration_heap_limit(self.queued.len());
        if self.queued_expirations.len() <= limit {
            return;
        }
        self.queued_expirations = self
            .queued
            .iter()
            .map(|(key, queued)| ExpiringPendingRequest {
                expires_at: queued.expires_at,
                key: *key,
            })
            .collect();
    }

    fn decrement_route_count(&mut self, family: RouteFamily, route: &Route) {
        let key = (family, route.clone());
        let Some(count) = self.route_counts.get_mut(&key) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            self.route_counts.remove(&key);
        }
    }

    /// Detaches every live call made by a disconnected caller session and
    /// returns those calls. They keep their workers' slots.
    pub(in crate::domain::sink) fn detach_caller(
        &mut self,
        session_id: u64,
    ) -> Vec<RpcCorrelationKey> {
        self.pending
            .iter_mut()
            .filter(|(_, pending)| {
                pending.dispatch_info.caller_session_id == session_id
                    && pending.dispatch_info.caller_inbox_addr.is_some()
            })
            .map(|(key, pending)| {
                pending.dispatch_info.caller_inbox_addr = None;
                *key
            })
            .collect()
    }

    /// Removes every call assigned to a disconnected worker session.
    pub(in crate::domain::sink) fn cleanup_worker_session(
        &mut self,
        session_id: u64,
    ) -> RpcPendingCleanupResult {
        let mut cleanup =
            self.remove_matching(|_, pending| pending.worker_session_id == session_id);
        // A session that called itself is gone as a caller too.
        let mut own_calls = 0;
        cleanup.disconnect_deliveries.retain(|delivery| {
            let own = delivery.caller_session_id == session_id;
            own_calls += usize::from(own && delivery.ends_call_from.is_some());
            !own
        });
        cleanup.own_calls = own_calls;
        cleanup
    }

    pub(in crate::domain::sink) fn cleanup_registration(
        &mut self,
        worker: RpcWorkerKey,
        registration_id: RpcRegistrationId,
    ) -> RpcPendingCleanupResult {
        // Unregistering stops future dispatch; it is not a cleanup
        // acknowledgment for execution already canceled by the broker.
        let mut awaiting_cleanup = HashSet::new();
        let cleanup = self.remove_matching(|key, pending| {
            if pending.dispatch_info.registration_id != registration_id {
                return false;
            }
            if pending.phase.awaits_cleanup() {
                awaiting_cleanup.insert(key);
                return false;
            }
            true
        });
        if !awaiting_cleanup.is_empty() {
            self.unregistered.insert(worker, awaiting_cleanup);
        }
        cleanup
    }

    /// Transfer only outstanding cleanup slots to a new registration of the
    /// same session and pattern. Keep the original invocation identities.
    pub(super) fn restore_cleanup_credit(
        &mut self,
        worker: &RpcWorkerKey,
        registration_id: RpcRegistrationId,
    ) -> usize {
        let Some(calls) = self.unregistered.remove(worker) else {
            return 0;
        };
        for key in &calls {
            let pending = self.pending.get_mut(key).expect("indexed cleanup call");
            pending.dispatch_info.registration_id = registration_id;
        }
        calls.len()
    }

    /// Removes the selected calls and lists the callers that still need an answer.
    fn remove_matching(
        &mut self,
        mut selected: impl FnMut(RpcCorrelationKey, &RpcPendingRequest) -> bool,
    ) -> RpcPendingCleanupResult {
        let keys: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(key, pending)| selected(*key, pending).then_some(*key))
            .collect();
        let mut disconnect_deliveries = Vec::new();
        let mut routes = Vec::new();
        for key in &keys {
            let pending = self.remove(key).expect("selected pending request");
            routes.push((key.family, pending.dispatch_info.route.clone()));
            let ends_call_from = pending.dispatch_info.uncounted_since();
            if let Some(caller_inbox_addr) = pending.dispatch_info.caller_inbox_addr {
                disconnect_deliveries.push(RpcPendingErrorDelivery {
                    correlation_id: key.correlation_id,
                    caller_session_id: pending.dispatch_info.caller_session_id,
                    caller_inbox_addr,
                    ends_call_from,
                });
            }
        }
        RpcPendingCleanupResult {
            routes,
            removed_pending: keys.len(),
            disconnect_deliveries,
            own_calls: 0,
        }
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn len(&self) -> usize {
        self.pending.len()
    }
}

fn expiration_heap_limit(live_entries: usize) -> usize {
    live_entries
        .saturating_mul(EXPIRATION_HEAP_LIVE_ENTRY_MULTIPLIER)
        .saturating_add(EXPIRATION_HEAP_STALE_ENTRY_ALLOWANCE)
}

#[cfg(test)]
mod tests;
