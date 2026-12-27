use super::state_model::{
    rpc_admin_snapshot_due, rpc_timeout_sweep_interval, RpcCallEnd, RpcCorrelationKey,
    RpcFamilyRuntime, RpcLiveCounts, RpcPendingErrorDelivery, RpcState, RPC_FAMILY_FAILED_ERROR,
    RPC_TIMEOUT_ERROR,
};
use crate::domain::metrics::METRIC_CANCELLED_TOTAL;
use crate::domain::protocol::{RpcClientRequest, RpcClientRequestIngress, RpcMessage};
use fitz_core::runtime::envelope::ReplyClaim;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::Envelope;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// The call that a message asks for, and the claim to its terminal answer.
pub(super) struct HandledCall {
    caller_session_id: u64,
    correlation_id: uuid::Uuid,
    reply_claim: ReplyClaim,
}

impl HandledCall {
    pub(super) fn from_envelope(envelope: &Envelope) -> Option<Self> {
        let request = envelope
            .payload::<RpcClientRequestIngress>()
            .map(|ingress| &ingress.request)
            .or_else(|| envelope.payload::<RpcClientRequest>())?;
        let Ok(RpcMessage::Request(call)) = &request.message else {
            return None;
        };
        Some(Self {
            caller_session_id: request.meta.session_id,
            correlation_id: call.correlation_id,
            reply_claim: envelope.reply_claim(),
        })
    }

    fn is_from(&self, caller: &RpcPendingErrorDelivery) -> bool {
        self.caller_session_id == caller.caller_session_id
            && self.correlation_id == caller.correlation_id
    }
}

impl RpcFamilyRuntime<'_> {
    pub(super) fn elapsed_us_saturating(start: Instant) -> u64 {
        start.elapsed().as_micros().try_into().unwrap_or(u64::MAX)
    }

    pub(super) fn release_global_pending(&mut self, count: usize) {
        let count = count.min(self.core.state.global_capacity_reservations);
        if count == 0 {
            return;
        }
        self.core.state.global_capacity_reservations -= count;
        let _ = self.core.global_pending_count.try_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |current| Some(current.saturating_sub(count)),
        );
    }

    /// Count the end of one call for its caller.
    ///
    /// Everything that ends a call goes through here exactly once. A worker can
    /// hold the slot of an ended call for longer; freeing it counts nothing.
    pub(super) fn count_call_end(&mut self, end: RpcCallEnd) {
        if matches!(end, RpcCallEnd::Answered { .. }) {
            self.core.activity.record(0, 1);
        }
        let Some(metrics) = &self.core.metrics else {
            return;
        };
        match end {
            RpcCallEnd::Answered { received_at } => metrics.record_success(received_at),
            RpcCallEnd::Failed { received_at } => metrics.record_failure(received_at),
            RpcCallEnd::Cancelled => metrics.counter_inc(METRIC_CANCELLED_TOTAL),
        }
    }

    /// Count the call that `error` ends, if it ends one.
    pub(super) fn count_failed_call(&mut self, error: &RpcPendingErrorDelivery) {
        if let Some(received_at) = error.ends_call_from {
            self.count_call_end(RpcCallEnd::Failed { received_at });
        }
    }

    /// Take over the answer to a call that was queued or given to a worker.
    ///
    /// Ingress answers a call itself when the family is late or fails. Whoever
    /// claims the reply counts the call, so that it counts once, and by the
    /// answer that its caller got first. The domain claims it when it accepts
    /// or refuses the call.
    pub(super) fn accept_call(
        &mut self,
        envelope: &Envelope,
        family: RouteFamily,
        correlation_id: uuid::Uuid,
    ) {
        if self.undecided_call.take().is_none() {
            return;
        }
        if envelope.try_claim_reply() {
            self.core.activity.record(1, 0);
            self.count_request();
        } else {
            let key = RpcCorrelationKey {
                family,
                correlation_id,
            };
            self.core.state.pending.mark_answered_by_ingress(&key);
        }
    }

    /// Claim the direct answer to the current message. For a call it is a
    /// refusal, and the claim decides who counts it, as in [`Self::accept_call`].
    pub(super) fn claim_answer(&mut self, envelope: &Envelope) -> bool {
        let claimed = envelope.try_claim_reply();
        if let (Some(end), true) = (self.undecided_call.take(), claimed) {
            self.count_request();
            self.count_call_end(end);
        }
        claimed
    }

    fn count_request(&mut self) {
        if let Some(metrics) = &self.core.metrics {
            metrics.record_request();
        }
    }

    /// Discard the state of a family whose handler panicked and answer its callers.
    ///
    /// Nothing remains that could time these calls out later, so this is their
    /// last chance of an answer. The state may be damaged: only plain fields are
    /// read from it, and a second panic must not prevent the reset.
    ///
    /// Ingress answers `handled`, the call the handler was working on, when it
    /// learns of the failure, unless the family had accepted that call. Whichever
    /// claims the reply first does so.
    pub(super) fn reclaim_failed_family_state(&mut self, handled: Option<&HandledCall>) {
        let abandoned = catch_unwind(AssertUnwindSafe(|| self.core.state.waiting_callers()))
            .unwrap_or_default();
        let reserved = self.core.state.global_capacity_reservations;
        self.release_global_pending(reserved);
        self.core.state = RpcState::new();
        self.refresh_metrics_gauges();
        self.sync_admin_snapshot();
        for caller in abandoned {
            let undecided = handled.filter(|call| call.is_from(&caller));
            if let (Some(call), Some(_)) = (undecided, self.undecided_call) {
                self.undecided_call = None;
                if !call.reply_claim.try_claim() {
                    continue;
                }
                self.count_request();
            }
            let _ = catch_unwind(AssertUnwindSafe(|| {
                self.answer_failed_family_caller(caller);
            }));
        }
    }

    fn answer_failed_family_caller(&mut self, caller: RpcPendingErrorDelivery) {
        self.forward_pending_error_deliveries(
            vec![caller],
            crate::wire::error_codes::rpc::ERR_BACKEND_ERROR,
            RPC_FAMILY_FAILED_ERROR,
            "rpc_backend_errors_forwarded_total",
            "rpc_backend_errors_dropped_total",
        );
    }

    pub fn timeout_sweep_interval(&mut self) -> Duration {
        rpc_timeout_sweep_interval(self.core.request_timeout)
    }

    pub(super) fn live_counts(&mut self) -> RpcLiveCounts {
        let state = &self.core.state;
        let workers = state.registration_count();
        RpcLiveCounts {
            workers,
            pending_requests: state.live_request_count(),
        }
    }

    pub(super) fn counter_inc(&mut self, name: &str) {
        if let Some(ref metrics) = self.core.metrics {
            metrics.counter_inc(name);
        }
    }

    pub(super) fn counter_add(&mut self, name: &str, amount: u64) {
        if let Some(ref metrics) = self.core.metrics {
            metrics.counter_add(name, amount);
        }
    }

    pub(super) fn histogram_observe_us(&mut self, name: &str, value_us: u64) {
        if let Some(ref metrics) = self.core.metrics {
            metrics.histogram_observe_us(name, value_us);
        }
    }

    pub(super) fn histogram_observe_elapsed_us(&mut self, name: &str, start: Instant) {
        self.histogram_observe_us(name, Self::elapsed_us_saturating(start));
    }

    /// Show this family's counts to admin reads. Call it before an answer that
    /// the counts must already agree with.
    pub(super) fn publish_live_counts(&mut self) -> RpcLiveCounts {
        let counts = self.live_counts();
        if counts != self.core.last_published {
            self.core.published_counts.publish(counts);
            self.core.last_published = counts;
        }
        counts
    }

    /// Publish the counts without the call whose last chunk is about to leave.
    /// The caller of this publishes again once the call is released or kept.
    pub(super) fn publish_call_as_ended(&mut self) {
        let mut counts = self.live_counts();
        counts.pending_requests = counts.pending_requests.saturating_sub(1);
        self.core.published_counts.publish(counts);
        self.core.last_published = counts;
    }

    pub(super) fn refresh_metrics_gauges(&mut self) {
        let counts = self.publish_live_counts();
        if let Some(metrics) = &self.core.metrics {
            metrics.set_worker_count(counts.workers);
            metrics.set_pending_request_count(counts.pending_requests);
        }
    }

    pub(super) fn expire_timed_out_requests_inline_if_due(&mut self) {
        let now_elapsed_us = Self::elapsed_us_saturating(self.core.snapshot_epoch);
        let interval_us = self
            .timeout_sweep_interval()
            .as_micros()
            .try_into()
            .unwrap_or(u64::MAX);
        let last_elapsed_us = self
            .core
            .last_inline_timeout_elapsed_us
            .load(Ordering::Relaxed);

        if now_elapsed_us.saturating_sub(last_elapsed_us) < interval_us {
            return;
        }

        if self
            .core
            .last_inline_timeout_elapsed_us
            .compare_exchange(
                last_elapsed_us,
                now_elapsed_us,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            self.expire_timed_out_requests_at(Instant::now());
        }
    }

    pub(super) fn expire_timed_out_requests_at(&mut self, now: Instant) {
        self.finish_timed_out_requests_at(now);
        self.retry_full_workers();
    }

    fn finish_timed_out_requests_at(&mut self, now: Instant) {
        let cancellation_grace_period = self.core.cancellation_grace_period;
        let router = &self.core.router;
        let timeout_result = self.core.state.expire_timed_out_with_grace(
            now,
            cancellation_grace_period,
            |family, worker_session_id| {
                Self::worker_frame_loop_busy_time(router, family, worker_session_id, now)
            },
        );

        if timeout_result.removed_pending == 0
            && timeout_result.timed_out_requests == 0
            && timeout_result.cancellations.is_empty()
            && timeout_result.close_worker_sessions.is_empty()
        {
            return;
        }

        self.release_global_pending(timeout_result.removed_pending);
        let timeout_delivery_count = timeout_result.timeout_deliveries.len();
        self.refresh_metrics_gauges();
        self.counter_add(
            "rpc_request_timeouts_total",
            timeout_result.timed_out_requests as u64,
        );
        self.counter_add(
            "rpc_cleanup_pending_removed_total",
            timeout_result.removed_pending as u64,
        );
        if timeout_result.closed_caller_drops > 0 {
            self.counter_add(
                "rpc_timeout_errors_dropped_total",
                timeout_result.closed_caller_drops as u64,
            );
            self.counter_add(
                "rpc_responses_dropped_closed_caller_total",
                timeout_result.closed_caller_drops as u64,
            );
        }
        self.schedule_admin_snapshot(false);
        if timeout_result.removed_pending > 0 {
            self.dispatch_all_queued_requests();
        }

        for cancellation in &timeout_result.cancellations {
            self.forward_worker_cancellation(cancellation);
        }
        for (family, worker_session_id) in timeout_result.close_worker_sessions.iter().copied() {
            self.counter_inc("rpc_cancellation_grace_expired_total");
            self.request_worker_session_close(
                family,
                worker_session_id,
                "RPC cancellation grace period expired",
            );
        }

        tracing::debug!(
            domain = "rpc",
            removed_pending = timeout_result.removed_pending,
            timed_out_requests = timeout_result.timed_out_requests,
            delivered_timeouts = timeout_delivery_count,
            closed_caller_drops = timeout_result.closed_caller_drops,
            pending_len = timeout_result.pending_len,
            "RPC request timeout sweep applied"
        );

        self.forward_pending_error_deliveries(
            timeout_result.timeout_deliveries,
            crate::wire::error_codes::rpc::ERR_TIMEOUT,
            RPC_TIMEOUT_ERROR,
            "rpc_timeout_errors_forwarded_total",
            "rpc_timeout_errors_dropped_total",
        );
    }

    pub(super) fn refresh_admin_snapshot_if_dirty(&mut self) {
        if self.core.snapshot_dirty.load(Ordering::Relaxed) {
            self.maybe_sync_admin_snapshot(true);
        } else if self.core.state.live_request_count() > 0 {
            // The age of a waiting call goes stale without any RPC event.
            self.sync_admin_pending(Instant::now());
        }
    }

    /// Mark the admin snapshot dirty. Forced calls refresh immediately; regular
    /// hot-path updates coalesce until an admin read or another forced refresh.
    pub(super) fn schedule_admin_snapshot(&mut self, force: bool) {
        if force {
            self.core.snapshot_dirty.store(true, Ordering::Relaxed);
            self.maybe_sync_admin_snapshot(true);
            return;
        }

        if self
            .core
            .snapshot_dirty
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        self.maybe_sync_admin_snapshot(false);
    }

    /// Sync the admin snapshot when the snapshot interval elapses or a caller forces it.
    ///
    /// Even forced snapshots are still point-in-time copies of the sink's current
    /// in-memory state, not linearizable reads of concurrent RPC activity.
    pub(super) fn maybe_sync_admin_snapshot(&mut self, force: bool) {
        #[cfg(feature = "bench-no-snapshot")]
        if !force {
            return;
        }

        let now_elapsed_us = Self::elapsed_us_saturating(self.core.snapshot_epoch);
        let last_snapshot_elapsed_us = self.core.last_snapshot_elapsed_us.load(Ordering::Relaxed);
        let snapshot_dirty = self.core.snapshot_dirty.load(Ordering::Relaxed);

        if !rpc_admin_snapshot_due(
            snapshot_dirty,
            force,
            now_elapsed_us,
            last_snapshot_elapsed_us,
        ) {
            return;
        }

        if self
            .core
            .snapshot_syncing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        if !self.core.snapshot_dirty.swap(false, Ordering::AcqRel) {
            self.core.snapshot_syncing.store(false, Ordering::Release);
            return;
        }

        let snapshot_start = Instant::now();
        self.sync_admin_snapshot();
        let snapshot_time_us = Self::elapsed_us_saturating(snapshot_start);
        self.core.last_snapshot_elapsed_us.store(
            Self::elapsed_us_saturating(self.core.snapshot_epoch),
            Ordering::Relaxed,
        );
        self.core.snapshot_syncing.store(false, Ordering::Release);
        self.histogram_observe_us("rpc_admin_snapshot_us", snapshot_time_us);
    }

    /// Copy a point-in-time view of live in-memory RPC state into the admin read
    /// model for the current broker process only.
    ///
    /// This snapshot is intentionally coalesced and may lag very recent subscribe,
    /// unsubscribe, timeout, or cleanup mutations by up to the current sync
    /// interval. It is an operational view, not a durable recovery log.
    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    pub(super) fn sync_admin_snapshot(&mut self) {
        let registrations = &self.core.state.registrations;
        let workers = registrations.values().filter_map(|worker| {
            let route = worker.addr.route().as_str();
            let realm = route.strip_prefix("rpc://")?.split('/').next()?;
            let registered_at = worker.registered_at_rfc3339();
            Some(crate::control::admin::RpcWorker::snapshot(
                worker.addr.family().as_u64(),
                worker.session_id,
                realm,
                route,
                &registered_at,
                worker.requests_handled,
                worker.average_latency_ms(),
            ))
        });
        self.core
            .admin_read_model
            .replace_rpc_family_workers(self.core.family.as_u64(), workers.collect());
        self.sync_admin_pending(Instant::now());
    }

    /// Copy the live calls and their current age into the admin read model.
    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    fn sync_admin_pending(&mut self, snapshot_now: Instant) {
        let calls = &self.core.state.pending;
        let mut pending = Vec::new();
        pending.extend(calls.iter_queued().map(|(correlation_key, queued)| {
            crate::control::admin::RpcPendingRequest::snapshot(
                queued.caller_inbox_addr.family().as_u64(),
                &correlation_key.correlation_id,
                queued.request.route.as_str(),
                &queued.submitted_at_rfc3339(),
                queued.age_seconds(snapshot_now),
                None,
            )
        }));
        pending.extend(calls.iter_pending().map(|(correlation_key, pending)| {
            crate::control::admin::RpcPendingRequest::snapshot(
                pending.worker_addr.family().as_u64(),
                &correlation_key.correlation_id,
                pending.dispatch_info.route.as_str(),
                &pending.submitted_at_rfc3339(),
                pending.age_seconds(snapshot_now),
                Some(pending.worker_session_id.to_string()),
            )
        }));
        self.core
            .admin_read_model
            .replace_rpc_family_pending(self.core.family.as_u64(), pending);
    }
}
