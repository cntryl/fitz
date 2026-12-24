//! Cooperative cancellation controls at the RPC family-actor boundary.

use super::state_model::{
    RpcCancellationAckDisposition, RpcCancellationDisposition, RpcEndedCall, RpcFamilyRuntime,
    RpcWorkerCancellation, RPC_CANCELLATION_CLOSE_RETRY_INTERVAL, RPC_WORKER_STALL_LIMIT,
    RPC_WORKER_STALL_LIMIT_WHEN_MEMORY_IS_SHORT,
};
use crate::wire::rpc_codec::{
    RpcCancellationMessage, RpcCancellationReason, RpcCancellationResult,
};
use fitz_core::runtime::routing::{session_inbox_address, RouteFamily};
use fitz_core::runtime::{Envelope, SessionCloseRequest};
use uuid::Uuid;

impl RpcFamilyRuntime<'_> {
    pub(super) fn handle_cancellation_frame(
        &mut self,
        meta: &fitz_core::runtime::ClientFrameMeta,
        payload: &[u8],
    ) {
        let message = match crate::wire::rpc_codec::parse_cancellation_message(payload) {
            Ok(message) => message,
            Err(error) => {
                self.counter_inc("rpc_cancellation_malformed_total");
                tracing::debug!(
                    domain = "rpc",
                    session_id = meta.session_id,
                    error = %error,
                    "Malformed RPC cancellation control"
                );
                return;
            }
        };

        match message {
            RpcCancellationMessage::CallerCancel {
                correlation_id,
                reason,
            } => self.handle_caller_cancellation(meta, correlation_id, reason),
            RpcCancellationMessage::WorkerCleanupAck { correlation_id } => {
                self.handle_worker_cancellation_ack(meta, correlation_id);
            }
        }
    }

    fn handle_caller_cancellation(
        &mut self,
        meta: &fitz_core::runtime::ClientFrameMeta,
        correlation_id: Uuid,
        reason: RpcCancellationReason,
    ) {
        self.counter_inc("rpc_cancellation_requested_total");
        let disposition = self.core.state.cancel_request_for_caller(
            meta.route_family,
            &correlation_id,
            meta.session_id,
            std::time::Instant::now(),
            self.core.cancellation_grace_period,
        );
        let result = match disposition {
            RpcCancellationDisposition::QueuedRemoved => {
                self.release_global_pending(1);
                let pending_len = self.core.state.live_request_count();
                self.gauge_set("rpc_pending_requests", pending_len as u64);
                self.schedule_admin_snapshot(false);
                self.counter_inc("rpc_cancellation_queued_removed_total");
                RpcCancellationResult::QueuedRemoved
            }
            RpcCancellationDisposition::Dispatched {
                worker_session_id,
                supports_cancellation,
            } => {
                self.schedule_admin_snapshot(false);
                if supports_cancellation {
                    let cancellation = RpcWorkerCancellation {
                        family: meta.route_family,
                        correlation_id,
                        worker_session_id,
                        reason,
                    };
                    if self.forward_worker_cancellation(&cancellation) {
                        RpcCancellationResult::Forwarded
                    } else {
                        RpcCancellationResult::ForwardingFailed
                    }
                } else {
                    self.counter_inc("rpc_cancellation_unsupported_total");
                    RpcCancellationResult::WorkerUnsupported
                }
            }
            RpcCancellationDisposition::WorkerFinished => {
                self.counter_inc("rpc_cancellation_worker_finished_total");
                self.settle_released_call(meta.route_family);
                RpcCancellationResult::Forwarded
            }
            RpcCancellationDisposition::AlreadyCancelled => {
                self.counter_inc("rpc_cancellation_duplicate_total");
                RpcCancellationResult::AlreadyTerminal
            }
            RpcCancellationDisposition::UnauthorizedOrUnknown => {
                self.counter_inc("rpc_cancellation_unknown_or_unauthorized_total");
                RpcCancellationResult::UnauthorizedOrUnknown
            }
        };
        self.forward_cancellation_result(
            meta.session_id,
            meta.route_family,
            correlation_id,
            result,
        );
    }

    fn handle_worker_cancellation_ack(
        &mut self,
        meta: &fitz_core::runtime::ClientFrameMeta,
        correlation_id: Uuid,
    ) {
        self.note_worker_progress(meta.route_family, meta.session_id);
        match self.core.state.acknowledge_cancellation(
            meta.route_family,
            &correlation_id,
            meta.session_id,
        ) {
            RpcCancellationAckDisposition::Released => {
                self.counter_inc("rpc_cancellation_acknowledged_total");
                self.settle_released_call(meta.route_family);
            }
            RpcCancellationAckDisposition::Recorded => {
                self.counter_inc("rpc_cancellation_acknowledged_total");
            }
            RpcCancellationAckDisposition::Rejected => {
                // Supporting workers acknowledge every completed invocation, even
                // if the caller completed normally before a late cancellation.
                self.counter_inc("rpc_cancellation_ack_ignored_total");
            }
        }
    }

    /// Ends a call whose response stream cannot continue and settles its slot.
    ///
    /// A worker that supports cancellation is told to stop. Returns `None` when
    /// another path already ended the call.
    pub(super) fn end_broken_stream(
        &mut self,
        family: RouteFamily,
        correlation_id: &Uuid,
    ) -> Option<RpcEndedCall> {
        let grace_expires_at = std::time::Instant::now() + self.core.cancellation_grace_period;
        let ended = self.core.state.end_call(
            family,
            correlation_id,
            RpcCancellationReason::CallerDisconnected,
            grace_expires_at,
        )?;
        self.counter_inc(crate::domain::metrics::METRIC_FAILURE_TOTAL);
        match &ended {
            RpcEndedCall::Released => {
                self.counter_inc("rpc_cleanup_pending_removed_total");
                self.settle_released_call(family);
            }
            RpcEndedCall::Stopping(cancellation) => {
                self.schedule_admin_snapshot(false);
                self.forward_worker_cancellation(cancellation);
            }
        }
        Some(ended)
    }

    /// A worker that answers is at work, and waiting calls may be offered to it
    /// again.
    pub(super) fn note_worker_progress(&mut self, family: RouteFamily, worker_session_id: u64) {
        self.core
            .state
            .registrations
            .record_answer(worker_session_id, std::time::Instant::now());
        if self.core.state.offer_again(family, worker_session_id) {
            self.dispatch_queued_requests_for_family(family);
        }
    }

    /// Closes workers whose connection has taken no data for too long although
    /// some waits, and that answered nothing in that time. They stopped reading
    /// and would hold their queued calls and the memory for them forever.
    ///
    /// When the memory that all connections share is short, those that hold the
    /// most of it go sooner, until enough is free.
    pub(super) fn close_workers_that_stopped_reading(&mut self, now: std::time::Instant) {
        let family = self.core.family;
        let mut stalled: Vec<_> = self
            .core
            .state
            .registrations
            .worker_sessions()
            .filter_map(|(session_id, last_answer)| {
                let inbox = session_inbox_address(family, session_id);
                let stall = self.core.router.resolve_sink(&inbox)?.write_stall()?;
                let since = last_answer.map_or(stall.since, |answer| answer.max(stall.since));
                Some((session_id, stall, now.saturating_duration_since(since)))
            })
            .collect();
        stalled.sort_unstable_by_key(|(_, stall, _)| std::cmp::Reverse(stall.held_bytes));
        let mut shortfall = stalled
            .first()
            .map_or(0, |(_, stall, _)| stall.memory_shortfall);
        for (session_id, stall, silent) in stalled {
            let limit = if shortfall > 0 {
                RPC_WORKER_STALL_LIMIT_WHEN_MEMORY_IS_SHORT
            } else {
                RPC_WORKER_STALL_LIMIT
            };
            if silent < limit {
                continue;
            }
            shortfall = shortfall.saturating_sub(stall.held_bytes);
            tracing::warn!(
                domain = "rpc",
                family = family.id(),
                worker_session_id = session_id,
                held_bytes = stall.held_bytes,
                silent_ms = silent.as_millis(),
                "RPC worker stopped reading"
            );
            self.request_worker_session_close(family, session_id, "RPC worker stopped reading");
        }
    }

    /// Accounts for one call that just left the pending table and lets a
    /// waiting call use the slot it freed.
    fn settle_released_call(&mut self, family: RouteFamily) {
        self.release_global_pending(1);
        let pending_len = self.core.state.live_request_count();
        self.gauge_set("rpc_pending_requests", pending_len as u64);
        self.schedule_admin_snapshot(false);
        self.dispatch_queued_requests_for_family(family);
    }

    /// Busy time reported by the transport frame loop behind a worker's inbox.
    pub(super) fn worker_frame_loop_busy_time(
        router: &fitz_core::runtime::Router,
        family: RouteFamily,
        worker_session_id: u64,
        now: std::time::Instant,
    ) -> Option<std::time::Duration> {
        router
            .resolve_sink(&session_inbox_address(family, worker_session_id))?
            .frame_loop_busy_time(now)
    }

    pub(super) fn forward_worker_cancellation(
        &mut self,
        cancellation: &RpcWorkerCancellation,
    ) -> bool {
        let Some(pending) =
            self.core
                .state
                .pending
                .pending_for_key(&super::state_model::RpcCorrelationKey {
                    family: cancellation.family,
                    correlation_id: cancellation.correlation_id,
                })
        else {
            // Session cleanup already released this call, for example when a
            // timeout sweep's queued redispatch found the worker disconnected
            // before the sweep forwarded its collected cancellations.
            tracing::debug!(
                domain = "rpc",
                family = cancellation.family.id(),
                correlation_id = %cancellation.correlation_id,
                worker_session_id = cancellation.worker_session_id,
                "RPC cancellation skipped for call already released by cleanup"
            );
            return false;
        };
        let worker_id = pending.dispatch_info.worker_correlation_id;
        let busy_time = Self::worker_frame_loop_busy_time(
            &self.core.router,
            cancellation.family,
            cancellation.worker_session_id,
            std::time::Instant::now(),
        );
        self.core.state.pending.start_grace_busy_accounting(
            super::state_model::RpcCorrelationKey {
                family: cancellation.family,
                correlation_id: cancellation.correlation_id,
            },
            busy_time,
        );
        let bytes =
            crate::wire::rpc_codec::encode_worker_cancel_frame(&worker_id, cancellation.reason);
        let destination =
            session_inbox_address(cancellation.family, cancellation.worker_session_id);
        let delivery = crate::domain::protocol::RpcLifecycleControlDelivery {
            session_id: cancellation.worker_session_id,
            frame: bytes,
        };
        match self.core.router.route(Envelope::new(destination, delivery)) {
            Ok(()) => {
                self.counter_inc("rpc_cancellation_forwarded_total");
                true
            }
            Err(error) => {
                self.counter_inc("rpc_cancellation_forwarding_failed_total");
                tracing::warn!(
                    domain = "rpc",
                    family = cancellation.family.id(),
                    correlation_id = %cancellation.correlation_id,
                    worker_session_id = cancellation.worker_session_id,
                    error = %error,
                    "RPC cancellation could not be delivered to worker"
                );
                self.request_worker_session_close(
                    cancellation.family,
                    cancellation.worker_session_id,
                    "RPC cancellation control delivery failed",
                );
                false
            }
        }
    }

    pub(super) fn request_worker_session_close(
        &mut self,
        family: RouteFamily,
        worker_session_id: u64,
        reason: &'static str,
    ) {
        self.core
            .state
            .mark_worker_close_requested(family, worker_session_id);
        let destination = session_inbox_address(family, worker_session_id);
        let request = SessionCloseRequest { reason };
        match self.core.router.route(Envelope::new(destination, request)) {
            Ok(()) => {
                self.counter_inc("rpc_cancellation_worker_close_requested_total");
            }
            Err(error) => {
                self.counter_inc("rpc_cancellation_worker_close_signal_failures_total");
                self.core.state.retry_close_for_worker(
                    family,
                    worker_session_id,
                    std::time::Instant::now() + RPC_CANCELLATION_CLOSE_RETRY_INTERVAL,
                );
                tracing::warn!(
                    domain = "rpc",
                    family = family.id(),
                    worker_session_id,
                    error = %error,
                    "RPC worker close signal could not be delivered; retry scheduled"
                );
            }
        }
    }

    fn forward_cancellation_result(
        &mut self,
        session_id: u64,
        family: RouteFamily,
        correlation_id: Uuid,
        result: RpcCancellationResult,
    ) {
        let frame = crate::wire::rpc_codec::encode_cancel_result_frame(&correlation_id, result);
        let destination = session_inbox_address(family, session_id);
        let delivery = crate::domain::protocol::RpcLifecycleControlDelivery { session_id, frame };
        if let Err(error) = self.core.router.route(Envelope::new(destination, delivery)) {
            self.counter_inc("rpc_cancellation_result_dropped_total");
            tracing::debug!(
                domain = "rpc",
                family = family.id(),
                session_id,
                correlation_id = %correlation_id,
                error = %error,
                "RPC cancellation result could not be delivered"
            );
        }
    }
}
