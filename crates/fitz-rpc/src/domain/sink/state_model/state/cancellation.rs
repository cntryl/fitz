use super::{
    HashSet, Instant, RouteFamily, RpcCallPhase, RpcCancellationAckDisposition,
    RpcCancellationDisposition, RpcCancellationReason, RpcCorrelationKey, RpcEndedCall,
    RpcPendingErrorDelivery, RpcPendingTimeoutResult, RpcState, RpcWorkerCancellation,
};

impl RpcState {
    pub(in crate::domain::sink) fn cancel_request_for_caller(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        caller_session_id: u64,
        now: Instant,
        cancellation_grace: std::time::Duration,
    ) -> RpcCancellationDisposition {
        if let Some(queued_caller_session_id) = self
            .pending
            .queued_caller_session_id(family, correlation_id)
        {
            if queued_caller_session_id != caller_session_id {
                return RpcCancellationDisposition::UnauthorizedOrUnknown;
            }
            self.remove_queued_request_for_family(family, correlation_id)
                .expect("queued request checked above");
            return RpcCancellationDisposition::QueuedRemoved;
        }
        let disposition = self.pending.cancel_pending_for_caller(
            family,
            correlation_id,
            caller_session_id,
            now + cancellation_grace,
        );
        if disposition == RpcCancellationDisposition::WorkerFinished {
            self.remove_pending_request_for_family(family, correlation_id);
        }
        disposition
    }

    /// Ends a dispatched call for its caller before the worker completed it.
    ///
    /// A worker that supports cancellation keeps its slot through the
    /// cancellation grace, unless it already confirmed cleanup. In every other
    /// case the call leaves the table and its slot is free at once. Returns
    /// `None` when the call is unknown or had already ended.
    pub(in crate::domain::sink) fn end_call(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        reason: RpcCancellationReason,
        grace_expires_at: Instant,
    ) -> Option<RpcEndedCall> {
        let key = RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        };
        let pending = self
            .pending
            .pending_for_key(&key)
            .filter(|pending| !pending.phase.awaits_cleanup())?;
        if pending.supports_cancellation && pending.phase == RpcCallPhase::Live {
            let worker_session_id = pending.worker_session_id;
            self.pending.begin_cancellation(key, grace_expires_at);
            return Some(RpcEndedCall::Stopping(RpcWorkerCancellation {
                family,
                correlation_id: *correlation_id,
                worker_session_id,
                reason,
            }));
        }
        self.remove_pending_request_for_family(family, correlation_id)
            .map(|_| RpcEndedCall::Released)
    }

    /// Ends the calls of a disconnected caller on workers that can be told.
    ///
    /// Without cancellation support a worker still finishes the call, so it
    /// keeps its slot until its final response. Returns how many calls left the
    /// table and the cancellations to send for the others.
    pub(super) fn end_detached_calls(
        &mut self,
        detached: Vec<RpcCorrelationKey>,
        grace_expires_at: Instant,
    ) -> (usize, Vec<RpcWorkerCancellation>) {
        let mut released = 0;
        let mut cancellations = Vec::new();
        for key in detached {
            if !self
                .pending
                .pending_for_key(&key)
                .is_some_and(|pending| pending.supports_cancellation)
            {
                continue;
            }
            match self.end_call(
                key.family,
                &key.correlation_id,
                RpcCancellationReason::CallerDisconnected,
                grace_expires_at,
            ) {
                Some(RpcEndedCall::Released) => released += 1,
                Some(RpcEndedCall::Stopping(cancellation)) => cancellations.push(cancellation),
                None => {}
            }
        }
        (released, cancellations)
    }

    /// Applies a worker's cleanup acknowledgment.
    ///
    /// It frees the slot of a call that has already ended for its caller. For a
    /// call that is still live it is only remembered, because a final response
    /// may follow; the slot is then freed as soon as the call ends.
    pub(in crate::domain::sink) fn acknowledge_cancellation(
        &mut self,
        family: RouteFamily,
        invocation_id: &uuid::Uuid,
        worker_session_id: u64,
    ) -> RpcCancellationAckDisposition {
        let Some((key, pending)) =
            self.pending
                .cancellable_invocation_mut(family, invocation_id, worker_session_id)
        else {
            return RpcCancellationAckDisposition::Rejected;
        };
        match pending.phase {
            RpcCallPhase::Live => {
                pending.phase = RpcCallPhase::CleanupConfirmed;
                RpcCancellationAckDisposition::Recorded
            }
            RpcCallPhase::CleanupConfirmed => RpcCancellationAckDisposition::Rejected,
            RpcCallPhase::AwaitingCleanup | RpcCallPhase::CloseRequested => {
                self.remove_pending_request_for_family(family, &key.correlation_id);
                RpcCancellationAckDisposition::Released
            }
        }
    }

    pub(in crate::domain::sink) fn retry_close_for_worker(
        &mut self,
        family: RouteFamily,
        worker_session_id: u64,
        retry_at: Instant,
    ) {
        self.pending
            .retry_close_for_worker(family, worker_session_id, retry_at);
    }

    pub(in crate::domain::sink) fn mark_worker_close_requested(
        &mut self,
        family: RouteFamily,
        worker_session_id: u64,
    ) {
        self.pending
            .mark_worker_close_requested(family, worker_session_id);
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn expire_timed_out(
        &mut self,
        now: Instant,
    ) -> RpcPendingTimeoutResult {
        self.expire_timed_out_with_grace(
            now,
            super::super::RPC_DEFAULT_CANCELLATION_GRACE,
            |_, _| None,
        )
    }

    /// `frame_loop_busy_time` reports a worker session's frame-loop busy time;
    /// an expired cancellation grace is deferred by any busy time not yet credited.
    pub(in crate::domain::sink) fn expire_timed_out_with_grace(
        &mut self,
        now: Instant,
        cancellation_grace: std::time::Duration,
        frame_loop_busy_time: impl Fn(RouteFamily, u64) -> Option<std::time::Duration>,
    ) -> RpcPendingTimeoutResult {
        let mut timeout_deliveries = Vec::new();
        let mut removed_pending = 0usize;
        let mut closed_caller_drops = 0usize;
        let mut timed_out_requests = 0usize;
        let mut cancellations = Vec::new();
        let mut close_worker_sessions = HashSet::new();

        while let Some(key) = self.pending.next_expired_pending_key(now) {
            let pending = self
                .pending
                .pending_for_key(&key)
                .expect("tracked pending request")
                .clone();
            if pending.phase.awaits_cleanup() {
                let busy_time = frame_loop_busy_time(key.family, pending.worker_session_id);
                if self.pending.defer_grace_for_busy_frame_loop(key, busy_time) {
                    continue;
                }
                if let Some(worker_session_id) = self.pending.mark_close_requested(key) {
                    close_worker_sessions.insert((key.family, worker_session_id));
                }
            } else {
                if let Some(RpcEndedCall::Stopping(cancellation)) = self.end_call(
                    key.family,
                    &key.correlation_id,
                    RpcCancellationReason::BrokerDeadline,
                    now + cancellation_grace,
                ) {
                    cancellations.push(cancellation);
                } else {
                    removed_pending = removed_pending.saturating_add(1);
                }
                let ends_call_from = pending.dispatch_info.uncounted_since();
                if let Some(caller_inbox_addr) = pending.dispatch_info.caller_inbox_addr {
                    timed_out_requests += usize::from(ends_call_from.is_some());
                    timeout_deliveries.push(RpcPendingErrorDelivery {
                        correlation_id: key.correlation_id,
                        caller_session_id: pending.dispatch_info.caller_session_id,
                        caller_inbox_addr,
                        ends_call_from,
                    });
                } else {
                    // The call counted as cancelled when its caller left.
                    closed_caller_drops = closed_caller_drops.saturating_add(1);
                }
            }
        }

        while let Some(key) = self.pending.next_expired_queued_key(now) {
            let queued = self
                .remove_queued_request_for_family(key.family, &key.correlation_id)
                .expect("tracked queued request");
            removed_pending = removed_pending.saturating_add(1);
            let ends_call_from = queued.uncounted_since();
            timed_out_requests += usize::from(ends_call_from.is_some());
            timeout_deliveries.push(RpcPendingErrorDelivery {
                correlation_id: key.correlation_id,
                caller_session_id: queued.caller_session_id,
                ends_call_from,
                caller_inbox_addr: queued.caller_inbox_addr,
            });
        }

        RpcPendingTimeoutResult {
            removed_pending,
            pending_len: self.live_request_count(),
            closed_caller_drops,
            timeout_deliveries,
            timed_out_requests,
            cancellations,
            close_worker_sessions: close_worker_sessions.into_iter().collect(),
        }
    }
}
