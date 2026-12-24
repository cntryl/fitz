//! Calls that wait because their worker's outgoing queue is full.

use super::{RouteFamily, RpcCorrelationKey, RpcQueuedRequest, RpcState};
use crate::domain::protocol::RpcRequest;

impl RpcState {
    /// Takes a call back that `worker_session_id` had no room for. It waits at the
    /// front of its route's queue as if that worker had no credit. Returns `false`
    /// if there is no caller or the call cannot fit. The caller of this method
    /// then removes the pending call and releases its worker credit.
    pub(in crate::domain::sink) fn hold_refused_call(
        &mut self,
        request: &RpcRequest,
        worker_session_id: u64,
    ) -> bool {
        let family = request.family_id;
        let correlation_id = request.correlation_id;
        let key = RpcCorrelationKey {
            family,
            correlation_id,
        };
        let Some(pending) = self.pending.pending_for_key(&key) else {
            return false;
        };
        let Some(caller_inbox_addr) = pending.dispatch_info.caller_inbox_addr.clone() else {
            return false;
        };
        if !self
            .pending
            .can_queue(request, pending.dispatch_info.trace_context.as_ref())
        {
            return false;
        }
        let pending = self.pending.remove(&key).expect("found above");
        let call = pending.dispatch_info;
        self.ensure_route_state_for_family(family, &request.route)
            .requeue_request(correlation_id);
        let held = RpcQueuedRequest {
            request: request.clone(),
            caller_session_id: call.caller_session_id,
            caller_inbox_addr,
            submitted_at: pending.submitted_at,
            submitted_at_instant: call.submitted_at_instant,
            answered_by_ingress: call.answered_by_ingress,
            expires_at: pending.expires_at,
            trace_context: call.trace_context,
        };
        self.pending
            .track_queued_for_family(family, correlation_id, held);
        self.registrations.release_slot(call.registration_id, None);
        self.registrations.mark_full(worker_session_id);
        self.mark_route_ready_if_eligible(family, &request.route);
        true
    }

    /// Lets full workers get calls again. Returns whether there were any.
    pub(in crate::domain::sink) fn retry_full_workers(&mut self, family: RouteFamily) -> bool {
        let any = self.registrations.retry_full_sessions();
        if any {
            self.enqueue_eligible_routes_for_family(family);
        }
        any
    }
}
