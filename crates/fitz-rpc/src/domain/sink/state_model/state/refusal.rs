//! Calls that a worker's session did not take because its queue was full.

use super::{
    Instant, RouteFamily, RpcCorrelationKey, RpcQueuedRequest, RpcState, RpcWorkerDispatch,
};
use crate::domain::RpcRequest;
use std::time::Duration;

/// Where a refused call went.
pub(in crate::domain::sink) enum RpcReassignment {
    /// This worker has a slot for it.
    Worker(RpcWorkerDispatch),
    /// It waits at the head of its route's queue.
    Waiting,
}

impl RpcState {
    /// Notes that a session refused a call. Returns whether it has refused
    /// every call for at least `limit`.
    pub(in crate::domain::sink) fn record_refusal(
        &mut self,
        session_id: u64,
        now: Instant,
        limit: Duration,
    ) -> bool {
        self.registrations.record_refusal(session_id, now, limit)
    }

    /// Offers waiting calls to a session again once it took or answered a call.
    /// Returns whether it was passed over.
    pub(in crate::domain::sink) fn clear_refusals(
        &mut self,
        family: RouteFamily,
        session_id: u64,
    ) -> bool {
        let passed_over = self.registrations.clear_refusals(session_id);
        if passed_over {
            self.enqueue_eligible_routes_for_family(family);
        }
        passed_over
    }

    /// Offers waiting calls to every session again. Returns whether any was
    /// passed over.
    pub(in crate::domain::sink) fn stop_passing_over(&mut self, family: RouteFamily) -> bool {
        let passed_over = self.registrations.stop_passing_over();
        if passed_over {
            self.enqueue_eligible_routes_for_family(family);
        }
        passed_over
    }

    /// Takes a call back from the session that refused it last and gives it to
    /// the next one with free credit. When the others are only out of credit, it
    /// waits for them ahead of the calls that came later.
    ///
    /// Returns `None`, and leaves the call where it is, when every session of
    /// the route has refused it or is passed over without credit.
    pub(in crate::domain::sink) fn reassign_refused_call(
        &mut self,
        family: RouteFamily,
        request: &RpcRequest,
        refused_by: &[u64],
    ) -> Option<RpcReassignment> {
        let route = &request.route;
        let selected = self.available_registration(family, route, refused_by);
        if selected.is_none() {
            let route_state = self.routes.get(&(family, route.clone()))?;
            if !self.has_receptive_registration(route_state) {
                return None;
            }
        }
        let key = RpcCorrelationKey {
            family,
            correlation_id: request.correlation_id,
        };
        let caller_inbox_addr = self
            .pending
            .pending_for_key(&key)?
            .dispatch_info
            .caller_inbox_addr
            .clone()?;
        let mut call = self.pending.remove(&key)?;
        // The session is passed over, so its slot is of no use to other calls yet.
        self.registrations
            .release_slot(call.dispatch_info.registration_id, None);

        if let Some(selected) = selected {
            let worker = self.claim_selected(family, route, selected);
            call.assign_to(&worker);
            self.pending
                .track_pending_for_family(family, request.correlation_id, call);
            return Some(RpcReassignment::Worker(worker));
        }
        self.pending.track_queued_for_family(
            family,
            request.correlation_id,
            RpcQueuedRequest {
                request: request.clone(),
                caller_session_id: call.dispatch_info.caller_session_id,
                caller_inbox_addr,
                submitted_at: call.submitted_at,
                submitted_at_instant: call.dispatch_info.submitted_at_instant,
                expires_at: call.expires_at,
                trace_context: call.dispatch_info.trace_context,
            },
        );
        self.ensure_route_state_for_family(family, route)
            .requeue_request(request.correlation_id);
        Some(RpcReassignment::Waiting)
    }
}
