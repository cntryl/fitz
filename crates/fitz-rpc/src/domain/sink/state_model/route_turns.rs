use super::{
    BTreeMap, FxBuildHasher, HashMap, Route, RouteFamily, RpcFastMap, RpcPendingRequest,
    RpcPendingRequestInit, RpcQueuedDispatch, RpcQueuedRequest, RpcState,
};

/// The routes on which calls wait, in the order in which they get a worker.
///
/// A route takes its turn at the back when its first call starts to wait. It
/// keeps it until it gets a worker or no call waits on it any more, whatever
/// happens to other calls, routes and workers.
pub(in crate::domain::sink) struct RouteTurns {
    by_family: RpcFastMap<RouteFamily, BTreeMap<u64, Route>>,
    next_turn: u64,
}

impl RouteTurns {
    pub(in crate::domain::sink) fn new() -> Self {
        Self {
            by_family: HashMap::with_capacity_and_hasher(8, FxBuildHasher),
            next_turn: 0,
        }
    }

    fn push_back(&mut self, family: RouteFamily, route: Route) -> u64 {
        let turn = self.next_turn;
        self.next_turn += 1;
        self.by_family
            .entry(family)
            .or_default()
            .insert(turn, route);
        turn
    }

    fn remove(&mut self, family: RouteFamily, turn: u64) {
        if let Some(routes) = self.by_family.get_mut(&family) {
            routes.remove(&turn);
        }
    }

    /// The waiting routes whose turn comes before `end`, or all without one.
    fn before(
        &self,
        family: RouteFamily,
        end: Option<u64>,
    ) -> impl Iterator<Item = &Route> + use<'_> {
        self.by_family
            .get(&family)
            .into_iter()
            .flatten()
            .take_while(move |(turn, _)| end.is_none_or(|end| **turn < end))
            .map(|(_, route)| route)
    }
}

impl RpcState {
    /// Gives a route a turn at the back if calls wait on it and it has none.
    pub(super) fn take_turn(&mut self, family: RouteFamily, route: &Route) {
        if let Some(route_state) = self.routes.get_mut(&(family, route.clone())) {
            if route_state.has_queued_requests() && route_state.turn.is_none() {
                route_state.turn = Some(self.turns.push_back(family, route.clone()));
            }
        }
    }

    pub(super) fn end_turn(&mut self, family: RouteFamily, route: &Route) {
        let route_state = self.routes.get_mut(&(family, route.clone()));
        if let Some(turn) = route_state.and_then(|route_state| route_state.turn.take()) {
            self.turns.remove(family, turn);
        }
    }

    /// Has the workers of a route looked at again for its waiting calls.
    pub(super) fn offer_route(&mut self, family: RouteFamily, route: &Route) {
        if let Some(route_state) = self.routes.get(&(family, route.clone())) {
            self.registrations
                .mark_freed(family, route_state.registration_ids().iter().copied());
        }
    }

    /// Dispatches a call of the first route in turn that a worker can take.
    ///
    /// A call only waits if no worker is free for it, so only workers that were
    /// freed since can take one. The others need no check.
    pub(in crate::domain::sink) fn next_ready_dispatch_for_family(
        &mut self,
        family: RouteFamily,
    ) -> Option<RpcQueuedDispatch> {
        let freed = self.registrations.take_available_freed(family);
        let (wildcards, exact): (Vec<_>, Vec<_>) = freed.into_iter().partition(|id| {
            self.registrations
                .get(*id)
                .is_some_and(super::RpcWorker::is_wildcard)
        });
        // A worker without a wildcard serves one route, which needs no search.
        let mut served = Vec::new();
        for id in exact {
            let Some(worker) = self.registrations.get(id) else {
                continue;
            };
            let route = worker.addr.route().clone();
            let state = self.routes.get(&(family, route.clone()));
            if let Some(turn) = state.and_then(|state| state.turn) {
                served.push((turn, id, route));
            }
        }
        let first_exact = served.iter().min_by_key(|(turn, ..)| *turn);
        let end = first_exact.map(|(turn, ..)| *turn);
        let first_wildcard = (!wildcards.is_empty())
            .then(|| {
                self.turns.before(family, end).find(|route| {
                    self.routes
                        .get(&(family, (*route).clone()))
                        .is_some_and(|state| state.is_served_by_any(&wildcards))
                })
            })
            .flatten();
        let route = first_wildcard
            .or(first_exact.map(|(_, _, route)| route))?
            .clone();
        let still_freed = served.iter().map(|(_, id, _)| *id).chain(wildcards);
        self.registrations.mark_freed(family, still_freed);
        self.dispatch_queued_route(family, &route)
    }

    /// Dispatches the oldest queued request of a route, which then goes to the back.
    /// Returns `None` when the route is empty or no registration has credit.
    pub(super) fn dispatch_queued_route(
        &mut self,
        family: RouteFamily,
        route: &Route,
    ) -> Option<RpcQueuedDispatch> {
        if !self
            .routes
            .get(&(family, route.clone()))?
            .has_queued_requests()
        {
            return None;
        }
        let registration = self.claim_registration(family, route)?;
        self.end_turn(family, route);
        let correlation_id = self
            .routes
            .get_mut(&(family, route.clone()))?
            .pop_queued_request()
            .expect("queued RPC correlation id for dispatch");
        let queued = self
            .pending
            .remove_queued_for_family(family, &correlation_id)
            .expect("queued RPC request for dispatch");
        let RpcQueuedRequest {
            request,
            caller_session_id,
            caller_inbox_addr,
            submitted_at,
            submitted_at_instant,
            answered_by_ingress,
            expires_at,
            trace_context,
        } = queued;
        let mut pending = RpcPendingRequest::new(RpcPendingRequestInit {
            route: request.route.clone(),
            caller_session_id,
            caller_inbox_addr,
            registration_addr: registration.addr.clone(),
            registration_session_id: registration.session_id,
            registration_id: registration.registration_id,
            submitted_at,
            submitted_at_instant,
            expires_at,
        });
        pending.supports_cancellation = registration.supports_cancellation;
        pending.dispatch_info.answered_by_ingress = answered_by_ingress;
        pending.dispatch_info.trace_context = trace_context;
        self.pending
            .track_pending_for_family(family, correlation_id, pending);
        self.take_turn(family, route);

        Some(RpcQueuedDispatch {
            request,
            registration,
            expires_at,
        })
    }
}
