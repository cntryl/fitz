use super::{
    FxBuildHasher, HashMap, HashSet, Instant, RegistrationTable, Route, RouteAddress, RouteFamily,
    RouteReadyQueue, RpcCallPhase, RpcCancellationAckDisposition, RpcCancellationDisposition,
    RpcCorrelationKey, RpcEndedCall, RpcFastMap, RpcPendingDispatchInfo, RpcPendingErrorDelivery,
    RpcPendingRequest, RpcPendingTable, RpcPendingTimeoutResult, RpcQueuedRequest,
    RpcRegistrationId, RpcRequestDispatch, RpcRequestRejection, RpcRouteState,
    RpcSessionCleanupResult, RpcWorker, RpcWorkerCancellation, RpcWorkerCleanupResult,
    RpcWorkerDispatch, RpcWorkerKey,
};
use crate::wire::rpc_codec::RpcCancellationReason;

/// Coordinates registration, route fairness, and pending-request collaborators.
pub(in crate::domain::sink) struct RpcState {
    pub(in crate::domain::sink) routes: RpcFastMap<(RouteFamily, Route), RpcRouteState>,
    pub(in crate::domain::sink) registrations: RegistrationTable,
    pub(super) ready_routes: RouteReadyQueue,
    next_route_sequence: u64,
    pub(in crate::domain::sink) pending: RpcPendingTable,
    pub(in crate::domain::sink) global_capacity_reservations: usize,
}

pub(in crate::domain::sink) enum RpcWorkerRegistration {
    Registered,
    Existing,
    WildcardLimit,
    TotalLimit,
}

enum DispatchAction {
    Queue,
    Dispatch(RpcWorkerDispatch),
}

/// Worker selection and credit reservation, independent of response forwarding.
pub(in crate::domain::sink) trait RpcDispatchState {
    fn claim_registration_for_route(
        &mut self,
        family: RouteFamily,
        route: &Route,
    ) -> Option<RpcWorkerDispatch>;
}

/// Registration mutation required by the worker-registration path.
pub(in crate::domain::sink) trait RpcRequestState {
    fn register(&mut self, registration: RpcWorker) -> RpcWorkerRegistration;
}

/// Pending-response ownership, sequencing and delivery accounting.
///
/// Inspecting a response changes nothing. Only successful caller delivery
/// advances its sequence; a response that cannot be delivered or accepted ends
/// the call through [`RpcState::end_call`].
pub(in crate::domain::sink) trait RpcResponseState {
    fn pending_for_response(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        registration_session_id: u64,
        response_seq: u64,
        stream_end: bool,
    ) -> super::RpcPendingResponseDisposition;

    fn live_count(&self) -> usize;

    fn release_dispatch(&mut self, pending: &RpcPendingDispatchInfo, latency_us: Option<u64>);

    /// Advance past a chunk the caller has actually received; a `stream_end`
    /// chunk completes and drops the request.
    fn commit_response_delivery(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        stream_end: bool,
    ) -> bool;

    /// Record a failed delivery attempt, returning the consecutive count.
    fn record_delivery_failure(&mut self, family: RouteFamily, correlation_id: &uuid::Uuid) -> u32;
}

impl RpcDispatchState for RpcState {
    fn claim_registration_for_route(
        &mut self,
        family: RouteFamily,
        route: &Route,
    ) -> Option<RpcWorkerDispatch> {
        self.claim_registration(family, route)
    }
}

impl RpcRequestState for RpcState {
    fn register(&mut self, registration: RpcWorker) -> RpcWorkerRegistration {
        self.register_registration(registration)
    }
}

impl RpcResponseState for RpcState {
    fn pending_for_response(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        registration_session_id: u64,
        response_seq: u64,
        stream_end: bool,
    ) -> super::RpcPendingResponseDisposition {
        self.pending.pending_for_response_in_family(
            family,
            correlation_id,
            registration_session_id,
            response_seq,
            stream_end,
        )
    }

    fn live_count(&self) -> usize {
        self.live_request_count()
    }

    fn release_dispatch(&mut self, pending: &RpcPendingDispatchInfo, latency_us: Option<u64>) {
        self.release_registration_for_dispatch_info(pending, latency_us);
    }

    fn commit_response_delivery(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
        stream_end: bool,
    ) -> bool {
        self.pending
            .commit_response_delivery(family, correlation_id, stream_end)
    }

    fn record_delivery_failure(&mut self, family: RouteFamily, correlation_id: &uuid::Uuid) -> u32 {
        self.pending.record_delivery_failure(family, correlation_id)
    }
}

impl RpcState {
    pub(in crate::domain::sink) fn new() -> Self {
        Self {
            routes: HashMap::with_capacity_and_hasher(64, FxBuildHasher),
            registrations: RegistrationTable::new(),
            ready_routes: RouteReadyQueue::new(),
            next_route_sequence: 1,
            pending: RpcPendingTable::new(),
            global_capacity_reservations: 0,
        }
    }

    pub(in crate::domain::sink) fn register_registration(
        &mut self,
        registration: RpcWorker,
    ) -> RpcWorkerRegistration {
        let key = RpcWorkerKey::from_parts(&registration.addr, registration.session_id);
        let family = *registration.addr.family();
        if self.registrations.update_existing(&key, &registration) {
            self.enqueue_eligible_routes_for_family(family);
            return RpcWorkerRegistration::Existing;
        }
        if let Some(violation) = self
            .registrations
            .registration_policy_violation(&registration)
        {
            return violation;
        }

        let matching_routes = self
            .routes
            .keys()
            .filter(|(route_family, route)| {
                *route_family == family && registration.matches(family, route)
            })
            .cloned()
            .collect::<Vec<_>>();
        let registration_id = self.registrations.insert(key, registration);
        for route_key in matching_routes {
            if let Some(route_state) = self.routes.get_mut(&route_key) {
                route_state.add_registration(registration_id);
            }
        }
        self.enqueue_eligible_routes_for_family(family);
        RpcWorkerRegistration::Registered
    }

    pub(in crate::domain::sink) fn contains_registration(
        &self,
        worker_addr: &RouteAddress,
        session_id: u64,
    ) -> bool {
        let key = RpcWorkerKey::from_parts(worker_addr, session_id);
        self.registrations.contains_registration(&key)
    }

    pub(in crate::domain::sink) fn registration_count(&self) -> usize {
        self.registrations.len()
    }

    pub(in crate::domain::sink) fn ensure_route_state_for_family(
        &mut self,
        family: RouteFamily,
        route: &Route,
    ) -> &mut RpcRouteState {
        let key = (family, route.clone());
        if !self.routes.contains_key(&key) {
            let first_seen_sequence = self.next_route_sequence;
            self.next_route_sequence = self.next_route_sequence.wrapping_add(1).max(1);
            let registration_ids = self.registrations.matching_ids(family, route);
            self.routes.insert(
                key.clone(),
                RpcRouteState::new(first_seen_sequence, registration_ids),
            );
        }
        self.routes.get_mut(&key).expect("ensured RPC route state")
    }

    fn has_matching_registration(&self, family: RouteFamily, route: &Route) -> bool {
        self.routes
            .get(&(family, route.clone()))
            .is_some_and(RpcRouteState::has_registrations)
    }

    fn has_available_registration(&self, family: RouteFamily, route: &Route) -> bool {
        self.available_registration(family, route, &[]).is_some()
    }

    /// Selects the next available registration using the route's rotation cursor.
    ///
    /// A session that is passed over is selected only when every session of the
    /// route is. `refused_by` lists the sessions that already refused the call.
    fn available_registration(
        &self,
        family: RouteFamily,
        route: &Route,
        refused_by: &[u64],
    ) -> Option<(usize, RpcRegistrationId)> {
        let route_state = self.routes.get(&(family, route.clone()))?;
        let registration_ids = route_state.registration_ids();
        let registration_count = registration_ids.len();
        if registration_count == 0 {
            return None;
        }
        let all_passed_over = !self.has_receptive_registration(route_state);
        let start = route_state.next_registration_index() % registration_count;
        (0..registration_count).find_map(|offset| {
            let index = (start + offset) % registration_count;
            let registration_id = registration_ids[index];
            (self
                .registrations
                .get(registration_id)
                .is_some_and(|worker| {
                    worker.is_available() && !refused_by.contains(&worker.session_id)
                })
                && (all_passed_over || !self.registrations.is_passed_over(registration_id)))
            .then_some((index, registration_id))
        })
    }

    /// Whether a session serves the route that is not passed over, even if it
    /// is out of credit.
    fn has_receptive_registration(&self, route_state: &RpcRouteState) -> bool {
        route_state
            .registration_ids()
            .iter()
            .any(|registration_id| !self.registrations.is_passed_over(*registration_id))
    }

    /// Selects a registration for a call that waits in the route's queue.
    ///
    /// Waiting calls are never offered to a session that is passed over: it
    /// would refuse them one after the other.
    fn registration_for_waiting_call(
        &self,
        family: RouteFamily,
        route: &Route,
    ) -> Option<(usize, RpcRegistrationId)> {
        self.available_registration(family, route, &[])
            .filter(|(_, registration_id)| !self.registrations.is_passed_over(*registration_id))
    }

    /// Claims one registration credit and advances fairness only after selection.
    pub(super) fn claim_registration(
        &mut self,
        family: RouteFamily,
        route: &Route,
    ) -> Option<RpcWorkerDispatch> {
        self.ensure_route_state_for_family(family, route);
        let selected = self.available_registration(family, route, &[])?;
        Some(self.claim_selected(family, route, selected))
    }

    /// As [`Self::claim_registration`], for a call that waits in the queue.
    pub(super) fn claim_registration_for_waiting_call(
        &mut self,
        family: RouteFamily,
        route: &Route,
    ) -> Option<RpcWorkerDispatch> {
        let selected = self.registration_for_waiting_call(family, route)?;
        Some(self.claim_selected(family, route, selected))
    }

    fn claim_selected(
        &mut self,
        family: RouteFamily,
        route: &Route,
        (registration_index, registration_id): (usize, RpcRegistrationId),
    ) -> RpcWorkerDispatch {
        let registration = self
            .registrations
            .get_mut(registration_id)
            .expect("selected RPC registration");
        registration.claim_slot();
        let dispatch = registration.dispatch_view();
        self.ensure_route_state_for_family(family, route)
            .advance_registration_cursor(registration_index);
        dispatch
    }

    fn remove_registration_from_routes(&mut self, registration_id: RpcRegistrationId) {
        for route_state in self.routes.values_mut() {
            route_state.remove_registration(registration_id);
        }
    }

    fn remove_registrations_from_routes(&mut self, registration_ids: &HashSet<RpcRegistrationId>) {
        for route_state in self.routes.values_mut() {
            route_state.remove_registrations(registration_ids);
        }
    }

    pub(super) fn mark_route_ready_if_eligible(&mut self, family: RouteFamily, route: &Route) {
        let eligible = self
            .routes
            .get(&(family, route.clone()))
            .is_some_and(RpcRouteState::has_queued_requests)
            && self.registration_for_waiting_call(family, route).is_some();
        if !eligible {
            return;
        }

        if self
            .routes
            .get_mut(&(family, route.clone()))
            .is_some_and(RpcRouteState::mark_ready)
        {
            self.ready_routes.push(family, route.clone());
        }
    }

    fn refresh_ready_routes_for_family(&mut self, family: RouteFamily) {
        // Registration and cleanup are control-plane churn, so rebuilding the family's sorted
        // route set is intentionally simple. Benchmark high-churn, high-cardinality families
        // before replacing this O(routes log routes) path with incremental bookkeeping.
        self.ready_routes.clear(family);
        let mut routes: Vec<(u64, Route)> = self
            .routes
            .iter_mut()
            .filter_map(|((route_family, route), route_state)| {
                if *route_family != family {
                    return None;
                }
                route_state.clear_ready();
                route_state
                    .has_queued_requests()
                    .then(|| (route_state.first_seen_sequence, route.clone()))
            })
            .collect();
        routes.sort_by_key(|(first_seen_sequence, _)| *first_seen_sequence);
        for (_, route) in routes {
            self.mark_route_ready_if_eligible(family, &route);
        }
    }

    fn enqueue_eligible_routes_for_family(&mut self, family: RouteFamily) {
        let mut routes: Vec<(u64, Route)> = self
            .routes
            .iter()
            .filter(|((route_family, _), route_state)| {
                *route_family == family && route_state.has_queued_requests()
            })
            .map(|((_, route), route_state)| (route_state.first_seen_sequence, route.clone()))
            .collect();
        routes.sort_by_key(|(first_seen_sequence, _)| *first_seen_sequence);
        for (_, route) in routes {
            self.mark_route_ready_if_eligible(family, &route);
        }
    }

    fn remove_ready_route(&mut self, family: RouteFamily, route: &Route) {
        if let Some(route_state) = self.routes.get_mut(&(family, route.clone())) {
            route_state.clear_ready();
        }
        self.ready_routes.remove(family, route);
    }

    fn prune_route_if_unused(&mut self, family: RouteFamily, route: &Route) {
        let key = (family, route.clone());
        let should_remove = self
            .routes
            .get(&key)
            .is_some_and(|route_state| !route_state.has_queued_requests())
            && !self.pending.has_pending_for_route(family, route);
        if should_remove {
            self.remove_ready_route(family, route);
            self.routes.remove(&key);
        }
    }

    fn prune_unused_routes_for_family(&mut self, family: RouteFamily) {
        let routes: Vec<Route> = self
            .routes
            .keys()
            .filter(|(route_family, _)| *route_family == family)
            .map(|(_, route)| route.clone())
            .collect();
        for route in routes {
            self.prune_route_if_unused(family, &route);
        }
    }

    fn remove_registrations_for_session(&mut self, session_id: u64) -> Vec<RpcRegistrationId> {
        let registration_ids = self
            .registrations
            .remove_session(session_id)
            .into_iter()
            .map(|(registration_id, _)| registration_id)
            .collect::<Vec<_>>();
        let registration_ids_set: HashSet<RpcRegistrationId> =
            registration_ids.iter().copied().collect();
        if !registration_ids_set.is_empty() {
            self.remove_registrations_from_routes(&registration_ids_set);
        }
        registration_ids
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn cleanup_session(
        &mut self,
        session_id: u64,
    ) -> RpcSessionCleanupResult {
        self.cleanup_session_with_grace(
            session_id,
            Instant::now(),
            std::time::Duration::from_secs(5),
        )
    }

    pub(in crate::domain::sink) fn cleanup_session_with_grace(
        &mut self,
        session_id: u64,
        now: Instant,
        cancellation_grace: std::time::Duration,
    ) -> RpcSessionCleanupResult {
        let affected_families = self.registrations.families_for_session(session_id);
        let removed_registration_ids = self.remove_registrations_for_session(session_id);
        let worker_cleanup = self.pending.cleanup_worker_session(session_id);
        let detached = self.pending.detach_caller(session_id);
        let detached_callers = detached.len();
        let (ended_calls, cancellations) =
            self.end_detached_calls(detached, now + cancellation_grace);
        let queued_removed = self.cleanup_queued_session(session_id);

        for family in affected_families {
            self.refresh_ready_routes_for_family(family);
            self.prune_unused_routes_for_family(family);
        }
        // A worker that unsubscribed before it disconnected has no family left
        // above, but may still have held calls.
        for (family, route) in &worker_cleanup.routes {
            self.prune_route_if_unused(*family, route);
        }

        RpcSessionCleanupResult {
            removed_registrations: removed_registration_ids.len(),
            detached_callers,
            removed_pending: worker_cleanup.removed_pending + ended_calls + queued_removed,
            pending_len: self.live_request_count(),
            disconnect_deliveries: worker_cleanup.disconnect_deliveries,
            cancellations,
        }
    }

    pub(in crate::domain::sink) fn unregister_registration(
        &mut self,
        registration_addr: &RouteAddress,
        session_id: u64,
    ) -> RpcWorkerCleanupResult {
        let key = RpcWorkerKey::from_parts(registration_addr, session_id);
        let Some((registration_id, registration)) = self.registrations.remove_by_key(&key) else {
            return RpcWorkerCleanupResult {
                pending_len: self.live_request_count(),
                ..RpcWorkerCleanupResult::default()
            };
        };
        self.remove_registration_from_routes(registration_id);
        let family = *registration.addr.family();
        let pending_cleanup = self
            .pending
            .cleanup_registrations(&HashSet::from([registration_id]));
        self.refresh_ready_routes_for_family(family);
        self.prune_unused_routes_for_family(family);

        RpcWorkerCleanupResult {
            removed_registrations: 1,
            removed_pending: pending_cleanup.removed_pending,
            pending_len: self.live_request_count(),
            disconnect_deliveries: pending_cleanup.disconnect_deliveries,
        }
    }

    fn contains_correlation_in_family(
        &self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> bool {
        self.pending
            .contains_correlation_in_family(family, correlation_id)
    }

    pub(in crate::domain::sink) fn live_request_count(&self) -> usize {
        self.pending.live_len()
    }

    /// Lists every caller that still waits for an answer.
    pub(in crate::domain::sink) fn waiting_callers(&self) -> Vec<RpcPendingErrorDelivery> {
        let dispatched = self.pending.iter_pending().filter_map(|(key, pending)| {
            Some(RpcPendingErrorDelivery {
                correlation_id: key.correlation_id,
                caller_session_id: pending.dispatch_info.caller_session_id,
                caller_inbox_addr: pending.dispatch_info.caller_inbox_addr.clone()?,
            })
        });
        let queued = self
            .pending
            .iter_queued()
            .map(|(key, queued)| RpcPendingErrorDelivery {
                correlation_id: key.correlation_id,
                caller_session_id: queued.caller_session_id,
                caller_inbox_addr: queued.caller_inbox_addr.clone(),
            });
        dispatched.chain(queued).collect()
    }

    fn check_duplicate(&self, family: RouteFamily, correlation_id: &uuid::Uuid) -> bool {
        self.contains_correlation_in_family(family, correlation_id)
    }

    fn check_capacity(
        &self,
        family: RouteFamily,
        route: &Route,
        route_pending_capacity: usize,
    ) -> bool {
        self.routes
            .get(&(family, route.clone()))
            .is_some_and(|state| {
                state.has_queued_requests() && state.queued_len() >= route_pending_capacity
            })
    }

    fn select_action(
        &mut self,
        family: RouteFamily,
        route: &Route,
        correlation_id: uuid::Uuid,
    ) -> Option<DispatchAction> {
        let should_queue = self
            .routes
            .get(&(family, route.clone()))
            .is_some_and(RpcRouteState::has_queued_requests)
            || !self.has_available_registration(family, route);
        if should_queue {
            self.ensure_route_state_for_family(family, route)
                .enqueue_request(correlation_id);
            Some(DispatchAction::Queue)
        } else {
            self.claim_registration_for_route(family, route)
                .map(DispatchAction::Dispatch)
        }
    }

    fn pre_admission_rejection(
        &self,
        family: RouteFamily,
        request: &crate::domain::RpcRequest,
        deadline: Option<Instant>,
        now: Instant,
    ) -> Option<RpcRequestRejection> {
        if self.check_duplicate(family, &request.correlation_id) {
            Some(RpcRequestRejection::Duplicate)
        } else if deadline.is_some_and(|deadline| deadline <= now) {
            Some(RpcRequestRejection::Expired)
        } else {
            None
        }
    }

    #[allow(clippy::too_many_arguments)]
    /// Coordinates duplicate, capacity, fairness, and tracking policy for one request.
    #[cfg(test)]
    pub(in crate::domain::sink) fn dispatch_or_queue_request_with_global_count(
        &mut self,
        request: crate::domain::protocol::RpcRequest,
        caller_session_id: u64,
        caller_inbox_addr: RouteAddress,
        request_timeout: std::time::Duration,
        route_pending_capacity: usize,
        global_pending_capacity: usize,
        global_pending_count: Option<&std::sync::atomic::AtomicUsize>,
    ) -> RpcRequestDispatch {
        self.dispatch_or_queue_request_with_deadline(
            request,
            None,
            caller_session_id,
            caller_inbox_addr,
            request_timeout,
            route_pending_capacity,
            global_pending_capacity,
            global_pending_count,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::domain::sink) fn dispatch_or_queue_request_with_deadline(
        &mut self,
        request: crate::domain::protocol::RpcRequest,
        deadline: Option<Instant>,
        caller_session_id: u64,
        caller_inbox_addr: RouteAddress,
        request_timeout: std::time::Duration,
        route_pending_capacity: usize,
        global_pending_capacity: usize,
        global_pending_count: Option<&std::sync::atomic::AtomicUsize>,
    ) -> RpcRequestDispatch {
        let family = *caller_inbox_addr.family();
        let admitted_at = Instant::now();
        if let Some(reason) = self.pre_admission_rejection(family, &request, deadline, admitted_at)
        {
            return RpcRequestDispatch::Rejected { request, reason };
        }
        let route = request.route.clone();
        self.ensure_route_state_for_family(family, &route);
        if !self.has_matching_registration(family, &route) {
            self.prune_route_if_unused(family, &route);
            return RpcRequestDispatch::Rejected {
                request,
                reason: RpcRequestRejection::NoWorkers,
            };
        }

        let local_live_request_count = self.live_request_count();
        if self.check_capacity(family, &route, route_pending_capacity) {
            return RpcRequestDispatch::Rejected {
                request,
                reason: RpcRequestRejection::RouteCapacityFull,
            };
        }

        let Some(reserved_global_capacity) = self
            .pending
            .reserve_global_capacity(global_pending_count, global_pending_capacity)
        else {
            self.prune_route_if_unused(family, &route);
            return RpcRequestDispatch::Rejected {
                request,
                reason: RpcRequestRejection::GlobalCapacityFull,
            };
        };
        if reserved_global_capacity {
            self.global_capacity_reservations = self.global_capacity_reservations.saturating_add(1);
        }

        let correlation_id = request.correlation_id;
        let Some(action) = self.select_action(family, &route, correlation_id) else {
            if reserved_global_capacity {
                self.global_capacity_reservations =
                    self.global_capacity_reservations.saturating_sub(1);
                if let Some(global_pending_count) = global_pending_count {
                    global_pending_count.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                }
            }
            self.prune_route_if_unused(family, &route);
            return RpcRequestDispatch::Rejected {
                request,
                reason: RpcRequestRejection::NoWorkers,
            };
        };

        let expires_at = deadline.map_or_else(
            || Instant::now() + request_timeout,
            |deadline| deadline.min(admitted_at + request_timeout),
        );
        match action {
            DispatchAction::Queue => {
                let queued = RpcQueuedRequest::from_request(
                    request,
                    caller_session_id,
                    caller_inbox_addr,
                    expires_at,
                );
                self.pending
                    .track_queued_for_family(family, correlation_id, queued);
                self.mark_route_ready_if_eligible(family, &route);
                RpcRequestDispatch::Queued {
                    route,
                    correlation_id,
                    live_request_count: global_pending_count
                        .map_or(local_live_request_count.saturating_add(1), |count| {
                            count.load(std::sync::atomic::Ordering::Acquire)
                        }),
                }
            }
            DispatchAction::Dispatch(registration) => {
                self.pending.track_pending_for_family(
                    family,
                    correlation_id,
                    RpcPendingRequest::from_dispatch(
                        &request,
                        caller_session_id,
                        caller_inbox_addr,
                        &registration,
                        expires_at,
                    ),
                );
                RpcRequestDispatch::Immediate {
                    request,
                    registration,
                    live_request_count: global_pending_count
                        .map_or(local_live_request_count.saturating_add(1), |count| {
                            count.load(std::sync::atomic::Ordering::Acquire)
                        }),
                    expires_at,
                }
            }
        }
    }

    pub(in crate::domain::sink) fn remove_queued_request_for_family(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> Option<RpcQueuedRequest> {
        let queued = self
            .pending
            .remove_queued_for_family(family, correlation_id)?;
        let route = queued.request.route.clone();
        if let Some(route_state) = self.routes.get_mut(&(family, route.clone())) {
            route_state.remove_queued_request(correlation_id);
        }
        self.remove_ready_route(family, &route);
        self.mark_route_ready_if_eligible(family, &route);
        self.prune_route_if_unused(family, &route);
        Some(queued)
    }

    pub(in crate::domain::sink) fn remove_pending_request_for_family(
        &mut self,
        family: RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> Option<(RpcPendingRequest, usize)> {
        let pending = self.pending.remove(&RpcCorrelationKey {
            family,
            correlation_id: *correlation_id,
        })?;
        self.release_registration_for_dispatch_info(&pending.dispatch_info, None);
        Some((pending, self.live_request_count()))
    }

    pub(in crate::domain::sink) fn release_registration_for_dispatch_info(
        &mut self,
        pending: &RpcPendingDispatchInfo,
        latency_us: Option<u64>,
    ) {
        if let Some(family) = self
            .registrations
            .release_slot(pending.registration_id, latency_us)
        {
            self.enqueue_eligible_routes_for_family(family);
        }
        self.prune_route_if_unused(pending.family, &pending.route);
    }

    pub(in crate::domain::sink) fn cleanup_queued_session(&mut self, session_id: u64) -> usize {
        let queued_to_remove = self.pending.queued_keys_for_session(session_id);

        for key in &queued_to_remove {
            self.remove_queued_request_for_family(key.family, &key.correlation_id);
        }
        queued_to_remove.len()
    }
}

#[cfg(test)]
mod test_api;

mod cancellation;
mod refusal;
pub(in crate::domain::sink) use refusal::RpcReassignment;
