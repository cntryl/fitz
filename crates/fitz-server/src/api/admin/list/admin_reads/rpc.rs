use super::super::{
    matches_family, matches_operation_route, parse_rpc_operation, troubleshooting, ResourcePath,
    Response, RpcCallObservation, RpcCallObservationList, RpcCallObservationRequest,
    RpcOperationPath, RpcPendingList, RpcWorkersList, Runtime,
};

pub(crate) fn rpc_call_observations(
    runtime: &Runtime,
    request: &RpcCallObservationRequest,
) -> Response {
    let scope_matches = |route: &str| {
        let Some(parsed) = parse_rpc_operation(route) else {
            return false;
        };
        request
            .realm
            .as_ref()
            .is_none_or(|value| parsed.realm == *value)
            && request
                .area
                .as_ref()
                .is_none_or(|value| parsed.area == *value)
            && request
                .resource
                .as_ref()
                .is_none_or(|value| parsed.resource == *value)
            && request
                .operation
                .as_ref()
                .is_none_or(|value| parsed.operation == *value)
    };

    let mut observations = Vec::new();
    for pending in runtime.rpc_list_pending_for(Some(request.family), request.realm.as_deref()) {
        if observations.len() >= request.limit {
            break;
        }
        if pending.route_family != request.family
            || !scope_matches(&pending.route)
            || !request.query.as_ref().is_none_or(|needle| {
                pending.correlation_id.contains(needle)
                    || pending.route.contains(needle)
                    || pending
                        .worker_session_id
                        .as_ref()
                        .is_some_and(|session| session.contains(needle))
            })
        {
            continue;
        }
        if let Some(parsed) = parse_rpc_operation(&pending.route) {
            observations.push(RpcCallObservation {
                route_family: request.family,
                realm: parsed.realm,
                area: parsed.area,
                resource: parsed.resource,
                operation: Some(parsed.operation),
                route: pending.route,
                correlation_id: Some(pending.correlation_id),
                state: "pending".to_string(),
                submitted_at: Some(pending.submitted_at),
                registered_at: None,
                age_seconds: Some(pending.age_seconds),
                worker_session_id: pending.worker_session_id,
                requests_handled: None,
                average_latency_ms: None,
            });
        }
    }
    for worker in runtime.rpc_list_workers_for(Some(request.family), request.realm.as_deref()) {
        if observations.len() >= request.limit {
            break;
        }
        if worker.route_family != request.family
            || !scope_matches(&worker.route)
            || !request.query.as_ref().is_none_or(|needle| {
                worker.route.contains(needle) || worker.session_id.contains(needle)
            })
        {
            continue;
        }
        if let Some(parsed) = parse_rpc_operation(&worker.route) {
            observations.push(RpcCallObservation {
                route_family: request.family,
                realm: parsed.realm,
                area: parsed.area,
                resource: parsed.resource,
                operation: Some(parsed.operation),
                route: worker.route,
                correlation_id: None,
                state: "worker_registered".to_string(),
                submitted_at: None,
                registered_at: Some(worker.registered_at),
                age_seconds: None,
                worker_session_id: Some(worker.session_id),
                requests_handled: Some(worker.requests_handled),
                average_latency_ms: Some(worker.average_latency_ms),
            });
        }
    }

    crate::api::admin::json_response(RpcCallObservationList {
        route_family: request.family,
        limit: request.limit,
        observations,
    })
}

/// Returns registered RPC workers for a specific operation route.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn rpc_workers_for_operation(
    runtime: &Runtime,
    path: &RpcOperationPath<'_>,
    family: Option<u64>,
) -> Response {
    let workers = runtime
        .rpc_list_workers_for(family, Some(path.realm))
        .into_iter()
        .filter(|worker| {
            matches_family(family, worker.route_family)
                && matches_operation_route(&worker.route, path)
        })
        .collect();
    crate::api::admin::json_response(RpcWorkersList { workers })
}

/// Returns currently pending RPC requests for the requested scope.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn rpc_pending(runtime: &Runtime, realm: Option<&str>, family: Option<u64>) -> Response {
    let requests = runtime
        .rpc_list_pending_for(family, realm)
        .into_iter()
        .filter(|request| matches_family(family, request.route_family))
        .collect();
    crate::api::admin::json_response(RpcPendingList { requests })
}

/// Returns recent RPC timeline events for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn rpc_events_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
    limit: usize,
) -> Response {
    let workers = runtime
        .rpc_list_workers_for(family, Some(path.realm))
        .into_iter()
        .filter(|worker| matches_family(family, worker.route_family))
        .collect::<Vec<_>>();
    let pending = runtime
        .rpc_list_pending_for(family, Some(path.realm))
        .into_iter()
        .filter(|request| matches_family(family, request.route_family))
        .collect::<Vec<_>>();
    crate::api::admin::json_response(troubleshooting::rpc_resource_timeline(
        &workers, &pending, path, limit,
    ))
}
