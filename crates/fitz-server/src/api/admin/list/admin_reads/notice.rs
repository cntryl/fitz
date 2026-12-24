use super::super::{
    matches_family, matches_resource_route, parse_flexible_route, troubleshooting, HashMap,
    NoticeDeliveryObservation, NoticeDeliveryObservationList, NoticeSubscriptionsList,
    ResourcePath, Response, Runtime,
};

/// The answer for a family that failed. An empty list would look like a family
/// without subscribers.
pub(crate) fn failed_notice_family_response(
    runtime: &Runtime,
    family: Option<u64>,
) -> Option<Response> {
    let message = troubleshooting::notice_family_failure(runtime, family?)?;
    Some(crate::api::admin::error_response(
        hyper::StatusCode::SERVICE_UNAVAILABLE,
        &message,
    ))
}

/// What a list that covers several families says when one of them has failed.
pub(crate) fn failed_notice_diagnostics(
    runtime: &Runtime,
    family: Option<u64>,
) -> Option<troubleshooting::DiagnosticSnapshot> {
    let failed = runtime.admin_read_model().failed_notice_families(family);
    (!failed.is_empty()).then(|| troubleshooting::notice_resource_diagnostics(0, &failed))
}

/// Returns current notice delivery observations for the requested scope.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn notice_delivery_observations(
    runtime: &Runtime,
    family: u64,
    realm: Option<&str>,
    area: Option<&str>,
    resource: Option<&str>,
    query: Option<&str>,
    limit: usize,
) -> Response {
    if let Some(response) = failed_notice_family_response(runtime, Some(family)) {
        return response;
    }
    let routes = runtime.notice_list_routes(realm);
    let route_stats: HashMap<_, _> = routes
        .into_iter()
        .filter(|route| route.route_family == family)
        .map(|route| ((route.route_family, route.route.clone()), route))
        .collect();
    let observations =
        runtime
            .notice_list_subscriptions(realm, None)
            .into_iter()
            .filter(|subscription| subscription.route_family == family)
            .filter_map(|subscription| {
                let parsed = parse_flexible_route(&subscription.pattern);
                if area.is_none_or(|value| {
                    parsed.as_ref().map(|parts| parts.area.as_str()) == Some(value)
                }) && resource.is_none_or(|value| {
                    parsed.as_ref().map(|parts| parts.resource.as_str()) == Some(value)
                }) && query.is_none_or(|needle| {
                    subscription.pattern.contains(needle)
                        || subscription.session_id.contains(needle)
                        || subscription.subscription_id.to_string().contains(needle)
                }) {
                    let stats = route_stats.get(&(family, subscription.pattern.clone()));
                    Some(NoticeDeliveryObservation {
                        route_family: family,
                        realm: subscription.realm,
                        area: parsed.as_ref().map(|parts| parts.area.clone()),
                        resource: parsed.as_ref().map(|parts| parts.resource.clone()),
                        route: subscription.pattern,
                        session_id: Some(subscription.session_id),
                        subscription_id: Some(subscription.subscription_id),
                        status: "active_subscription".to_string(),
                        notifications_received: subscription.notifications_received,
                        publishes_total: stats.map_or(0, |item| item.publishes_total),
                        publishes_per_minute: stats.map_or(0.0, |item| item.publishes_per_minute),
                    })
                } else {
                    None
                }
            })
            .take(limit)
            .collect();

    crate::api::admin::json_response(NoticeDeliveryObservationList {
        route_family: family,
        limit,
        observations,
    })
}

/// Returns active notice subscriptions for a specific resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn notice_subscriptions_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
) -> Response {
    if let Some(response) = failed_notice_family_response(runtime, family) {
        return response;
    }
    let subscriptions = runtime
        .notice_list_subscriptions(Some(path.realm), None)
        .into_iter()
        .filter(|subscription| {
            matches_family(family, subscription.route_family)
                && matches_resource_route(&subscription.pattern, path)
        })
        .collect();
    crate::api::admin::json_response(NoticeSubscriptionsList {
        subscriptions,
        diagnostics: failed_notice_diagnostics(runtime, family),
    })
}

/// Returns recent notice timeline events for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn notice_events_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
    limit: usize,
) -> Response {
    if let Some(response) = failed_notice_family_response(runtime, family) {
        return response;
    }
    let subscriptions = runtime
        .notice_list_subscriptions(Some(path.realm), None)
        .into_iter()
        .filter(|subscription| matches_family(family, subscription.route_family))
        .collect::<Vec<_>>();
    let routes = runtime
        .notice_list_routes(Some(path.realm))
        .into_iter()
        .filter(|route| matches_family(family, route.route_family))
        .collect::<Vec<_>>();
    crate::api::admin::json_response(troubleshooting::notice_resource_timeline(
        &subscriptions,
        &routes,
        &runtime.admin_read_model().failed_notice_families(family),
        path,
        limit,
    ))
}
