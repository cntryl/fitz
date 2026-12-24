use super::super::{
    matches_family, route_quad, troubleshooting, ResourcePath, Response, RouteFamily, Runtime,
    ScheduleExecutionObservation, ScheduleExecutionObservationList,
    ScheduleExecutionObservationRequest, ScheduleMissedObservation, ScheduleMissedObservationList,
    ScheduleMissedObservationRequest,
};
use super::timestamp_ms_to_rfc3339;
use std::collections::HashMap;

fn unanswered_response(error: &str) -> Response {
    crate::api::admin::error_response(hyper::StatusCode::SERVICE_UNAVAILABLE, error)
}

/// Returns current schedule execution observations for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
///
/// # Panics
///
/// Panics if the route family was not validated at the HTTP boundary.
#[must_use]
pub fn schedule_executions_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    request: &ScheduleExecutionObservationRequest,
) -> Response {
    let family = RouteFamily::try_from(request.family)
        .expect("admin route family is validated at the HTTP boundary");
    let claims = match runtime.schedule_list_pending_claims(family) {
        Ok(claims) => claims,
        Err(error) => return unanswered_response(&error),
    };
    let pending_handoffs = claims
        .into_iter()
        .filter_map(|claim| {
            let route = route_quad(&claim.route)?;
            (path.matches(route.realm, route.area, route.resource)
                && request
                    .operation
                    .as_deref()
                    .is_none_or(|expected| route.operation == expected))
            .then(|| route.operation.to_string())
        })
        .fold(HashMap::<String, usize>::new(), |mut counts, operation| {
            let count = counts.entry(operation).or_default();
            *count = count.saturating_add(1);
            counts
        });
    let mut observations = runtime
        .schedule_list_schedules(Some(path.realm))
        .into_iter()
        .filter(|schedule| {
            schedule.route_family == request.family
                && path.matches(&schedule.realm, &schedule.area, &schedule.resource)
                && request
                    .operation
                    .as_deref()
                    .is_none_or(|expected| schedule.operation == expected)
        })
        .skip(request.offset)
        .take(request.limit.saturating_add(1))
        .map(|schedule| {
            let pending_handoffs = pending_handoffs
                .get(&schedule.operation)
                .copied()
                .unwrap_or_default();
            ScheduleExecutionObservation {
                route_family: schedule.route_family,
                realm: schedule.realm,
                area: schedule.area,
                resource: schedule.resource,
                operation: schedule.operation,
                delivery_mode: schedule.delivery_mode,
                status: if schedule.last_run.is_some() {
                    "acknowledged_handoff".to_string()
                } else {
                    "scheduled".to_string()
                },
                cron: schedule.cron,
                next_run: schedule.next_run,
                last_run: schedule.last_run,
                executions_total: schedule.executions_total,
                pending_handoffs,
            }
        })
        .collect::<Vec<_>>();
    let has_more = observations.len() > request.limit;
    observations.truncate(request.limit);

    crate::api::admin::json_response(ScheduleExecutionObservationList {
        route_family: request.family,
        realm: path.realm.to_string(),
        area: path.area.to_string(),
        resource: path.resource.to_string(),
        offset: request.offset,
        limit: request.limit,
        has_more,
        observations,
    })
}

/// Returns pending schedule handoff observations for the requested scope.
pub(crate) fn schedule_missed_observations(
    runtime: &Runtime,
    request: &ScheduleMissedObservationRequest,
) -> Response {
    let now_ms = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX);
    let family = RouteFamily::try_from(request.family)
        .expect("admin route family is validated at the HTTP boundary");
    let claims = match runtime.schedule_list_pending_claims(family) {
        Ok(claims) => claims,
        Err(error) => return unanswered_response(&error),
    };
    let observations = claims
        .into_iter()
        .filter_map(|claim| {
            let route = route_quad(&claim.route)?;
            if request
                .realm
                .as_deref()
                .is_none_or(|value| route.realm == value)
                && request
                    .area
                    .as_deref()
                    .is_none_or(|value| route.area == value)
                && request
                    .resource
                    .as_deref()
                    .is_none_or(|value| route.resource == value)
                && request
                    .operation
                    .as_deref()
                    .is_none_or(|value| route.operation == value)
            {
                Some(ScheduleMissedObservation {
                    route_family: request.family,
                    realm: route.realm.to_string(),
                    area: route.area.to_string(),
                    resource: route.resource.to_string(),
                    operation: route.operation.to_string(),
                    delivery_mode: claim.delivery_mode,
                    fire_ms: claim.fire_ms,
                    fire_at: timestamp_ms_to_rfc3339(claim.fire_ms),
                    claimed_at: timestamp_ms_to_rfc3339(claim.claimed_at_ms),
                    age_seconds: now_ms.saturating_sub(claim.claimed_at_ms) / 1_000,
                    status: "pending_handoff_ack".to_string(),
                })
            } else {
                None
            }
        })
        .take(request.limit)
        .collect();

    crate::api::admin::json_response(ScheduleMissedObservationList {
        route_family: request.family,
        limit: request.limit,
        observations,
    })
}

/// Returns recent schedule timeline events for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn schedule_events_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
    limit: usize,
) -> Response {
    let schedules = runtime
        .schedule_list_schedules(Some(path.realm))
        .into_iter()
        .filter(|schedule| matches_family(family, schedule.route_family))
        .collect::<Vec<_>>();
    // Only this resource's own claims. Retries, failures and normalizations
    // are not known for one resource, so they are left out, as MCP does.
    // A family view asks its own family. The `all` view asks each family that
    // has a schedule under this resource.
    let claim_families = family.map_or_else(
        || {
            schedules
                .iter()
                .filter(|schedule| {
                    path.matches(&schedule.realm, &schedule.area, &schedule.resource)
                })
                .map(|schedule| schedule.route_family)
                .collect::<std::collections::BTreeSet<_>>()
        },
        |family| [family].into(),
    );
    // A failed family stays failed until a restart, so the `all` view does not
    // wait for it. It says that those claims are unknown.
    let failed = match family {
        None => runtime.failed_families(crate::runtime::DomainKind::Schedule, None),
        Some(_) => Vec::new(),
    };
    let (unknown, claim_families): (Vec<u64>, Vec<u64>) = claim_families
        .into_iter()
        .partition(|family| failed.contains(family));
    let claim_families = claim_families
        .into_iter()
        .filter_map(|family| RouteFamily::try_from(family).ok())
        .collect::<Vec<_>>();
    // A family that does not answer must not read as "no claims".
    let claims = match runtime.schedule_list_pending_claims_of(&claim_families) {
        Ok(claims) => claims,
        Err(error) => return unanswered_response(&error),
    };
    let claimed_at_ms = claims
        .into_iter()
        .filter(|claim| {
            route_quad(&claim.route)
                .is_some_and(|route| path.matches(route.realm, route.area, route.resource))
        })
        .map(|claim| claim.claimed_at_ms)
        .collect::<Vec<_>>();
    let oldest_claim_age_seconds = claimed_at_ms.iter().min().map_or(0, |claimed_at_ms| {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        u64::try_from(now_ms)
            .unwrap_or(u64::MAX)
            .saturating_sub(*claimed_at_ms)
            / 1_000
    });
    let mut timeline = troubleshooting::schedule_resource_timeline(
        &schedules,
        claimed_at_ms.len(),
        0,
        oldest_claim_age_seconds,
        0,
        0,
        0,
        path,
        limit,
    );
    note_unknown_claims(&mut timeline.diagnostics, &unknown);
    crate::api::admin::json_response(timeline)
}

/// Say which failed families' claims are missing, without hiding what the
/// timeline reports about the others.
fn note_unknown_claims(diagnostics: &mut troubleshooting::DiagnosticSnapshot, failed: &[u64]) {
    if failed.is_empty() {
        return;
    }
    let listed = troubleshooting::LISTED_FAMILIES;
    let mut hints = failed
        .iter()
        .take(listed)
        .map(|family| {
            format!(
                "Schedule family {family} has failed; its pending claims are unknown until the broker restarts"
            )
        })
        .collect::<Vec<_>>();
    if failed.len() > listed {
        hints.push(format!(
            "{} more Schedule families have failed; their pending claims are unknown",
            failed.len() - listed
        ));
    }
    if diagnostics.current_stage == troubleshooting::DiagnosisLabel::Healthy.as_str() {
        *diagnostics = troubleshooting::failed_family_diagnostics("Schedule", failed);
        diagnostics.explanation_hints = hints;
    } else {
        diagnostics.explanation_hints.extend(hints);
    }
}

#[cfg(test)]
mod tests {
    use super::{note_unknown_claims, troubleshooting};

    #[test]
    fn should_count_the_failed_families_beyond_the_listed_ones() {
        // Arrange
        let mut diagnostics = troubleshooting::healthy_domain_diagnostics().snapshot;
        let failed = (1..=25).collect::<Vec<u64>>();

        // Act
        note_unknown_claims(&mut diagnostics, &failed);

        // Assert
        assert_eq!(
            (
                diagnostics.explanation_hints.len(),
                diagnostics.explanation_hints.last().map(String::as_str),
            ),
            (
                troubleshooting::LISTED_FAMILIES + 1,
                Some("15 more Schedule families have failed; their pending claims are unknown"),
            )
        );
    }
}
