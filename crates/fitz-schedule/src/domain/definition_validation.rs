//! Shared validation for schedule definitions at actor and transport boundaries.

use super::route_grammar::{validate_concrete_schedule_route, validate_new_schedule_route};
use super::{cron::CronSchedule, ScheduleActor, ScheduleDeliveryMode};
use super::{ScheduleFailure, ScheduleFailureCategory};

/// Why CREATE must refuse a definition, if it must.
///
/// Sending a stored definition again unchanged is always accepted, also when its
/// route would be refused today. It changes nothing.
pub(crate) fn schedule_definition_failure(
    actor: &ScheduleActor,
    route: &str,
    cron: &str,
    delivery_mode: ScheduleDeliveryMode,
    payload: &[u8],
) -> Option<ScheduleFailure> {
    let checked = if actor.stores_definition(route, cron, delivery_mode, payload) {
        validate_concrete_schedule_route(route)
    } else {
        validate_new_schedule_route(route)
    };
    if let Err(error) = checked {
        return Some(ScheduleFailure::new(
            ScheduleFailureCategory::InvalidTarget,
            error,
        ));
    }
    CronSchedule::parse(cron)
        .err()
        .map(|error| ScheduleFailure::new(ScheduleFailureCategory::InvalidCron, error))
}
