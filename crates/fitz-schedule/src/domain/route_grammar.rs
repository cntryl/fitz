//! Concrete Schedule identity parsing, shared by actor and storage adapters.

use fitz_core::runtime::routing::{route_exact_quad, split_scheme};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConcreteScheduleRoute<'a> {
    pub realm: &'a str,
    pub area: &'a str,
    pub resource: &'a str,
    pub operation: &'a str,
}

/// The rule for reading a route. It accepts `*` as part of a segment, because
/// brokers used to store such routes: they have to load, list and cancel. A new
/// definition takes [`validate_new_schedule_route`].
///
/// # Errors
///
/// Returns an error when `route` is not a concrete `schedule://` route with
/// non-empty realm, area, resource, and operation segments.
pub fn parse_concrete_schedule_route(route: &str) -> Result<ConcreteScheduleRoute<'_>, String> {
    let Some((scheme, path)) = split_scheme(route) else {
        return Err(
            "schedule route must be schedule://{realm}/{area}/{resource}/{operation}".to_string(),
        );
    };
    if scheme != "schedule" {
        return Err("schedule route scheme must be schedule".to_string());
    }
    // `route_exact_quad` skips leading slashes. Accepting them here would give
    // one set of storage rows a second route identity.
    if path.starts_with('/') {
        return Err(
            "schedule route must be schedule://{realm}/{area}/{resource}/{operation}".to_string(),
        );
    }

    let Some(parts) = route_exact_quad(route) else {
        return Err(
            "schedule route must be schedule://{realm}/{area}/{resource}/{operation}".to_string(),
        );
    };
    if [parts.realm, parts.area, parts.resource, parts.operation]
        .iter()
        .any(|part| part.is_empty())
    {
        return Err(
            "schedule route must be schedule://{realm}/{area}/{resource}/{operation}".to_string(),
        );
    }
    if [parts.realm, parts.area, parts.resource, parts.operation]
        .iter()
        .any(|part| *part == "*" || *part == "**")
    {
        return Err("schedule route must not contain wildcards".to_string());
    }

    Ok(ConcreteScheduleRoute {
        realm: parts.realm,
        area: parts.area,
        resource: parts.resource,
        operation: parts.operation,
    })
}

/// # Errors
///
/// Returns an error when `route` is not a valid concrete `schedule://` route.
pub fn validate_concrete_schedule_route(route: &str) -> Result<(), String> {
    parse_concrete_schedule_route(route).map(|_| ())
}

/// The rule for a route that CREATE is about to store: `*` is refused anywhere.
///
/// # Errors
///
/// Returns an error when `route` is not concrete or contains `*`.
pub(crate) fn validate_new_schedule_route(route: &str) -> Result<(), String> {
    parse_concrete_schedule_route(route)?;
    if route.contains('*') {
        return Err("schedule route must not contain wildcards".to_string());
    }
    Ok(())
}

#[cfg(test)]
#[path = "route_grammar_tests.rs"]
mod tests;
