//! RPC routes have any depth, and each one is its own entry.

use super::{analyze_rpc, DiagnosisLabel, DiagnosticHotspot};
use crate::api::admin::list::RpcPendingRequest;
use fitz_core::runtime::utc::rfc3339;
use time::UtcDateTime;

fn waiting_call(route: &str) -> RpcPendingRequest {
    RpcPendingRequest {
        route_family: 1,
        correlation_id: route.to_string(),
        route: route.to_string(),
        submitted_at: rfc3339(UtcDateTime::now()),
        age_seconds: 0,
        worker_session_id: None,
    }
}

fn entries(routes: &[&str]) -> Vec<DiagnosticHotspot> {
    let calls: Vec<_> = routes.iter().copied().map(waiting_call).collect();
    analyze_rpc(&[], &calls, 0, 0, 0, 0, 0, 0, UtcDateTime::now())
        .hotspots
        .into_iter()
        .map(|item| item.hotspot)
        .collect()
}

fn entry(route: &str) -> DiagnosticHotspot {
    let path = route.strip_prefix("rpc://").expect("RPC route");
    entries(&[route])
        .into_iter()
        .find(|entry| {
            entry.domain == "rpc"
                && entry.family == Some(1)
                && entry.path().as_deref() == Some(path)
        })
        .unwrap_or_else(|| panic!("no entry of {route} in family 1"))
}

fn suggested_endpoints(route: &str) -> Vec<String> {
    entry(route)
        .suggested_queries()
        .into_iter()
        .map(|query| query.endpoint)
        .collect()
}

#[test]
fn should_report_starvation_on_a_route_with_two_segments() {
    // Arrange
    let route = "rpc://billing/charge";

    // Act
    let entry = entry(route);

    // Assert
    assert_eq!(
        entry.snapshot.diagnosis_label(),
        DiagnosisLabel::WorkerStarvation
    );
}

#[test]
fn should_keep_two_deep_routes_with_the_same_first_four_segments_apart() {
    // Arrange
    let routes = [
        "rpc://prod/api/users/get/one",
        "rpc://prod/api/users/get/two",
    ];

    // Act
    let mut paths: Vec<_> = entries(&routes)
        .iter()
        .filter_map(DiagnosticHotspot::path)
        .collect();
    paths.sort();

    // Assert
    assert_eq!(paths, ["prod/api/users/get/one", "prod/api/users/get/two"]);
}

#[test]
fn should_suggest_only_the_resource_events_for_a_route_deeper_than_an_operation() {
    // Arrange
    let route = "rpc://prod/api/users/get/one";

    // Act
    let endpoints = suggested_endpoints(route);

    // Assert
    assert_eq!(
        endpoints,
        ["/api/v1/1/rpc/realms/prod/areas/api/resources/users/events"]
    );
}

#[test]
fn should_suggest_nothing_for_a_route_without_a_resource() {
    // Arrange
    let route = "rpc://billing/charge";

    // Act
    let endpoints = suggested_endpoints(route);

    // Assert
    assert_eq!(endpoints, Vec::<String>::new());
}
