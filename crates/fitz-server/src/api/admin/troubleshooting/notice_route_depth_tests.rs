//! Notice routes have any depth, and none is left out.

use super::{analyze_notice, DiagnosticHotspot};
use crate::api::admin::list::NoticeRouteInfo;
use time::UtcDateTime;

fn entries(routes: &[&str]) -> Vec<DiagnosticHotspot> {
    let routes: Vec<_> = routes
        .iter()
        .map(|route| NoticeRouteInfo {
            route_family: 1,
            route: (*route).to_string(),
            subscribers: 1,
            publishes_total: 0,
            publishes_per_minute: 0.0,
        })
        .collect();
    analyze_notice(&[], &routes, UtcDateTime::now())
        .hotspots
        .into_iter()
        .map(|item| item.hotspot)
        .collect()
}

fn entry(route: &str) -> DiagnosticHotspot {
    let path = route.strip_prefix("notice://").expect("Notice route");
    entries(&[route])
        .into_iter()
        .find(|entry| {
            entry.domain == "notice"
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
fn should_report_a_notice_route_with_two_segments() {
    // Arrange
    let route = "notice://billing/charged";

    // Act
    let entry = entry(route);

    // Assert
    assert_eq!((entry.resource, entry.subscriptions), (None, Some(0)));
}

#[test]
fn should_keep_deep_notice_routes_of_one_resource_apart() {
    // Arrange
    let routes = [
        "notice://prod/events/orders/created",
        "notice://prod/events/orders/paid",
        "notice://prod/events/orders/shipped",
    ];

    // Act
    let mut paths: Vec<_> = entries(&routes)
        .iter()
        .filter_map(DiagnosticHotspot::path)
        .collect();
    paths.sort();

    // Assert
    assert_eq!(
        paths,
        [
            "prod/events/orders/created",
            "prod/events/orders/paid",
            "prod/events/orders/shipped"
        ]
    );
}

#[test]
fn should_suggest_nothing_for_a_notice_route_without_a_resource() {
    // Arrange
    let route = "notice://billing/charged";

    // Act
    let endpoints = suggested_endpoints(route);

    // Assert
    assert_eq!(endpoints, Vec::<String>::new());
}

#[test]
fn should_suggest_the_resource_of_a_deep_notice_route() {
    // Arrange
    let route = "notice://prod/events/orders/created";

    // Act
    let endpoints = suggested_endpoints(route);

    // Assert
    let resource = "/api/v1/1/notice/realms/prod/areas/events/resources/orders";
    assert_eq!(
        endpoints,
        [resource.to_string(), format!("{resource}/events")]
    );
}
