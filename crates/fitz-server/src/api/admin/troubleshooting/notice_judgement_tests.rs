//! Notice routes are judged by their own changes and by dropped messages,
//! never by the size of their audience.

use super::analysis_kv_stream_notice::notice_drop_hotspot;
use super::{
    analyze_notice, notice_resource_diagnostics, DiagnosisLabel, DiagnosticHotspot,
    DiagnosticSeverity,
};
use crate::api::admin::list::{NoticeRouteInfo, NoticeSubscription};
use fitz_core::runtime::utc::rfc3339;
use time::{SignedDuration, UtcDateTime};

fn notice_row(
    id: u64,
    route: &str,
    subscribers: usize,
    created_at: UtcDateTime,
) -> (NoticeSubscription, NoticeRouteInfo) {
    (
        NoticeSubscription {
            route_family: 1,
            subscription_id: id,
            session_id: format!("session-{id}"),
            realm: "prod".to_string(),
            pattern: route.to_string(),
            created_at: rfc3339(created_at),
            notifications_received: 0,
        },
        NoticeRouteInfo {
            route_family: 1,
            route: route.to_string(),
            subscribers,
            publishes_total: 0,
            publishes_per_minute: 0.0,
        },
    )
}

fn hotspot_of(resource: &str, rows: &[(NoticeSubscription, NoticeRouteInfo)]) -> DiagnosticHotspot {
    let (subscriptions, routes): (Vec<_>, Vec<_>) = rows.iter().cloned().unzip();
    analyze_notice(&subscriptions, &routes, UtcDateTime::now())
        .hotspots
        .into_iter()
        .map(|item| item.hotspot)
        .find(|hotspot| hotspot.resource.as_deref() == Some(resource))
        .expect("hotspot of the route")
}

fn old_and_new_routes() -> [(NoticeSubscription, NoticeRouteInfo); 2] {
    let now = UtcDateTime::now();
    [
        notice_row(
            1,
            "notice://prod/events/old",
            1,
            now - SignedDuration::days(1),
        ),
        notice_row(2, "notice://prod/events/new", 1, now),
    ]
}

#[test]
fn should_not_report_a_change_on_a_notice_route_that_did_not_change() {
    // Arrange
    let rows = old_and_new_routes();

    // Act
    let snapshot = hotspot_of("old", &rows).snapshot;

    // Assert
    assert_eq!(
        (snapshot.last_changed_at, snapshot.recent_transition_count),
        (None, 0)
    );
}

#[test]
fn should_report_the_change_on_the_notice_route_that_changed() {
    // Arrange
    let rows = old_and_new_routes();

    // Act
    let snapshot = hotspot_of("new", &rows).snapshot;

    // Assert
    assert_eq!(snapshot.recent_transition_count, 1);
}

#[test]
fn should_not_rate_a_popular_notice_route_as_a_problem() {
    // Arrange
    let rows = [notice_row(
        1,
        "notice://prod/events/orders",
        500,
        UtcDateTime::now(),
    )];

    // Act
    let hotspot = hotspot_of("orders", &rows);

    // Assert
    assert_eq!(
        (
            hotspot.snapshot.severity,
            hotspot.snapshot.waiter_count,
            hotspot.backlog
        ),
        (DiagnosticSeverity::Low, 0, None)
    );
}

#[test]
fn should_not_rate_a_popular_notice_resource_as_a_problem() {
    // Arrange
    let subscriptions = 500;

    // Act
    let snapshot = notice_resource_diagnostics(subscriptions, &[]);

    // Assert
    assert_eq!(
        (snapshot.severity, snapshot.waiter_count),
        (DiagnosticSeverity::Low, 0)
    );
}

#[test]
fn should_report_recently_dropped_notifications_with_high_severity() {
    // Arrange
    let dropped = 3;

    // Act
    let snapshot = notice_drop_hotspot(dropped)
        .expect("hotspot")
        .hotspot
        .snapshot;

    // Assert
    assert_eq!(
        (
            snapshot.diagnosis_label(),
            snapshot.severity,
            snapshot.failure_count
        ),
        (
            DiagnosisLabel::TransportBackpressure,
            DiagnosticSeverity::High,
            3
        )
    );
}

#[test]
fn should_report_nothing_without_recently_dropped_notifications() {
    // Arrange
    let dropped = 0;

    // Act
    let hotspot = notice_drop_hotspot(dropped);

    // Assert
    assert_eq!(hotspot.map(|item| item.hotspot.domain), None);
}
