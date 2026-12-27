//! A pending claim is reported on its own schedule and on no other.

use super::analysis_lease_schedule::unmatched_claims_hotspot;
use super::{analyze_schedule, DiagnosticSeverity, ScoredHotspot};
use crate::api::admin::list::{ScheduleInfo, ScheduleLatencyBuckets};
use crate::control::admin::SchedulePendingClaimInfo;
use crate::domains::schedule::ScheduleDeliveryMode;
use fitz_core::runtime::utc::rfc3339;
use time::{SignedDuration, UtcDateTime};

fn schedule(route_family: u64, resource: &str) -> ScheduleInfo {
    let now = UtcDateTime::now();
    ScheduleInfo {
        route_family,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: resource.to_string(),
        operation: "send".to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: ScheduleDeliveryMode::Broadcast,
        next_run: rfc3339(now + SignedDuration::seconds(1800)),
        last_run: Some(rfc3339(now - SignedDuration::seconds(1800))),
        executions_total: 7,
        enabled: true,
    }
}

fn claim_on(route_family: u64, resource: &str) -> SchedulePendingClaimInfo {
    SchedulePendingClaimInfo {
        route_family,
        route: format!("schedule://prod/jobs/{resource}/send"),
        delivery_mode: ScheduleDeliveryMode::Broadcast,
        fire_ms: 1,
        claimed_at_ms: 1,
    }
}

fn analyzed(claim: SchedulePendingClaimInfo) -> Vec<ScoredHotspot> {
    analyze_schedule(
        &[schedule(1, "billing"), schedule(1, "payroll")],
        &[claim],
        ScheduleLatencyBuckets::default(),
        0,
        0,
        0,
        UtcDateTime::now(),
    )
    .hotspots
}

fn severity_of(hotspots: &[ScoredHotspot], family: u64, resource: &str) -> DiagnosticSeverity {
    hotspots
        .iter()
        .map(|item| &item.hotspot)
        .find(|hotspot| {
            hotspot.family == Some(family) && hotspot.resource.as_deref() == Some(resource)
        })
        .expect("schedule hotspot")
        .snapshot
        .severity
        .clone()
}

#[test]
fn should_rate_the_schedule_with_the_stuck_claim_high() {
    // Arrange
    let claim = claim_on(1, "billing");

    // Act
    let hotspots = analyzed(claim);

    // Assert
    assert_eq!(
        severity_of(&hotspots, 1, "billing"),
        DiagnosticSeverity::High
    );
}

#[test]
fn should_not_blame_another_schedule_for_a_stuck_claim() {
    // Arrange
    let claim = claim_on(1, "billing");

    // Act
    let hotspots = analyzed(claim);

    // Assert
    assert_eq!(
        severity_of(&hotspots, 1, "payroll"),
        DiagnosticSeverity::Informational
    );
}

#[test]
fn should_report_a_claim_whose_schedule_is_not_listed_on_its_own_route() {
    // Arrange
    let claim = claim_on(2, "billing");

    // Act
    let hotspots = analyzed(claim);

    // Assert
    assert_eq!(
        (
            severity_of(&hotspots, 2, "billing"),
            severity_of(&hotspots, 1, "billing")
        ),
        (DiagnosticSeverity::High, DiagnosticSeverity::Informational)
    );
}

#[test]
fn should_report_claims_that_match_no_schedule_with_high_severity() {
    // Arrange
    let unmatched = 2;

    // Act
    let hotspot = unmatched_claims_hotspot(unmatched, Some(3), true)
        .expect("hotspot")
        .hotspot;

    // Assert
    assert_eq!(
        (hotspot.snapshot.severity, hotspot.backlog, hotspot.resource),
        (DiagnosticSeverity::High, Some(2), None)
    );
}
