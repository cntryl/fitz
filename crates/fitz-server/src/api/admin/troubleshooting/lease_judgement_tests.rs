//! A lease is a stale handoff only when its expiry is overdue.

use super::{analyze_lease, DiagnosisLabel, DiagnosticSeverity};
use crate::api::admin::list::LeaseInfo;
use fitz_core::runtime::utc::rfc3339;
use time::{SignedDuration, UtcDateTime};

fn lease_judgement(expires_in_seconds: i64) -> (DiagnosisLabel, DiagnosticSeverity) {
    let now = UtcDateTime::now();
    let leases = [LeaseInfo {
        route_family: 1,
        realm: "prod".to_string(),
        area: "locks".to_string(),
        resource: "leader".to_string(),
        owner_id: "worker".to_string(),
        owner_session_id: "7".to_string(),
        acquired_at: rfc3339(now - SignedDuration::hours(1)),
        expires_at: rfc3339(now + SignedDuration::seconds(expires_in_seconds)),
        renewals: 360,
        fencing_token: 1,
    }];
    let snapshot = analyze_lease(&leases, now).diagnostics.snapshot;
    (snapshot.diagnosis_label(), snapshot.severity)
}

#[test]
fn should_not_report_a_high_severity_handoff_when_a_short_lease_is_renewed_on_time() {
    // Arrange
    let remaining_seconds = 29;

    // Act
    let judgement = lease_judgement(remaining_seconds);

    // Assert
    assert_eq!(
        judgement,
        (DiagnosisLabel::Contention, DiagnosticSeverity::Low)
    );
}

#[test]
fn should_not_report_a_lease_that_is_about_to_expire() {
    // Arrange
    let remaining_seconds = 0;

    // Act
    let judgement = lease_judgement(remaining_seconds);

    // Assert
    assert_eq!(
        judgement,
        (DiagnosisLabel::Contention, DiagnosticSeverity::Low)
    );
}

#[test]
fn should_report_a_lease_held_past_its_expiry_as_a_stale_handoff() {
    // Arrange
    let remaining_seconds = -30;

    // Act
    let judgement = lease_judgement(remaining_seconds);

    // Assert
    assert_eq!(
        judgement,
        (DiagnosisLabel::StaleHandoff, DiagnosticSeverity::High)
    );
}
