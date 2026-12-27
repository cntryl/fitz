//! Lost responses are reported whether or not some route has calls.

use super::{analyze_rpc, DiagnosisLabel, DiagnosticSeverity};
use crate::api::admin::list::RpcPendingRequest;
use fitz_core::runtime::utc::rfc3339;
use time::UtcDateTime;

fn data_loss_severities(responses_missing_pending: u64) -> Vec<DiagnosticSeverity> {
    let calls = [RpcPendingRequest {
        route_family: 1,
        correlation_id: "1".to_string(),
        route: "rpc://prod/api/users/get".to_string(),
        submitted_at: rfc3339(UtcDateTime::now()),
        age_seconds: 0,
        worker_session_id: Some("9001".to_string()),
    }];
    analyze_rpc(
        &[],
        &calls,
        0,
        0,
        0,
        0,
        0,
        responses_missing_pending,
        UtcDateTime::now(),
    )
    .hotspots
    .into_iter()
    .map(|item| item.hotspot.snapshot)
    .filter(|snapshot| snapshot.diagnosis_label() == DiagnosisLabel::DataLossRisk)
    .map(|snapshot| snapshot.severity)
    .collect()
}

#[test]
fn should_report_lost_responses_while_a_route_has_a_call() {
    // Arrange
    let responses_missing_pending = 2;

    // Act
    let severities = data_loss_severities(responses_missing_pending);

    // Assert
    assert_eq!(severities, [DiagnosticSeverity::High]);
}

#[test]
fn should_report_no_data_loss_without_a_recent_lost_response() {
    // Arrange
    let responses_missing_pending = 0;

    // Act
    let severities = data_loss_severities(responses_missing_pending);

    // Assert
    assert_eq!(severities, Vec::<DiagnosticSeverity>::new());
}
