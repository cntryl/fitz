use super::{
    bounded_incident_summary, build_bounded_runtime_diagnostics,
    build_runtime_diagnostics_with_schedule, summarize_incident, IncidentStatus,
    ScheduleDiagnosticCounters,
};
use crate::api::admin::troubleshooting::PressureHistory;
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminSnapshot;
use crate::control::admin::ScheduleInfo;
use crate::control::admin::{read_model::AdminReadModel, RpcWorker};
use crate::runtime::Router;
use std::sync::Arc;

#[test]
fn should_report_unknown_health_from_absence_in_a_bounded_cached_projection() {
    // Arrange
    let summary = summarize_incident(None);

    // Act
    let summary = bounded_incident_summary(summary);

    // Assert
    assert_eq!(summary.status, IncidentStatus::Unknown);
    assert!(summary.confidence <= 0.5);
    assert!(summary.explanation.contains("cached"));
}

#[test]
fn should_preserve_observed_pressure_in_a_bounded_incident_summary() {
    // Arrange
    let mut summary = summarize_incident(None);
    summary.status = IncidentStatus::Degraded;
    summary.confidence = 0.8;
    summary.explanation = "observed backlog pressure".into();

    // Act
    let summary = bounded_incident_summary(summary);

    // Assert
    assert_eq!(summary.status, IncidentStatus::Degraded);
    assert!((summary.confidence - 0.8).abs() < f64::EPSILON);
    assert_eq!(summary.explanation, "observed backlog pressure");
}

#[test]
fn should_use_explicit_live_schedule_inputs_without_attributing_cached_totals() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    let snapshot = AdminSnapshot {
        schedules: vec![ScheduleInfo::enabled_snapshot(
            1,
            "acme".into(),
            "jobs".into(),
            "alpha".into(),
            "run".into(),
            "0 * * * *".into(),
            "2999-01-01T00:00:00Z",
        )],
        pending_fire_claims: 99,
        ..AdminSnapshot::default()
    };
    let counters = ScheduleDiagnosticCounters {
        pending_fire_claims: 7,
        ..ScheduleDiagnosticCounters::default()
    };

    // Act
    let live = build_runtime_diagnostics_with_schedule(&runtime, &snapshot, counters);
    let bounded = build_bounded_runtime_diagnostics(&runtime, &snapshot);

    // Assert
    let schedule_pressure = |value: &super::RuntimeDiagnostics| {
        value
            .global
            .hotspots
            .iter()
            .find(|hotspot| hotspot.domain == "schedule")
            .unwrap()
            .backlog
    };
    assert_eq!(schedule_pressure(&live), Some(7));
    assert_eq!(schedule_pressure(&bounded), Some(0));
}

#[test]
fn should_not_report_full_health_when_global_projection_is_truncated() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_workers(
        (0..300)
            .map(|id| {
                RpcWorker::snapshot(
                    1,
                    id,
                    "acme",
                    &format!("rpc://acme/app/work-{id}/run"),
                    "2026-10-04T00:00:00Z",
                    0,
                    0.0,
                )
            })
            .collect(),
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    // Broker counters are process-wide, and other tests raise them.
    *runtime.pressure_history.lock() = PressureHistory::without_samples();

    // Act
    let diagnostics = super::build_runtime_diagnostics(&runtime);

    // Assert
    assert_eq!(
        diagnostics.global.incident_summary.status,
        IncidentStatus::Unknown
    );
    assert!(diagnostics
        .global
        .incident_summary
        .explanation
        .contains("bounded cached projection"));
}

#[test]
fn should_say_that_claims_were_not_read_by_a_caller_that_does_not_wait() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    let snapshot = AdminSnapshot {
        pending_fire_claims: 1,
        ..AdminSnapshot::default()
    };

    // Act
    let view =
        crate::api::admin::troubleshooting::family_view_diagnostics(&runtime, &snapshot, 1, false);

    // Assert
    // The hints of the label come before the hints of the entry.
    let hints = &view.global.hotspots[0].snapshot.explanation_hints;
    assert_eq!(
        hints.last().map(String::as_str),
        Some("1 pending fire claim(s); the claims were not read")
    );
}
