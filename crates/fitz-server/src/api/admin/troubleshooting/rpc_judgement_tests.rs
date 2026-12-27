//! Only a call that no worker holds is waiting, and workers are matched to
//! calls by their registration pattern.

use super::{
    analyze_rpc, rpc_resource_timeline, DiagnosisLabel, DiagnosticHotspot, DiagnosticSeverity,
};
use crate::api::admin::list::{RpcPendingRequest, RpcWorker};
use crate::api::admin::ResourcePath;
use fitz_core::runtime::utc::rfc3339;
use time::UtcDateTime;

const ROUTE: &str = "rpc://prod/api/users/get";

fn call(correlation_id: u32, worker: Option<&str>, age_seconds: u64) -> RpcPendingRequest {
    RpcPendingRequest {
        route_family: 1,
        correlation_id: correlation_id.to_string(),
        route: ROUTE.to_string(),
        submitted_at: rfc3339(UtcDateTime::now()),
        age_seconds,
        worker_session_id: worker.map(str::to_string),
    }
}

fn running_call(correlation_id: u32) -> RpcPendingRequest {
    call(correlation_id, Some("9001"), 0)
}

fn worker(route: &str) -> RpcWorker {
    RpcWorker {
        route_family: 1,
        session_id: "9001".to_string(),
        realm: "prod".to_string(),
        route: route.to_string(),
        registered_at: rfc3339(UtcDateTime::now()),
        requests_handled: 12,
        average_latency_ms: 4.5,
    }
}

fn route_entry(workers: &[RpcWorker], calls: &[RpcPendingRequest]) -> DiagnosticHotspot {
    let analysis = analyze_rpc(workers, calls, 0, 0, 0, 0, 0, 0, UtcDateTime::now());
    analysis
        .hotspots
        .into_iter()
        .map(|item| item.hotspot)
        .find(|entry| {
            entry.domain == "rpc"
                && entry.family == Some(1)
                && entry.path().as_deref() == Some("prod/api/users/get")
        })
        .expect("entry of rpc://prod/api/users/get in family 1")
}

fn judgement(entry: &DiagnosticHotspot) -> (DiagnosisLabel, DiagnosticSeverity) {
    (
        entry.snapshot.diagnosis_label(),
        entry.snapshot.severity.clone(),
    )
}

#[test]
fn should_not_report_starvation_for_a_call_that_a_wildcard_worker_is_running() {
    // Arrange
    let workers = [worker("rpc://prod/api/**")];

    // Act
    let entry = route_entry(&workers, &[running_call(1)]);

    // Assert
    assert_eq!(entry.workers, Some(1));
    assert_eq!(
        judgement(&entry),
        (DiagnosisLabel::Throughput, DiagnosticSeverity::Low)
    );
}

#[test]
fn should_not_report_a_backlog_for_calls_that_a_worker_is_already_running() {
    // Arrange
    let workers = [worker(ROUTE)];
    let calls = [1, 2, 3, 4].map(running_call);

    // Act
    let entry = route_entry(&workers, &calls);

    // Assert
    assert_eq!((entry.backlog, entry.inflight), (Some(0), Some(4)));
    assert_eq!(
        judgement(&entry),
        (DiagnosisLabel::Throughput, DiagnosticSeverity::Low)
    );
}

#[test]
fn should_report_starvation_for_a_waiting_call_that_no_worker_matches() {
    // Arrange
    let workers = [worker("rpc://prod/billing/**")];

    // Act
    let entry = route_entry(&workers, &[call(1, None, 0)]);

    // Assert
    assert_eq!(
        judgement(&entry),
        (DiagnosisLabel::WorkerStarvation, DiagnosticSeverity::High)
    );
}

#[test]
fn should_report_contention_for_a_call_that_waits_for_a_busy_wildcard_worker() {
    // Arrange
    let workers = [worker("rpc://prod/api/**")];
    let calls = [running_call(1), call(2, None, 0)];

    // Act
    let entry = route_entry(&workers, &calls);

    // Assert
    assert_eq!((entry.backlog, entry.inflight), (Some(1), Some(1)));
    assert_eq!(
        judgement(&entry),
        (DiagnosisLabel::Contention, DiagnosticSeverity::Medium)
    );
}

#[test]
fn should_report_a_backlog_for_a_call_that_has_waited_long_for_a_worker() {
    // Arrange
    let workers = [worker(ROUTE)];
    let calls = [running_call(1), call(2, None, 45)];

    // Act
    let entry = route_entry(&workers, &calls);

    // Assert
    assert_eq!(
        judgement(&entry),
        (DiagnosisLabel::BacklogGrowth, DiagnosticSeverity::High)
    );
}

#[test]
fn should_not_report_a_backlog_in_the_timeline_for_running_calls() {
    // Arrange
    let workers = [worker(ROUTE)];
    let calls = [1, 2, 3, 4].map(running_call);
    let path = ResourcePath {
        realm: "prod",
        area: "api",
        resource: "users",
    };

    // Act
    let timeline = rpc_resource_timeline(&workers, &calls, &path, 10);

    // Assert
    assert_eq!(timeline.diagnostics.current_stage, "throughput");
}
