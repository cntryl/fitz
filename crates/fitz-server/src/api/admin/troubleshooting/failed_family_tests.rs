//! A failed route family is the worst state there is, and troubleshooting
//! says so.

use super::runtime_snapshot::{failed_family_entries, FailedFamilies};
use super::{
    build_family_troubleshooting, build_troubleshooting_snapshot, DiagnosticHotspot,
    DiagnosticSeverity, GlobalTroubleshootingDiagnostics, IncidentStatus, PressureHistory,
};
use crate::api::admin::auth::{AdminPrincipal, AdminRouteFamilyAccess};
use crate::api::admin::list::RpcPendingRequest;
use crate::api::mcp::{McpCapabilityPolicy, McpExecutionContext, McpToolRegistry};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::domains::notice::NoticeDomain;
use crate::runtime::routing::RouteFamily;
use crate::runtime::Router;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Notice family 1 is live, and family 1 also has an RPC call without a worker,
/// which is a high severity entry of its own.
fn starved_runtime() -> (Runtime, NoticeDomain) {
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![RpcPendingRequest {
        route_family: 1,
        correlation_id: "1".to_string(),
        route: "rpc://prod/api/users/get".to_string(),
        submitted_at: "2026-10-04T00:00:00Z".to_string(),
        age_seconds: 600,
        worker_session_id: None,
    }]);
    let notice = NoticeDomain::new_with_families(
        Arc::new(Router::new()),
        model.notice.clone(),
        &[RouteFamily::new(1)],
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    // Broker counters are process-wide and must not add entries of their own.
    *runtime.pressure_history.lock() = PressureHistory::without_samples();
    (runtime, notice)
}

fn fail(runtime: &Runtime, notice: &NoticeDomain) {
    notice.panic_actor_for_failpoint();
    let deadline = Instant::now() + Duration::from_secs(30);
    while runtime.admin_read_model().failed_notice_families(None) != [1] {
        assert!(Instant::now() < deadline, "family 1 did not fail");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn failed_entries(diagnostics: &GlobalTroubleshootingDiagnostics) -> Vec<&DiagnosticHotspot> {
    diagnostics
        .hotspots
        .iter()
        .filter(|entry| entry.snapshot.severity == DiagnosticSeverity::Critical)
        .collect()
}

#[test]
fn should_rank_a_failed_family_above_every_other_broker_entry() {
    // Arrange
    let (runtime, notice) = starved_runtime();
    fail(&runtime, &notice);

    // Act
    let diagnostics = build_troubleshooting_snapshot(&runtime).global;

    // Assert
    let top = diagnostics.top_bottleneck.expect("top entry");
    assert_eq!(
        (top.domain.as_str(), top.family, top.snapshot.severity),
        ("notice", Some(1), DiagnosticSeverity::Critical)
    );
    assert_eq!(diagnostics.incident_summary.status, IncidentStatus::Stalled);
    assert_eq!(
        diagnostics
            .incident_summary
            .recommended_next_query
            .as_deref(),
        Some("/api/v1/1/stats")
    );
}

#[test]
fn should_report_no_failed_family_while_every_family_runs() {
    // Arrange
    let (runtime, _notice) = starved_runtime();

    // Act
    let diagnostics = build_troubleshooting_snapshot(&runtime).global;

    // Assert
    assert_eq!(failed_entries(&diagnostics).len(), 0);
}

#[test]
fn should_report_a_failed_family_in_its_own_family_view() {
    // Arrange
    let (runtime, notice) = starved_runtime();
    fail(&runtime, &notice);

    // Act
    let diagnostics = build_family_troubleshooting(&runtime, 1);

    // Assert
    let entries: Vec<_> = failed_entries(&diagnostics)
        .iter()
        .map(|entry| (entry.domain.clone(), entry.family))
        .collect();
    assert_eq!(entries, [("notice".to_string(), Some(1))]);
}

#[test]
fn should_not_report_a_failed_family_in_another_family_view() {
    // Arrange
    let (runtime, notice) = starved_runtime();
    fail(&runtime, &notice);

    // Act
    let diagnostics = build_family_troubleshooting(&runtime, 2);

    // Assert
    assert_eq!(failed_entries(&diagnostics).len(), 0);
}

#[test]
fn should_name_the_domains_of_a_failed_family_in_one_entry() {
    // Arrange
    let failed = FailedFamilies::from([(2, vec![("kv", "KV"), ("queue", "Queue")])]);

    // Act
    let entries = failed_family_entries(failed);

    // Assert
    let listed: Vec<_> = entries
        .iter()
        .map(|item| {
            (
                item.hotspot.domain.as_str(),
                item.hotspot.family,
                item.hotspot.snapshot.explanation_hints.join("; "),
            )
        })
        .collect();
    assert_eq!(
        listed,
        [(
            "broker",
            Some(2),
            "route family 2 has failed in KV, Queue and serves no requests there until the broker restarts"
                .to_string()
        )]
    );
}

/// An MCP answer of a broker whose 100 Notice families have all failed.
fn answer_with_100_failed_families(tool: &str) -> serde_json::Value {
    let model = AdminReadModel::new();
    let families: Vec<_> = (1..=100).map(RouteFamily::new).collect();
    let notice =
        NoticeDomain::new_with_families(Arc::new(Router::new()), model.notice.clone(), &families);
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    // Broker counters are process-wide and must not add entries of their own.
    *runtime.pressure_history.lock() = PressureHistory::without_samples();
    notice.panic_actor_for_failpoint();
    let deadline = Instant::now() + Duration::from_secs(30);
    while runtime
        .admin_read_model()
        .failed_notice_families(None)
        .len()
        < 100
    {
        assert!(Instant::now() < deadline, "not every family failed");
        std::thread::sleep(Duration::from_millis(1));
    }
    let context = McpExecutionContext::authenticated(
        AdminPrincipal {
            username: "admin".to_string(),
            route_family_access: AdminRouteFamilyAccess::wildcard(),
        },
        crate::auth::default_anonymous_permissions(),
    );
    McpToolRegistry::read_only()
        .execute(
            tool,
            &runtime,
            &context,
            &McpCapabilityPolicy::read_only(),
            None,
        )
        .expect("answer within the MCP budget")
}

#[test]
fn should_answer_mcp_troubleshooting_with_100_failed_families() {
    // Arrange
    let tool = "get_global_troubleshooting";

    // Act
    let answer = answer_with_100_failed_families(tool);

    // Assert
    let listed = answer["hotspots"].as_array().expect("entries").len();
    let explanation = answer["incident_summary"]["explanation"]
        .as_str()
        .expect("explanation");
    assert_eq!(
        (
            listed,
            explanation.contains("90 more route families have failed")
        ),
        (10, true)
    );
}

#[test]
fn should_answer_mcp_stats_with_100_failed_families() {
    // Arrange
    let tool = "get_global_stats";

    // Act
    let answer = answer_with_100_failed_families(tool);

    // Assert
    let listed = answer["diagnostics"]["hotspots"]
        .as_array()
        .expect("entries")
        .len();
    assert_eq!(listed, 10);
}
