//! Every suggested next step is an address that the admin router serves and a
//! tool call that an MCP client can make.

use super::model::SuggestedQuery;
use super::runtime_snapshot::failed_family_hotspot;
use super::{DiagnosisLabel, DiagnosticHotspot, DiagnosticSnapshot, PressureHistory};
use crate::api::admin::auth::{AdminAuth, AdminPrincipal, AdminRouteFamilyAccess};
use crate::api::http::Body;
use crate::api::mcp::{
    McpCapabilityPolicy, McpExecutionContext, McpScopedResourceRequest, McpToolRegistry,
};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::runtime::Router;
use bytes::Bytes;
use hyper::{header::COOKIE, StatusCode};
use std::sync::Arc;

const DOMAINS: [&str; 7] = [
    "kv", "queue", "stream", "notice", "rpc", "lease", "schedule",
];

fn hotspot(domain: &str, label: DiagnosisLabel, family: Option<u64>) -> DiagnosticHotspot {
    let mut snapshot = DiagnosticSnapshot::healthy();
    snapshot.current_stage = label.as_str().to_string();
    let scoped = domain != "broker";
    DiagnosticHotspot {
        domain: domain.to_string(),
        realm: scoped.then(|| "prod east".to_string()),
        area: scoped.then(|| "jobs+more".to_string()),
        resource: scoped.then(|| "worker".to_string()),
        operation: matches!(domain, "rpc" | "schedule").then(|| "send".to_string()),
        family,
        backlog: None,
        inflight: None,
        ready: None,
        delayed: None,
        dead_letters: None,
        workers: None,
        subscriptions: None,
        owner_session: None,
        worker_session: None,
        snapshot,
    }
}

/// Every kind of suggestion: each domain, with the resource first and with the
/// timeline first, and the broker-wide ones.
fn every_suggestion() -> Vec<SuggestedQuery> {
    DOMAINS
        .iter()
        .flat_map(|domain| {
            [
                hotspot(domain, DiagnosisLabel::Contention, Some(2)),
                hotspot(domain, DiagnosisLabel::StaleHandoff, Some(2)),
            ]
        })
        .chain([
            hotspot("broker", DiagnosisLabel::Throughput, None),
            failed_family_hotspot(&[("kv", "KV")], 2).hotspot,
        ])
        .flat_map(|hotspot| hotspot.suggested_queries())
        .collect()
}

fn admin_runtime() -> (Arc<Runtime>, String) {
    let mut runtime = Runtime::with_test_domains_for_tests();
    runtime.admin_auth = Arc::new(AdminAuth::protected_for_tests());
    runtime.mark_storage_ready();
    runtime.mark_domains_ready();
    runtime.mark_auth_config_ready();
    runtime.mark_startup_complete();
    let cookie = runtime
        .admin_auth()
        .issue_session_cookie(&AdminPrincipal {
            username: "root".to_string(),
            route_family_access: AdminRouteFamilyAccess::wildcard(),
        })
        .expect("session cookie");
    let cookie = cookie.split(';').next().expect("cookie pair").to_string();
    (Arc::new(runtime), cookie)
}

async fn status_of(runtime: &Arc<Runtime>, cookie: &str, address: &str) -> StatusCode {
    let request = hyper::Request::builder()
        .uri(address)
        .header(COOKIE, cookie)
        .body(Body::new(Bytes::new()))
        .expect("admin request");
    crate::api::admin::handlers::handle_request(request, Arc::clone(runtime))
        .await
        .expect("admin response")
        .status()
}

#[tokio::test]
async fn should_serve_every_suggested_address() {
    // Arrange
    let (runtime, cookie) = admin_runtime();
    let suggestions = every_suggestion();

    // Act
    let mut unserved = Vec::new();
    for query in &suggestions {
        let status = status_of(&runtime, &cookie, &query.endpoint).await;
        if status != StatusCode::OK {
            unserved.push((query.endpoint.clone(), status));
        }
    }

    // Assert
    assert_eq!(unserved, Vec::<(String, StatusCode)>::new());
    assert_eq!(suggestions.len(), DOMAINS.len() * 4 + 3);
}

#[test]
fn should_put_the_route_family_in_a_suggested_address() {
    // Arrange
    let hotspot = hotspot("rpc", DiagnosisLabel::Contention, Some(2));

    // Act
    let endpoints: Vec<_> = hotspot
        .suggested_queries()
        .into_iter()
        .map(|query| query.endpoint)
        .collect();

    // Assert
    let resource = "/api/v1/2/rpc/realms/prod%20east/areas/jobs%2Bmore/resources/worker";
    assert_eq!(
        endpoints,
        [
            format!("{resource}/operations/send"),
            format!("{resource}/events")
        ]
    );
}

#[test]
fn should_suggest_nothing_for_a_resource_of_an_unknown_route_family() {
    // Arrange
    let hotspot = hotspot("queue", DiagnosisLabel::Contention, None);

    // Act
    let suggestions = hotspot.suggested_queries();

    // Assert
    assert_eq!(suggestions.len(), 0);
}

#[test]
fn should_suggest_only_tools_that_an_mcp_client_is_offered() {
    // Arrange
    let offered: Vec<_> = McpToolRegistry::read_only()
        .tool_descriptors()
        .into_iter()
        .map(|tool| tool.name)
        .collect();

    // Act
    let unknown: Vec<_> = every_suggestion()
        .into_iter()
        .map(|query| query.mcp_tool.expect("tool call").name)
        .filter(|name| !offered.contains(name))
        .collect();

    // Assert
    assert_eq!(unknown, Vec::<String>::new());
}

#[test]
fn should_suggest_resource_tool_arguments_that_name_the_same_resource() {
    // Arrange
    let hotspot = hotspot("lease", DiagnosisLabel::Contention, Some(2));

    // Act
    let call = hotspot.suggested_queries()[0].mcp_tool.clone();
    let arguments =
        serde_json::to_value(call.expect("tool call").arguments).expect("tool arguments");
    let request: McpScopedResourceRequest =
        serde_json::from_value(arguments).expect("resource request");

    // Assert
    assert_eq!(
        (
            request.route_family,
            request.resource.scheme.as_str(),
            request.resource.realm.as_str(),
            request.resource.area.as_str(),
            request.resource.resource.as_str(),
        ),
        (Some(2), "lease", "prod east", "jobs+more", "worker")
    );
}

#[test]
fn should_suggest_a_tool_that_a_caller_of_the_failed_family_may_call() {
    // Arrange
    let (runtime, _cookie) = admin_runtime();
    runtime.admin_auth().set_provisioned_route_families(&[1, 2]);
    let context = McpExecutionContext::authenticated(
        AdminPrincipal {
            username: "family-two".to_string(),
            route_family_access: AdminRouteFamilyAccess::Explicit(vec!["2".to_string()]),
        },
        crate::auth::default_anonymous_permissions(),
    );
    let call = failed_family_hotspot(&[("kv", "KV")], 2)
        .hotspot
        .suggested_queries()
        .remove(0)
        .mcp_tool
        .expect("tool call");
    let arguments = serde_json::to_value(call.arguments).expect("tool arguments");

    // Act
    let answer = McpToolRegistry::read_only().execute(
        &call.name,
        &runtime,
        &context,
        &McpCapabilityPolicy::read_only(),
        Some(&arguments),
    );

    // Assert
    assert_eq!(answer.err().map(|error| error.to_string()), None);
}

/// Which suggestions of the MCP troubleshooting answer name a tool call.
fn suggested_tool_calls(registry: &McpToolRegistry, policy: &McpCapabilityPolicy) -> Vec<bool> {
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![crate::api::admin::list::RpcPendingRequest {
        route_family: 1,
        correlation_id: "1".to_string(),
        route: "rpc://prod/api/users/get".to_string(),
        submitted_at: "2026-10-04T00:00:00Z".to_string(),
        age_seconds: 1,
        worker_session_id: None,
    }]);
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    // Broker counters are process-wide and must not add entries of their own.
    *runtime.pressure_history.lock() = PressureHistory::without_samples();
    let context = McpExecutionContext::authenticated(
        AdminPrincipal {
            username: "admin".to_string(),
            route_family_access: AdminRouteFamilyAccess::wildcard(),
        },
        crate::auth::default_anonymous_permissions(),
    );
    let answer = registry
        .execute(
            "get_global_troubleshooting",
            &runtime,
            &context,
            policy,
            None,
        )
        .expect("troubleshooting");
    let entry = answer["hotspots"]
        .as_array()
        .expect("entries")
        .iter()
        .find(|entry| {
            entry["domain"] == "rpc"
                && entry["family"] == 1
                && entry["realm"] == "prod"
                && entry["area"] == "api"
                && entry["resource"] == "users"
                && entry["operation"] == "get"
        })
        .expect("entry of rpc://prod/api/users/get in family 1");
    assert_eq!(
        &answer["top_bottleneck"], entry,
        "the answer suggests steps for its top entry only"
    );
    answer["incident_summary"]["suggested_next_queries"]
        .as_array()
        .expect("suggestions")
        .iter()
        .map(|query| query.get("mcp_tool").is_some())
        .collect()
}

#[test]
fn should_leave_out_a_tool_call_that_a_summary_server_does_not_offer() {
    // Arrange
    let registry = McpToolRegistry::summary_only();
    let policy = McpCapabilityPolicy::summary_only();

    // Act
    let named = suggested_tool_calls(&registry, &policy);

    // Assert
    assert_eq!(named, [false, false]);
}

#[test]
fn should_name_the_tool_calls_that_a_read_only_server_offers() {
    // Arrange
    let registry = McpToolRegistry::read_only();
    let policy = McpCapabilityPolicy::read_only();

    // Act
    let named = suggested_tool_calls(&registry, &policy);

    // Assert
    assert_eq!(named, [true, true]);
}
