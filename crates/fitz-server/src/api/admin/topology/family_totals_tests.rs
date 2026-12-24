//! The numbers in one family's topology are that family's own.

use super::{build_family_topology, build_messaging_topology, mcp_topology_value};
use crate::api::admin::list::RpcPendingRequest;
use crate::api::admin::troubleshooting::PressureHistory;
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::runtime::Router;
use std::sync::Arc;
use std::time::Instant;

/// Broker counters are process-wide and only ever rise, so other tests cannot
/// lower what these tests add.
fn count_broker_wide_failures() {
    let metrics = crate::observability::metrics();
    metrics.counter_add("rpc_request_timeouts_total", 3);
    metrics.counter_add("rpc_backpressure_rejects_total", 3);
    metrics.counter_add("fitz_router_backpressure_total", 3);
}

fn idle_runtime() -> Runtime {
    Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new())
}

fn topology_value(runtime: &Runtime) -> serde_json::Value {
    serde_json::to_value(build_family_topology(runtime, 1)).expect("topology JSON")
}

fn rpc_lane(topology: &serde_json::Value) -> &serde_json::Value {
    topology["lanes"]
        .as_array()
        .expect("lanes")
        .iter()
        .find(|lane| lane["id"] == "rpc")
        .expect("rpc lane")
}

#[test]
fn should_keep_broker_wide_failures_out_of_a_family_lane_state() {
    // Arrange
    let runtime = idle_runtime();
    count_broker_wide_failures();

    // Act
    let topology = topology_value(&runtime);

    // Assert
    assert_eq!(rpc_lane(&topology)["state"], "quiet");
}

#[test]
fn should_keep_broker_wide_failures_out_of_an_mcp_family_lane_state() {
    // Arrange
    let runtime = idle_runtime();
    count_broker_wide_failures();

    // Act
    let topology = mcp_topology_value(&runtime, Some(1));

    // Assert
    assert_eq!(rpc_lane(&topology)["state"], "quiet");
}

#[test]
fn should_keep_broker_wide_totals_out_of_a_family_topology() {
    // Arrange
    let runtime = idle_runtime();
    count_broker_wide_failures();

    // Act
    let topology = build_family_topology(&runtime, 1);

    // Assert
    assert_eq!(topology.broker.router_backpressure_total, 0);
}

#[test]
fn should_mark_an_unmeasured_broker_total_of_a_family_topology() {
    // Arrange
    let runtime = idle_runtime();

    // Act
    let topology = build_family_topology(&runtime, 1);

    // Assert
    assert!(topology
        .unavailable_fields
        .iter()
        .any(|pointer| pointer == "/broker/router_backpressure_total"));
}

#[test]
fn should_point_an_unmeasured_lane_counter_at_its_value() {
    // Arrange
    let runtime = idle_runtime();

    // Act
    let topology = topology_value(&runtime);

    // Assert
    let marked: Vec<_> = topology["unavailable_fields"]
        .as_array()
        .expect("unmeasured values")
        .iter()
        .filter_map(|pointer| pointer.as_str()?.strip_suffix("/value"))
        .filter_map(|counter| topology.pointer(counter)?["key"].as_str())
        .collect();
    assert!(marked.contains(&"timeouts"), "{marked:?}");
}

#[test]
fn should_show_a_family_own_pressure_in_its_lane_state() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![RpcPendingRequest {
        route_family: 1,
        correlation_id: "1".to_string(),
        route: "rpc://prod/api/users/get".to_string(),
        submitted_at: "2026-10-04T00:00:00Z".to_string(),
        age_seconds: 600,
        worker_session_id: None,
    }]);
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let topology = topology_value(&runtime);

    // Assert
    assert_eq!(rpc_lane(&topology)["state"], "blocked");
}

#[test]
fn should_keep_broker_wide_totals_in_the_broker_topology() {
    // Arrange
    let runtime = idle_runtime();
    count_broker_wide_failures();

    // Act
    let topology = build_messaging_topology(&runtime);

    // Assert
    assert!(topology.broker.router_backpressure_total >= 3);
    assert_eq!(topology.unavailable_fields, Vec::<String>::new());
}

/// The KV lane of the whole broker after a failed commit, judged against
/// `history`. Diagnostics do not judge this counter.
fn kv_lane_after_a_failed_commit(history: PressureHistory) -> serde_json::Value {
    let runtime = idle_runtime();
    *runtime.pressure_history.lock() = history;
    crate::observability::metrics().counter_add("fitz_kv_commits_failed_total", 1);
    let topology = serde_json::to_value(build_messaging_topology(&runtime)).expect("topology JSON");
    topology["lanes"]
        .as_array()
        .expect("lanes")
        .iter()
        .find(|lane| lane["id"] == "kv")
        .expect("kv lane")
        .clone()
}

#[test]
fn should_not_mark_a_broker_lane_for_a_total_that_is_not_recent() {
    // Arrange
    let history = PressureHistory::without_samples();

    // Act
    let lane = kv_lane_after_a_failed_commit(history);

    // Assert
    assert_ne!(lane["state"], "pressure");
}

#[test]
fn should_mark_a_broker_lane_for_a_recent_increase() {
    // Arrange
    let history = PressureHistory::starting_at(Instant::now());

    // Act
    let lane = kv_lane_after_a_failed_commit(history);

    // Assert
    assert_eq!(lane["state"], "pressure");
}

#[test]
fn should_name_the_recent_increase_that_marks_a_broker_lane() {
    // Arrange
    let history = PressureHistory::starting_at(Instant::now());

    // Act
    let lane = kv_lane_after_a_failed_commit(history);

    // Assert
    assert!(lane["counters"]
        .as_array()
        .expect("counters")
        .iter()
        .any(|counter| counter["key"] == "recent_failed_commits"));
}
