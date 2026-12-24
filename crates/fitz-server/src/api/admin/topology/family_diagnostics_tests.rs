//! The diagnostics in one family's topology are that family's own.

use super::{build_family_topology, mcp_topology_value};
use crate::api::admin::list::RpcPendingRequest;
use crate::api::admin::troubleshooting::{DiagnosticSeverity, PressureHistory};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::domains::notice::NoticeDomain;
use crate::runtime::routing::RouteFamily;
use crate::runtime::Router;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Family 2 has an RPC call without a worker and a live Notice domain. Family 1
/// has nothing.
fn family_two_busy() -> (Runtime, NoticeDomain) {
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![RpcPendingRequest {
        route_family: 2,
        correlation_id: "1".to_string(),
        route: "rpc://prod/api/users/get".to_string(),
        submitted_at: "2026-10-04T00:00:00Z".to_string(),
        age_seconds: 600,
        worker_session_id: None,
    }]);
    let notice = NoticeDomain::new_with_families(
        Arc::new(Router::new()),
        model.notice.clone(),
        &[RouteFamily::new(2)],
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    // Broker counters are process-wide and must not add entries of their own.
    *runtime.pressure_history.lock() = PressureHistory::without_samples();
    (runtime, notice)
}

fn family_two_failed() -> (Runtime, NoticeDomain) {
    let (runtime, notice) = family_two_busy();
    notice.panic_actor_for_failpoint();
    let deadline = Instant::now() + Duration::from_secs(30);
    while runtime.admin_read_model().failed_notice_families(None) != [2] {
        assert!(Instant::now() < deadline, "family 2 did not fail");
        std::thread::sleep(Duration::from_millis(1));
    }
    (runtime, notice)
}

#[test]
fn should_leave_another_failed_family_out_of_a_family_topology() {
    // Arrange
    let (runtime, _notice) = family_two_failed();

    // Act
    let topology = build_family_topology(&runtime, 1);

    // Assert
    assert_eq!(topology.diagnostics.hotspots.len(), 0);
}

#[test]
fn should_leave_another_failed_family_out_of_an_mcp_family_topology() {
    // Arrange
    let (runtime, _notice) = family_two_failed();

    // Act
    let topology = mcp_topology_value(&runtime, Some(1));

    // Assert
    assert_eq!(topology["diagnostics"]["hotspots"], serde_json::json!([]));
}

/// The domains that the diagnostics of a topology have entries for.
fn hotspot_domains(topology: &serde_json::Value) -> Vec<&str> {
    topology["diagnostics"]["hotspots"]
        .as_array()
        .expect("entries")
        .iter()
        .filter_map(|entry| entry["domain"].as_str())
        .collect()
}

/// [`family_two_busy`] with a dropped notification as well, which the broker
/// counts for all families together. The whole broker shows both.
fn broker_showing_what_family_one_must_not() -> (Runtime, NoticeDomain) {
    let (runtime, notice) = family_two_busy();
    *runtime.pressure_history.lock() = PressureHistory::starting_at(Instant::now());
    crate::observability::metrics().counter_add(
        crate::domains::notice::metrics::METRIC_DELIVERY_DROPS_TOTAL,
        1,
    );
    let broker = mcp_topology_value(&runtime, None);
    let domains = hotspot_domains(&broker);
    assert!(domains.contains(&"rpc"), "{domains:?}");
    assert!(domains.contains(&"notice"), "{domains:?}");
    (runtime, notice)
}

#[test]
fn should_leave_another_family_hotspot_out_of_a_family_topology() {
    // Arrange
    let (runtime, _notice) = broker_showing_what_family_one_must_not();

    // Act
    let topology = build_family_topology(&runtime, 1);

    // Assert
    assert_eq!(topology.diagnostics.hotspots.len(), 0);
}

#[test]
fn should_leave_another_family_hotspot_out_of_an_mcp_family_topology() {
    // Arrange
    let (runtime, _notice) = broker_showing_what_family_one_must_not();

    // Act
    let topology = mcp_topology_value(&runtime, Some(1));

    // Assert
    assert_eq!(hotspot_domains(&topology), Vec::<&str>::new());
}

#[test]
fn should_report_a_failed_family_in_its_own_topology() {
    // Arrange
    let (runtime, _notice) = family_two_failed();

    // Act
    let topology = build_family_topology(&runtime, 2);

    // Assert
    let top = topology.diagnostics.top_bottleneck.expect("top entry");
    assert_eq!(
        (top.domain.as_str(), top.family, top.snapshot.severity),
        ("notice", Some(2), DiagnosticSeverity::Critical)
    );
}

#[test]
fn should_report_a_family_hotspot_in_its_own_topology() {
    // Arrange
    let (runtime, _notice) = family_two_busy();

    // Act
    let topology = build_family_topology(&runtime, 2);

    // Assert
    let top = topology.diagnostics.top_bottleneck.expect("top entry");
    assert_eq!((top.domain.as_str(), top.family), ("rpc", Some(2)));
}
