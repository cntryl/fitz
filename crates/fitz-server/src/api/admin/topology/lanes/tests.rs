use super::{kv_lane, lease_lane};
use crate::api::admin::stats;
use crate::api::admin::topology::types::{TopologyConnectionBuilder, TopologyState};

#[test]
fn should_not_mark_kv_topology_pressure_given_no_errors() {
    // Arrange
    let stats = stats::KvStats {
        transactions_active: 0,
        keys_total: 0,
        commits_failed_total: 0,
        invalid_transaction_rejects_total: 0,
        operations_per_second: 0.0,
        diagnostics: crate::api::admin::troubleshooting::DomainDiagnostics {
            snapshot: crate::api::admin::troubleshooting::kv_resource_diagnostics(0),
        },
    };
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = kv_lane(&stats, &[], &mut connections);

    // Assert
    assert!(matches!(lane.state, TopologyState::Quiet));
    assert!(lane
        .counters
        .iter()
        .all(|counter| counter.key != "rollbacks"));
}

#[test]
fn should_mark_lease_topology_pressure_only_while_acquires_are_waiting() {
    // Arrange
    let stats = |waiter_depth| stats::LeaseStats {
        leases_active: 1,
        waiter_depth,
        oldest_lease_age_seconds: 0,
        requests_total: 9,
        success_total: 1,
        failure_total: 4,
        acquire_timeouts_total: 4,
        forced_releases_total: 0,
        invalid_token_rejects_total: 0,
        ownership_churn_total: 0,
        operations_per_second: 0.0,
        diagnostics: crate::api::admin::troubleshooting::DomainDiagnostics {
            snapshot: crate::api::admin::troubleshooting::kv_resource_diagnostics(0),
        },
    };
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let after_past_timeouts = lease_lane(&stats(0), &[], &mut connections);
    let while_waiting = lease_lane(&stats(1), &[], &mut connections);

    // Assert
    assert!(matches!(after_past_timeouts.state, TopologyState::Flowing));
    assert!(matches!(while_waiting.state, TopologyState::Pressure));
}
