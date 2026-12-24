use super::{kv_lane, lease_lane, notice_lane, rpc_lane, schedule_lane};
use crate::api::admin::stats;
use crate::api::admin::topology::types::{TopologyConnectionBuilder, TopologyState};
use crate::api::admin::troubleshooting::{LaneTotals, PressureTotals};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::runtime::Router;
use std::sync::Arc;

fn idle_stats() -> stats::DomainStats {
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new());
    let snapshot = runtime.admin_read_model().bounded_snapshot(None, 8);
    stats::build_snapshot_stats(&snapshot).domains
}

#[test]
fn should_not_mark_kv_topology_pressure_given_no_errors() {
    // Arrange
    let stats = stats::KvStats {
        transactions_active: 0,
        commits_failed_total: 0,
        invalid_transaction_rejects_total: 0,
        operations_per_second: 0.0,
        diagnostics: crate::api::admin::troubleshooting::DomainDiagnostics {
            snapshot: crate::api::admin::troubleshooting::kv_resource_diagnostics(0),
        },
    };
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = kv_lane(&stats, &PressureTotals::default(), &[], &mut connections);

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

#[test]
fn should_keep_a_lane_quiet_for_a_failure_before_the_recent_window() {
    // Arrange
    let mut stats = idle_stats().kv;
    stats.commits_failed_total = 1;
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = kv_lane(&stats, &PressureTotals::default(), &[], &mut connections);

    // Assert
    assert!(matches!(lane.state, TopologyState::Quiet));
}

#[test]
fn should_mark_a_lane_for_a_recent_failure() {
    // Arrange
    let stats = idle_stats().kv;
    let recent = PressureTotals {
        lanes: LaneTotals {
            kv_commit_failures: 1,
            ..LaneTotals::default()
        },
        ..PressureTotals::default()
    };
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = kv_lane(&stats, &recent, &[], &mut connections);

    // Assert
    assert!(matches!(lane.state, TopologyState::Pressure));
}

#[test]
fn should_mark_a_lane_for_work_pending_now() {
    // Arrange
    let mut stats = idle_stats().rpc;
    stats.requests_pending = 1;
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = rpc_lane(
        &stats,
        &PressureTotals::default(),
        &[],
        &[],
        false,
        &mut connections,
    );

    // Assert
    assert!(matches!(lane.state, TopologyState::Pressure));
}

#[test]
fn should_mark_an_rpc_lane_for_each_missing_worker_or_family() {
    let causes = [
        LaneTotals {
            rpc_calls_without_worker: 1,
            ..LaneTotals::default()
        },
        LaneTotals {
            rpc_lost_worker_calls: 1,
            ..LaneTotals::default()
        },
        LaneTotals {
            rpc_failed_families: 1,
            ..LaneTotals::default()
        },
    ];
    for lanes in causes {
        // Arrange
        let stats = idle_stats().rpc;
        let recent = PressureTotals {
            lanes,
            ..PressureTotals::default()
        };
        let mut connections = TopologyConnectionBuilder::new(8);

        // Act
        let lane = rpc_lane(&stats, &recent, &[], &[], false, &mut connections);

        // Assert
        assert!(matches!(lane.state, TopologyState::Pressure));
    }
}

#[test]
fn should_not_mark_a_notice_lane_for_unsubscribes() {
    // Arrange
    let mut stats = idle_stats().notice;
    stats.unsubscribes_total = 1;
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = notice_lane(
        &stats,
        &PressureTotals::default(),
        &[],
        false,
        &mut connections,
    );

    // Assert
    assert!(matches!(lane.state, TopologyState::Quiet));
}

#[test]
fn should_mark_a_schedule_lane_for_a_recent_notify_failure() {
    // Arrange
    let stats = idle_stats().schedule;
    let recent = PressureTotals {
        schedule_notify_failures: 1,
        ..PressureTotals::default()
    };
    let mut connections = TopologyConnectionBuilder::new(8);

    // Act
    let lane = schedule_lane(&stats, &recent, &[], &mut connections);

    // Assert
    assert!(matches!(lane.state, TopologyState::Pressure));
}
