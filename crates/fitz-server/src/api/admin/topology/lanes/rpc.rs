use crate::api::admin::list::{RpcPendingRequest, RpcWorker};
use crate::api::admin::stats;
use crate::api::admin::topology::helpers::{
    add_broker_domain_flow, count_u64, count_usize, counter, domain_node_id, saturating_usize,
    scope_for_route, scope_with_family, scoped_resource, scoped_state, session_node_id,
    top_resources, topology_connection, topology_lane, topology_state,
};
use crate::api::admin::topology::types::{
    TopologyConnectionBuilder, TopologyConnectionKind, TopologyLane, TopologyScopedResource,
    TopologyState,
};
use crate::api::admin::troubleshooting::PressureTotals;
use std::collections::BTreeMap;

pub(in crate::api::admin::topology) fn rpc_lane(
    stats: &stats::RpcStats,
    recent: &PressureTotals,
    workers: &[RpcWorker],
    pending: &[RpcPendingRequest],
    include_route_family: bool,
    connections: &mut TopologyConnectionBuilder,
) -> TopologyLane {
    // The failure total is left out: a caller without permission or with broken
    // requests raises it, and that says nothing about the broker or its workers.
    let pressure = stats.requests_pending
        + saturating_usize(recent.rpc_request_timeouts)
        + saturating_usize(recent.rpc_backpressure_rejects)
        + saturating_usize(recent.lanes.rpc_calls_without_worker)
        + saturating_usize(recent.lanes.rpc_lost_worker_calls)
        + saturating_usize(recent.lanes.rpc_failed_families)
        + saturating_usize(recent.rpc_responses_missing_pending);
    let activity = stats.operations_per_second > 0.0 || stats.workers_registered > 0;
    let lane_state = topology_state(&stats.diagnostics, pressure > 0, activity);
    let counters = vec![
        count_usize("workers", "Workers", stats.workers_registered),
        count_usize("pending", "Pending", stats.requests_pending),
        count_u64("timeouts", "Timeouts", stats.request_timeouts_total),
        count_u64(
            "backpressure",
            "Backpressure",
            stats.backpressure_rejects_total,
        ),
        counter(
            "slowest_worker_average_latency_ms",
            "Slowest worker avg latency",
            stats.slowest_worker_average_latency_ms,
        ),
    ];

    add_broker_domain_flow(
        connections,
        "rpc",
        &lane_state,
        stats.operations_per_second,
        counters.clone(),
    );

    for worker in workers {
        connections.push(topology_connection(
            (
                format!("rpc-worker:{}:{}", worker.session_id, worker.route),
                session_node_id(&worker.session_id),
                domain_node_id("rpc"),
            ),
            TopologyConnectionKind::RpcWorker,
            worker.route.clone(),
            TopologyState::Flowing,
            scope_with_family(
                scope_for_route(&worker.route, Some(worker.session_id.clone())),
                include_route_family.then_some(worker.route_family),
            ),
            vec![
                count_u64("requests_handled", "Handled", worker.requests_handled),
                counter(
                    "average_latency_ms",
                    "Avg latency",
                    worker.average_latency_ms,
                ),
            ],
        ));
    }

    for request in pending {
        let target = request.worker_session_id.as_deref().map_or_else(
            || format!("rpc-pending:{}", request.correlation_id),
            session_node_id,
        );
        let request_state = if request.worker_session_id.is_some() {
            TopologyState::Flowing
        } else {
            TopologyState::Pressure
        };

        connections.push(topology_connection(
            (
                format!("rpc-pending:{}", request.correlation_id),
                domain_node_id("rpc"),
                target,
            ),
            TopologyConnectionKind::RpcPendingAssignment,
            request.route.clone(),
            request_state,
            scope_with_family(
                scope_for_route(&request.route, request.worker_session_id.clone()),
                include_route_family.then_some(request.route_family),
            ),
            vec![count_u64("age_seconds", "Age", request.age_seconds)],
        ));
    }

    topology_lane(
        ("rpc", "RPC"),
        lane_state,
        stats.operations_per_second,
        &stats.diagnostics,
        counters,
        (stats.workers_registered, 0),
        top_rpc_resources(workers, pending, include_route_family),
    )
}

fn top_rpc_resources(
    workers: &[RpcWorker],
    pending: &[RpcPendingRequest],
    include_route_family: bool,
) -> Vec<TopologyScopedResource> {
    #[derive(Default)]
    struct Rollup {
        family: Option<u64>,
        route: String,
        workers: usize,
        pending: usize,
        handled: u64,
        slowest_latency_ms: f64,
        oldest_pending_age_seconds: u64,
    }

    let mut rollups: BTreeMap<(Option<u64>, String), Rollup> = BTreeMap::new();
    for worker in workers {
        let family = include_route_family.then_some(worker.route_family);
        let rollup = rollups.entry((family, worker.route.clone())).or_default();
        rollup.family = family;
        rollup.route.clone_from(&worker.route);
        rollup.workers += 1;
        rollup.handled += worker.requests_handled;
        rollup.slowest_latency_ms = rollup.slowest_latency_ms.max(worker.average_latency_ms);
    }

    for request in pending {
        let family = include_route_family.then_some(request.route_family);
        let rollup = rollups.entry((family, request.route.clone())).or_default();
        rollup.family = family;
        rollup.route.clone_from(&request.route);
        rollup.pending += 1;
        rollup.oldest_pending_age_seconds =
            rollup.oldest_pending_age_seconds.max(request.age_seconds);
    }

    let resources = rollups
        .into_values()
        .map(|rollup| {
            let counters = vec![
                count_usize("workers", "Workers", rollup.workers),
                count_usize("pending", "Pending", rollup.pending),
                count_u64("handled", "Handled", rollup.handled),
                counter(
                    "slowest_latency_ms",
                    "Slowest latency",
                    rollup.slowest_latency_ms,
                ),
                count_u64(
                    "oldest_pending_age_seconds",
                    "Oldest pending age",
                    rollup.oldest_pending_age_seconds,
                ),
            ];
            let state = scoped_state(
                rollup.pending > 0 && rollup.workers == 0,
                rollup.pending > 0,
                rollup.workers > 0 || rollup.handled > 0,
            );

            scoped_resource(
                "rpc",
                rollup.route.clone(),
                state,
                scope_with_family(scope_for_route(&rollup.route, None), rollup.family),
                counters,
            )
        })
        .collect::<Vec<_>>();

    top_resources(resources)
}
