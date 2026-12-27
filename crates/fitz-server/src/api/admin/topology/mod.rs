//! Messaging topology endpoint.
//!
//! The topology snapshot is descriptive observability only. It composes the
//! existing admin read models into a bounded graph-shaped response for the UI.

mod helpers;
mod lanes;
mod recent_causes;
mod sessions;
mod types;
mod unmeasured;
pub(crate) use types::MessagingTopology;

use crate::api::http::Response;
use crate::boot::Runtime;
use fitz_core::runtime::utc::rfc3339;
use std::time::Instant;
use time::UtcDateTime;
use types::TopologyConnectionBuilder;

const CONNECTION_LIMIT: usize = 250;
const SNAPSHOT_COLLECTION_LIMIT: usize = 512;

fn build_messaging_topology(runtime: &Runtime) -> MessagingTopology {
    let snapshot = runtime.refreshed_admin_snapshot(None, SNAPSHOT_COLLECTION_LIMIT);
    build_snapshot_topology(runtime, &snapshot, None, false, false)
}

pub fn handle_topology(runtime: &Runtime) -> Response {
    super::json_response(build_messaging_topology(runtime))
}

/// Return only topology records attributable to one authorized family.
pub fn handle_family_topology(runtime: &Runtime, family: u64) -> Response {
    super::json_response(build_family_topology(runtime, family))
}

pub(crate) fn mcp_topology_value(runtime: &Runtime, family: Option<u64>) -> serde_json::Value {
    let snapshot = runtime.admin_read_model().bounded_snapshot(family, 128);
    // The MCP budget is shorter than the wait for a busy family.
    let topology = build_snapshot_topology(runtime, &snapshot, family, true, false);
    let mut value = serde_json::to_value(topology).expect("topology DTO serializes");
    value["_meta"] = serde_json::json!({
        "observed_at": rfc3339(UtcDateTime::now()),
        "partial": snapshot.truncated,
        "collection_limit": snapshot.limit_per_collection,
        "unavailable": ["unattributed broker counters and domain latency histories"],
    });
    value
}

fn build_family_topology(runtime: &Runtime, family: u64) -> MessagingTopology {
    let snapshot = family_topology_snapshot(runtime, family);
    build_snapshot_topology(runtime, &snapshot, Some(family), true, true)
}

fn family_topology_snapshot(
    runtime: &Runtime,
    family: u64,
) -> crate::control::admin::read_model::AdminSnapshot {
    runtime.refreshed_admin_snapshot(Some(family), SNAPSHOT_COLLECTION_LIMIT)
}

fn build_snapshot_topology(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    family: Option<u64>,
    include_route_family: bool,
    read_claims: bool,
) -> MessagingTopology {
    let stats = match family {
        Some(family) => {
            super::stats::build_family_view_stats(runtime, snapshot, family, read_claims)
        }
        None => super::stats::build_bounded_global_stats(runtime, snapshot),
    };
    // A total since the start says nothing about now, so the lanes judge what
    // grew recently.
    let recent = match family {
        Some(family) => runtime.recent_family_pressure(Instant::now(), family),
        None => runtime.bounded_pressure(Instant::now()).1,
    };
    let domains = &stats.domains;
    let mut connections = TopologyConnectionBuilder::new(CONNECTION_LIMIT);
    let mut lanes = vec![
        lanes::queue_lane(
            &domains.queue,
            &recent,
            &snapshot.queues,
            &snapshot.queue_inflight,
            &mut connections,
        ),
        lanes::rpc_lane(
            &domains.rpc,
            &recent,
            &snapshot.rpc_workers,
            &snapshot.rpc_pending,
            include_route_family,
            &mut connections,
        ),
        lanes::notice_lane(
            &domains.notice,
            &recent,
            &snapshot.notice_subscriptions,
            include_route_family,
            &mut connections,
        ),
        lanes::schedule_lane(
            &domains.schedule,
            &recent,
            &snapshot.schedules,
            &mut connections,
        ),
        lanes::stream_lane(
            &domains.stream,
            &recent,
            &snapshot.streams,
            &mut connections,
        ),
        lanes::lease_lane(&domains.lease, &snapshot.leases, &mut connections),
        lanes::kv_lane(
            &domains.kv,
            &recent,
            &snapshot.kv_transactions,
            &mut connections,
        ),
    ];
    recent_causes::add_recent_causes(&mut lanes, &recent);
    let mut connections = connections.finish();
    if let Some(family) = family {
        // Synthetic broker/domain edges have no family; retained facts were selected before collection.
        connections
            .items
            .retain(|item| item.scope.route_family == Some(family));
        if !connections.truncated {
            connections.total = connections.items.len();
        }
    }
    connections.truncated |= snapshot.truncated;
    let sessions = if family.is_none() {
        let (sessions, truncated) = runtime.list_sessions_bounded(SNAPSHOT_COLLECTION_LIMIT);
        connections.truncated |= truncated;
        sessions
    } else {
        snapshot.sessions.clone()
    };
    let unavailable_fields = unmeasured::topology_pointers(&stats.unavailable_fields, &lanes);
    MessagingTopology {
        unavailable_fields,
        generated_at: rfc3339(UtcDateTime::now()),
        broker: stats.broker,
        diagnostics: stats.diagnostics,
        session_groups: sessions::session_groups(sessions),
        lanes,
        connections,
    }
}

#[cfg(test)]
mod family_diagnostics_tests;
#[cfg(test)]
mod family_totals_tests;
#[cfg(test)]
mod tests;
