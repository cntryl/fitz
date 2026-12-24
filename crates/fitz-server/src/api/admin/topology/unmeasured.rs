//! Where the values that a family view cannot measure appear in a topology.

use super::types::TopologyLane;

/// A lane value: its counter key, or `activity`, `consumers` or `observers`,
/// and the domain statistic that it comes from.
type LaneValue = (&'static str, &'static str);

fn lane_values(domain: &str) -> &'static [LaneValue] {
    match domain {
        "queue" => &[
            ("activity", "operations_per_second"),
            ("consumers", "inflight_active"),
            ("ready", "messages_ready"),
            ("delayed", "messages_delayed"),
            ("pending", "messages_pending"),
            ("inflight", "inflight_active"),
            ("dead_letters", "messages_dead_lettered"),
            ("oldest_backlog_age_seconds", "oldest_backlog_age_seconds"),
        ],
        "rpc" => &[
            ("activity", "operations_per_second"),
            ("consumers", "workers_registered"),
            ("workers", "workers_registered"),
            ("pending", "requests_pending"),
            ("timeouts", "request_timeouts_total"),
            ("backpressure", "backpressure_rejects_total"),
            (
                "slowest_worker_average_latency_ms",
                "slowest_worker_average_latency_ms",
            ),
        ],
        "notice" => &[
            ("activity", "publishes_per_second"),
            ("observers", "subscriptions_active"),
            ("subscriptions", "subscriptions_active"),
            ("routes", "routes_active"),
            ("max_route_subscribers", "max_route_subscribers"),
            ("delivery_drops", "delivery_drops_total"),
            ("wildcard_rejects", "wildcard_limit_rejects_total"),
        ],
        "schedule" => &[
            ("activity", "executions_per_minute"),
            ("observers", "subscriptions_active"),
            ("schedules", "schedules_active"),
            ("subscriptions", "subscriptions_active"),
            ("pending_claims", "pending_fire_claims"),
            ("pending_ack_retries", "pending_ack_retries"),
            ("notify_failures", "notify_failures_total"),
            ("ack_failures", "ack_failures_total"),
        ],
        "stream" => &[
            ("activity", "operations_per_second"),
            ("consumers", "append_sessions_active"),
            ("observers", "subscriptions_active"),
            ("streams", "streams_active"),
            ("events", "events_total"),
            ("append_sessions", "append_sessions_active"),
            ("subscriptions", "subscriptions_active"),
            ("append_conflicts", "append_conflicts_total"),
            ("notify_drops", "notify_drops_total"),
        ],
        "lease" => &[
            ("activity", "operations_per_second"),
            ("consumers", "leases_active"),
            ("observers", "waiter_depth"),
            ("leases", "leases_active"),
            ("waiters", "waiter_depth"),
            ("timeouts", "acquire_timeouts_total"),
            ("forced_releases", "forced_releases_total"),
            ("oldest_lease_age_seconds", "oldest_lease_age_seconds"),
        ],
        "kv" => &[
            ("activity", "operations_per_second"),
            ("consumers", "transactions_active"),
            ("transactions", "transactions_active"),
            ("failed_commits", "commits_failed_total"),
            ("invalid_rejects", "invalid_transaction_rejects_total"),
        ],
        _ => &[],
    }
}

/// Translate the unmeasured values of the statistics into pointers into the
/// topology that shows them. Statistics that it does not show are left out.
pub(super) fn topology_pointers(statistics: &[String], lanes: &[TopologyLane]) -> Vec<String> {
    let unmeasured = |pointer: &str| statistics.iter().any(|item| item == pointer);
    let mut pointers: Vec<_> = statistics
        .iter()
        .filter(|pointer| pointer.starts_with("/broker/"))
        .cloned()
        .collect();
    for (lane_index, lane) in lanes.iter().enumerate() {
        for (value, statistic) in lane_values(&lane.id) {
            if !unmeasured(&format!("/domains/{}/{statistic}", lane.id)) {
                continue;
            }
            let lane_pointer = format!("/lanes/{lane_index}");
            match *value {
                "activity" => pointers.push(format!("{lane_pointer}/activity_per_second")),
                "consumers" | "observers" => pointers.push(format!("{lane_pointer}/{value}")),
                key => pointers.extend(
                    lane.counters
                        .iter()
                        .position(|counter| counter.key == key)
                        .map(|index| format!("{lane_pointer}/counters/{index}/value")),
                ),
            }
        }
    }
    pointers
}
