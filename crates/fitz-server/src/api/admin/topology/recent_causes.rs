//! The recent increases that lanes are judged by, shown as counters.

use super::helpers::count_u64;
use super::types::TopologyLane;
use crate::api::admin::troubleshooting::PressureTotals;

/// Add a `recent_` counter to each lane for every counter that grew recently.
/// The other counters count from the start of the broker, so they cannot say
/// why a lane is under pressure now.
pub(super) fn add_recent_causes(lanes: &mut [TopologyLane], recent: &PressureTotals) {
    for (domain, key, label, count) in causes(recent) {
        if count == 0 {
            continue;
        }
        for lane in lanes.iter_mut().filter(|lane| lane.id == domain) {
            lane.counters.push(count_u64(
                &format!("recent_{key}"),
                &format!("{label}, last 5 minutes"),
                count,
            ));
        }
    }
}

/// Lane, counter key, label and recent increase.
type Cause = (&'static str, &'static str, &'static str, u64);

fn causes(recent: &PressureTotals) -> [Cause; 20] {
    let own = &recent.lanes;
    [
        ("queue", "failures", "Failures", own.queue_failures),
        (
            "queue",
            "notify_drops",
            "Notify drops",
            own.queue_notify_drops,
        ),
        (
            "queue",
            "complete_rejects",
            "Rejected completions",
            own.queue_complete_rejected,
        ),
        ("rpc", "timeouts", "Timeouts", recent.rpc_request_timeouts),
        (
            "rpc",
            "backpressure",
            "Backpressure",
            recent.rpc_backpressure_rejects,
        ),
        (
            "rpc",
            "calls_without_worker",
            "Calls without a worker",
            own.rpc_calls_without_worker,
        ),
        (
            "rpc",
            "lost_worker_calls",
            "Calls that lost their worker",
            own.rpc_lost_worker_calls,
        ),
        (
            "rpc",
            "failed_families",
            "Failed route families",
            own.rpc_failed_families,
        ),
        (
            "rpc",
            "missing_pending",
            "Responses without a request",
            recent.rpc_responses_missing_pending,
        ),
        ("notice", "drops", "Drops", recent.notice_delivery_drops),
        ("notice", "failures", "Failures", own.notice_failures),
        (
            "notice",
            "wildcard_rejects",
            "Wildcard rejects",
            own.notice_wildcard_rejects,
        ),
        (
            "schedule",
            "notify_failures",
            "Notify failures",
            recent.schedule_notify_failures,
        ),
        (
            "schedule",
            "ack_failures",
            "Ack failures",
            recent.schedule_ack_failures,
        ),
        (
            "schedule",
            "persistence_failures",
            "Persistence failures",
            own.schedule_persistence_failures,
        ),
        ("stream", "failures", "Failures", own.stream_failures),
        (
            "stream",
            "append_conflicts",
            "Append conflicts",
            own.stream_append_conflicts,
        ),
        (
            "stream",
            "notify_drops",
            "Notify drops",
            own.stream_notify_drops,
        ),
        (
            "kv",
            "failed_commits",
            "Failed commits",
            own.kv_commit_failures,
        ),
        (
            "kv",
            "invalid_rejects",
            "Invalid rejects",
            own.kv_invalid_rejects,
        ),
    ]
}
