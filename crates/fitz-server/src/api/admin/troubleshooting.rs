mod analysis_kv_stream_notice;
mod analysis_lease_schedule;
mod analysis_queue_rpc;
mod comparison;
mod family_snapshot;
mod model;
mod recent_pressure;
mod resource_diagnostics;
mod resource_timeline_model;
mod resource_timelines_core;
mod resource_timelines_domains;
mod runtime_snapshot;
mod suggested_queries;

use crate::api::admin::list::{
    KvTransaction, LeaseInfo, NoticeRouteInfo, NoticeSubscription, QueueAgeBuckets,
    QueueDeadLetter, QueueInflight, QueueInfo, RpcLatencyBuckets, RpcPendingRequest, RpcWorker,
    ScheduleInfo, ScheduleLatencyBuckets, StreamInfo, StreamLatencyBuckets,
};
use crate::api::admin::ResourcePath;
use crate::runtime::routing::route_quad;
use num_traits::ToPrimitive;

pub(crate) use analysis_kv_stream_notice::{analyze_kv, analyze_notice, analyze_stream};
pub(crate) use analysis_lease_schedule::{
    age_seconds_since, analyze_lease, analyze_schedule, is_recent, parse_rfc3339, rfc3339,
    trend_from_pressure,
};
pub(crate) use analysis_queue_rpc::{analyze_queue, analyze_rpc, summarize_rpc_worker_latency};
pub(crate) use comparison::{
    compare_resource_sides, DomainAnalysis, ScoredHotspot, TimelineCandidate,
};
pub use comparison::{
    ResourceComparison, ResourceComparisonMetrics, ResourceComparisonScope, ResourceComparisonSide,
    TroubleshootingSnapshot,
};
pub(crate) use family_snapshot::{
    build_family_troubleshooting, build_projection_troubleshooting, family_view_diagnostics,
};
pub(crate) use model::RECENT_WINDOW_SECS;
pub use model::{
    DiagnosisLabel, DiagnosticHotspot, DiagnosticSeverity, DiagnosticSnapshot, DiagnosticTrend,
    DomainDiagnostics, GlobalTroubleshootingDiagnostics, IncidentStatus, IncidentSummary,
    RuntimeDiagnostics,
};
#[cfg(test)]
pub(crate) use recent_pressure::LaneTotals;
pub(crate) use recent_pressure::{PressureHistory, PressureTotals, PRESSURE_SAMPLE_INTERVAL};
pub(crate) use resource_diagnostics::{
    failed_family_diagnostics, kv_resource_diagnostics, lease_resource_diagnostics,
    notice_family_failure, notice_resource_diagnostics, queue_resource_diagnostics,
    rpc_operation_diagnostics, schedule_resource_diagnostics, stream_resource_diagnostics,
    LISTED_FAMILIES,
};
pub use resource_timeline_model::{ResourceTimeline, ResourceTimelineEvent, ResourceTimelineKind};
pub(crate) use resource_timelines_core::{
    build_resource_timeline, kv_resource_timeline, matches_resource_path, matches_resource_route,
    parse_rpc_operation, timeline_candidate,
};
pub(crate) use resource_timelines_domains::{
    lease_resource_timeline, notice_resource_timeline, queue_resource_timeline,
    rpc_resource_timeline, schedule_resource_timeline, stream_resource_timeline,
};
pub(crate) use runtime_snapshot::build_bounded_runtime_diagnostics;
pub use runtime_snapshot::build_troubleshooting_snapshot;

#[cfg(test)]
pub(crate) use runtime_snapshot::summarize_incident;

#[cfg(test)]
mod failed_family_tests;
#[cfg(test)]
mod family_keys_tests;
#[cfg(test)]
mod latency_tests;
#[cfg(test)]
mod lease_judgement_tests;
#[cfg(test)]
mod notice_judgement_tests;
#[cfg(test)]
mod notice_route_depth_tests;
#[cfg(test)]
mod recent_pressure_tests;
#[cfg(test)]
mod rpc_data_loss_tests;
#[cfg(test)]
mod rpc_judgement_tests;
#[cfg(test)]
mod rpc_list_judgement_tests;
#[cfg(test)]
mod rpc_route_depth_tests;
#[cfg(test)]
mod schedule_claim_tests;
#[cfg(test)]
mod schedule_timeline_tests;
#[cfg(test)]
mod suggested_query_tests;
#[cfg(test)]
mod tests;

/// Fewest requests whose slow share says something. Below this, a single slow
/// one can be a quarter or more of them.
const MIN_REQUESTS_FOR_SLOW_SHARE: usize = 5;

/// Whether the slow requests among `total` requests of a domain are pressure:
/// three of them, or a quarter of enough requests.
pub(crate) fn slow_requests_are_pressure(slow: usize, total: usize, slow_share: f64) -> bool {
    slow >= 3 || (total >= MIN_REQUESTS_FOR_SLOW_SHARE && slow_share >= 0.25)
}

pub(crate) fn score_usize(value: usize) -> f64 {
    value.to_f64().unwrap_or(f64::MAX)
}

pub(crate) fn score_u64(value: u64) -> f64 {
    value.to_f64().unwrap_or(f64::MAX)
}

pub(crate) fn saturating_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

pub(crate) fn healthy_domain_diagnostics() -> DomainDiagnostics {
    DomainDiagnostics::healthy()
}
