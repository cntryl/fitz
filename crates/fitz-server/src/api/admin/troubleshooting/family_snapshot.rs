//! Troubleshooting diagnostics scoped to one route family.
//!
//! Only state that carries its own route family is analyzed. Broker-wide
//! counters (RPC timeouts and rejects, Queue and Schedule failure totals,
//! latency histograms, router saturation) are not attributable to a family,
//! so they are excluded rather than copied into a narrower authorization
//! scope. A family without hotspots is therefore reported as healthy with
//! reduced confidence instead of the full confidence of a broker-wide check.

use super::analysis_lease_schedule::pending_schedule_claims;
use super::runtime_snapshot::{
    compare_scored_hotspots, failed_family_hotspots, summarize_incident, with_unmatched_claims,
};
use super::{
    analyze_kv, analyze_lease, analyze_notice, analyze_queue, analyze_rpc, analyze_schedule,
    analyze_stream, rfc3339, DiagnosticSeverity, DomainAnalysis, GlobalTroubleshootingDiagnostics,
    IncidentStatus, IncidentSummary, RuntimeDiagnostics, ScoredHotspot,
};
use crate::api::admin::list::{ScheduleLatencyBuckets, StreamLatencyBuckets};
use crate::boot::Runtime;
use crate::control::admin::SchedulePendingClaimInfo;
use time::UtcDateTime;

/// Confidence reported when no family-attributable hotspot is found.
///
/// Every state-derived signal was checked, but broker-wide failure counters
/// were not, so the absence of pressure is only partially established.
const FAMILY_HEALTHY_CONFIDENCE: f64 = 0.5;

/// Build troubleshooting diagnostics from state attributable to `family`.
pub(crate) fn build_family_troubleshooting(
    runtime: &Runtime,
    family: u64,
) -> GlobalTroubleshootingDiagnostics {
    let snapshot = runtime.refreshed_admin_snapshot(
        Some(family),
        crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT,
    );
    family_view_diagnostics(runtime, &snapshot, family, true).global
}

/// The global and per-domain diagnostics of `family`, from its own `snapshot`.
///
/// Reading the claims waits for a busy Schedule family. A caller that must not
/// wait passes `read_claims` as false, and they are counted as unmatched.
pub(crate) fn family_view_diagnostics(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    family: u64,
    read_claims: bool,
) -> RuntimeDiagnostics {
    let claims = if read_claims && snapshot.pending_fire_claims > 0 {
        pending_schedule_claims(runtime, [family])
    } else {
        Vec::new()
    };
    let failed = failed_family_hotspots(runtime, Some(family));
    let mut view = build_from_evidence(snapshot, &claims, read_claims, Some(family), failed);
    let diagnostics = &mut view.global;
    if snapshot.truncated && diagnostics.top_bottleneck.is_none() {
        diagnostics.incident_summary.status = IncidentStatus::Unknown;
        diagnostics.incident_summary.title =
            "Health is unknown from bounded family evidence".into();
        diagnostics.incident_summary.confidence = diagnostics
            .incident_summary
            .confidence
            .min(FAMILY_HEALTHY_CONFIDENCE);
        diagnostics.incident_summary.explanation = "No pressure was visible in the bounded cached projection rows. Additional rows were omitted, so this result cannot establish full family health.".into();
    }
    view
}

pub(crate) fn build_projection_troubleshooting(
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
) -> GlobalTroubleshootingDiagnostics {
    build_from_evidence(snapshot, &[], false, None, Vec::new()).global
}

fn build_from_evidence(
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    claims: &[SchedulePendingClaimInfo],
    claims_read: bool,
    family: Option<u64>,
    failed: Vec<ScoredHotspot>,
) -> RuntimeDiagnostics {
    let analyses = collect_projection_domain_analyses(snapshot, claims, claims_read, family);
    let mut hotspots = analyses
        .iter()
        .flat_map(|analysis| analysis.hotspots.iter().cloned())
        .collect::<Vec<_>>();
    hotspots.sort_by(compare_scored_hotspots);
    hotspots.truncate(5);
    hotspots.splice(0..0, failed);

    let top_bottleneck = hotspots.first().map(|candidate| candidate.hotspot.clone());
    let last_significant_transition_at = hotspots
        .iter()
        .filter_map(|candidate| candidate.last_changed_at)
        .max()
        .or_else(|| {
            analyses
                .iter()
                .filter_map(|analysis| analysis.last_changed_at)
                .max()
        });
    let incident_summary = match top_bottleneck.as_ref() {
        Some(top) => summarize_incident(Some(top)),
        None => family_healthy_summary(),
    };

    let global = GlobalTroubleshootingDiagnostics {
        incident_summary,
        top_bottleneck,
        last_significant_transition_at: last_significant_transition_at.map(rfc3339),
        hotspots: hotspots
            .into_iter()
            .map(|candidate| candidate.hotspot)
            .collect(),
    };
    let [kv, stream, notice, queue, rpc, lease, schedule] =
        analyses.map(|analysis| analysis.diagnostics);
    RuntimeDiagnostics {
        global,
        kv,
        stream,
        notice,
        queue,
        rpc,
        lease,
        schedule,
    }
}

fn family_healthy_summary() -> IncidentSummary {
    IncidentSummary {
        status: IncidentStatus::Healthy,
        title: "No family-attributable pressure detected".to_string(),
        likely_bottleneck: None,
        severity: DiagnosticSeverity::Informational,
        confidence: FAMILY_HEALTHY_CONFIDENCE,
        explanation: "No backlog, contention, or failure pressure is visible in state attributable to this route family. Broker-wide failure counters, latency histograms, and router saturation are not attributable to a family and were not evaluated.".to_string(),
        recommended_next_query: None,
        suggested_next_queries: Vec::new(),
    }
}

fn collect_projection_domain_analyses(
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    claims: &[SchedulePendingClaimInfo],
    claims_read: bool,
    family: Option<u64>,
) -> [DomainAnalysis; 7] {
    let now = UtcDateTime::now();
    let kv_transactions = &snapshot.kv_transactions;
    let streams = &snapshot.streams;
    let notice_subscriptions = &snapshot.notice_subscriptions;
    let notice_routes = &snapshot.notice_routes;
    let queues = &snapshot.queues;
    let queue_inflight = &snapshot.queue_inflight;
    let queue_dead_letters = &snapshot.queue_dead_letters;
    let rpc_workers = &snapshot.rpc_workers;
    let rpc_pending = &snapshot.rpc_pending;
    let leases = &snapshot.leases;
    let schedules = &snapshot.schedules;
    let unmatched_claims = snapshot.pending_fire_claims.saturating_sub(claims.len());
    [
        analyze_kv(kv_transactions, now),
        analyze_stream(streams, StreamLatencyBuckets::default(), now),
        analyze_notice(notice_subscriptions, notice_routes, now),
        analyze_queue(queues, queue_inflight, queue_dead_letters, now),
        analyze_rpc(rpc_workers, rpc_pending, 0, 0, 0, 0, 0, 0, now),
        analyze_lease(leases, now),
        with_unmatched_claims(
            analyze_schedule(
                schedules,
                claims,
                ScheduleLatencyBuckets::default(),
                0,
                0,
                0,
                now,
            ),
            unmatched_claims,
            family,
            claims_read,
        ),
    ]
}
