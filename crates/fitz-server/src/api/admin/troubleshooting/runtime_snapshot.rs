use std::cmp::Ordering;
use std::collections::BTreeMap;

use super::model::DiagnosticSnapshotInput;
use super::{
    analyze_kv, analyze_lease, analyze_notice, analyze_queue, analyze_rpc, analyze_schedule,
    analyze_stream, score_u64, DiagnosisLabel, DiagnosticHotspot, DiagnosticSeverity,
    DiagnosticSnapshot, DiagnosticTrend, DomainAnalysis, GlobalTroubleshootingDiagnostics,
    IncidentStatus, IncidentSummary, RuntimeDiagnostics, ScoredHotspot,
};
use crate::api::admin::troubleshooting::analysis_kv_stream_notice::notice_drop_hotspot;
use crate::api::admin::troubleshooting::analysis_lease_schedule::{
    pending_schedule_claims, unmatched_claims_hotspot,
};
use crate::api::admin::troubleshooting::recent_pressure::PressureTotals;
use crate::api::admin::troubleshooting::{failed_family_diagnostics, LISTED_FAMILIES};
use crate::api::admin::troubleshooting::{rfc3339, TroubleshootingSnapshot};
use crate::boot::Runtime;
use crate::runtime::DomainKind;
use chrono::{DateTime, Utc};
use std::time::Instant;

pub fn build_troubleshooting_snapshot(runtime: &Runtime) -> TroubleshootingSnapshot {
    build_runtime_diagnostics(runtime)
}

pub fn build_runtime_diagnostics(runtime: &Runtime) -> RuntimeDiagnostics {
    let snapshot =
        runtime.refreshed_admin_snapshot(None, crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT);
    let mut diagnostics = build_runtime_diagnostics_with_schedule(
        runtime,
        &snapshot,
        ScheduleDiagnosticCounters::from_runtime(runtime),
    );
    if snapshot.truncated {
        diagnostics.global.incident_summary =
            bounded_incident_summary(diagnostics.global.incident_summary);
    }
    diagnostics
}

pub(crate) fn build_bounded_runtime_diagnostics(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
) -> RuntimeDiagnostics {
    // The bounded path never asks actors for an unbounded live-count scan, so
    // it knows no claims. Schedule failures are published counts.
    let mut diagnostics = build_runtime_diagnostics_with_schedule(
        runtime,
        snapshot,
        ScheduleDiagnosticCounters::default(),
    );
    diagnostics.global.incident_summary =
        bounded_incident_summary(diagnostics.global.incident_summary);
    diagnostics
}

fn bounded_incident_summary(mut summary: IncidentSummary) -> IncidentSummary {
    if summary.status == IncidentStatus::Healthy {
        summary.status = IncidentStatus::Unknown;
        summary.title = "Health is unknown from bounded cached evidence".into();
        summary.confidence = summary.confidence.min(0.5);
        summary.explanation = "No elevated pressure was established from the bounded cached projection rows and fixed broker counters. Source publication age and unobserved Schedule runtime pressure are unknown; this evidence cannot prove health or ongoing domain progress.".into();
    }
    summary
}

#[derive(Clone, Copy, Default)]
struct ScheduleDiagnosticCounters {
    pending_fire_claims: usize,
    overdue_normalizations: u64,
    /// Whether this read adds its sample to the pressure history, which the
    /// bounded path leaves to the others.
    records_pressure: bool,
}

impl ScheduleDiagnosticCounters {
    fn from_runtime(runtime: &Runtime) -> Self {
        Self {
            pending_fire_claims: runtime.schedule_pending_fire_claims(),
            overdue_normalizations: runtime.schedule_overdue_normalizations(),
            records_pressure: true,
        }
    }
}

fn build_runtime_diagnostics_with_schedule(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    schedule_counters: ScheduleDiagnosticCounters,
) -> RuntimeDiagnostics {
    let now = Utc::now();
    let (totals, recent) = if schedule_counters.records_pressure {
        runtime.observe_pressure(Instant::now())
    } else {
        runtime.bounded_pressure(Instant::now())
    };
    let mut analyses =
        collect_runtime_domain_analyses(runtime, snapshot, &schedule_counters, &recent, now);
    note_totals(&mut analyses.rpc, totals.rpc_notes());
    note_totals(&mut analyses.notice, totals.notice_notes());
    note_totals(&mut analyses.schedule, totals.schedule_notes());
    let mut all_hotspots = collect_runtime_hotspots(&analyses, &recent);
    all_hotspots.sort_by(compare_scored_hotspots);
    all_hotspots.truncate(5);
    all_hotspots.splice(0..0, failed_family_hotspots(runtime, None));

    let top_bottleneck = all_hotspots
        .first()
        .map(|candidate| candidate.hotspot.clone());
    let last_significant_transition_at =
        last_significant_runtime_transition(&all_hotspots, &analyses);
    let incident_summary = summarize_incident(top_bottleneck.as_ref());

    RuntimeDiagnostics {
        global: GlobalTroubleshootingDiagnostics {
            incident_summary,
            top_bottleneck,
            last_significant_transition_at: last_significant_transition_at.map(rfc3339),
            hotspots: all_hotspots
                .into_iter()
                .map(|candidate| candidate.hotspot)
                .collect(),
        },
        kv: analyses.kv.diagnostics,
        stream: analyses.stream.diagnostics,
        notice: analyses.notice.diagnostics,
        queue: analyses.queue.diagnostics,
        rpc: analyses.rpc.diagnostics,
        lease: analyses.lease.diagnostics,
        schedule: analyses.schedule.diagnostics,
    }
}

fn with_notice_drops(analysis: DomainAnalysis, recent_drops: u64) -> DomainAnalysis {
    let Some(drops) = notice_drop_hotspot(recent_drops) else {
        return analysis;
    };
    let mut hotspots = analysis.hotspots;
    hotspots.push(drops);
    DomainAnalysis::from_hotspots(hotspots)
}

pub(super) fn with_unmatched_claims(
    analysis: DomainAnalysis,
    count: usize,
    family: Option<u64>,
    claims_read: bool,
) -> DomainAnalysis {
    let Some(unmatched) = unmatched_claims_hotspot(count, family, claims_read) else {
        return analysis;
    };
    let mut hotspots = analysis.hotspots;
    hotspots.push(unmatched);
    DomainAnalysis::from_hotspots(hotspots)
}

/// One entry for each failed family of each domain that a view of `family`, or
/// of all families, covers. Callers put them before every other entry and drop
/// none of them.
pub(super) fn failed_family_hotspots(runtime: &Runtime, family: Option<u64>) -> Vec<ScoredHotspot> {
    let domains = [
        (DomainKind::Kv, "kv", "KV"),
        (DomainKind::Queue, "queue", "Queue"),
        (DomainKind::Stream, "stream", "Stream"),
        (DomainKind::Notice, "notice", "Notice"),
        (DomainKind::Rpc, "rpc", "RPC"),
        (DomainKind::Lease, "lease", "Lease"),
        (DomainKind::Schedule, "schedule", "Schedule"),
    ];
    let mut failed: FailedFamilies = BTreeMap::new();
    for (kind, domain, name) in domains {
        for family in runtime.failed_families(kind, family) {
            failed.entry(family).or_default().push((domain, name));
        }
    }
    failed_family_entries(failed)
}

/// The domains, as identifier and name, that each failed family has failed in.
pub(super) type FailedFamilies = BTreeMap<u64, Vec<(&'static str, &'static str)>>;

/// One entry for each failed family, up to the number that is listed.
pub(super) fn failed_family_entries(failed: FailedFamilies) -> Vec<ScoredHotspot> {
    let unlisted = failed.len().saturating_sub(LISTED_FAMILIES);
    let mut entries: Vec<_> = failed
        .into_iter()
        .take(LISTED_FAMILIES)
        .map(|(family, domains)| failed_family_hotspot(&domains, family))
        .collect();
    if let (true, Some(first)) = (unlisted > 0, entries.first_mut()) {
        first.hotspot.snapshot.explanation_hints.push(format!(
            "{unlisted} more route families have failed and are not listed"
        ));
    }
    entries
}

/// An entry of several domains belongs to the broker as a whole.
pub(super) fn failed_family_hotspot(domains: &[(&str, &str)], family: u64) -> ScoredHotspot {
    let names: Vec<_> = domains.iter().map(|(_, name)| *name).collect();
    let mut snapshot = failed_family_diagnostics(&names.join(", "), &[family]);
    let domain = if let [(domain, _)] = domains {
        *domain
    } else {
        snapshot.explanation_hints = vec![format!(
            "route family {family} has failed in {} and serves no requests there until the broker restarts",
            names.join(", ")
        )];
        "broker"
    };
    ScoredHotspot {
        score: f64::MAX,
        hotspot: DiagnosticHotspot {
            domain: domain.to_string(),
            realm: None,
            area: None,
            resource: None,
            operation: None,
            family: Some(family),
            backlog: None,
            inflight: None,
            ready: None,
            delayed: None,
            dead_letters: None,
            workers: None,
            subscriptions: None,
            owner_session: None,
            worker_session: None,
            snapshot,
        },
        last_changed_at: None,
    }
}

/// Totals since start are information only: they never set a label or severity.
fn note_totals(analysis: &mut DomainAnalysis, notes: Vec<String>) {
    analysis
        .diagnostics
        .snapshot
        .explanation_hints
        .extend(notes);
}

pub(crate) fn compare_scored_hotspots(left: &ScoredHotspot, right: &ScoredHotspot) -> Ordering {
    right
        .score
        .partial_cmp(&left.score)
        .unwrap_or(Ordering::Equal)
        .then_with(|| left.hotspot.path().cmp(&right.hotspot.path()))
        .then_with(|| left.hotspot.family.cmp(&right.hotspot.family))
}

pub(crate) fn broker_router_hotspot(
    router_backpressure_total: u64,
    router_high_lane_backpressure_total: u64,
) -> Option<ScoredHotspot> {
    if router_backpressure_total == 0 && router_high_lane_backpressure_total == 0 {
        return None;
    }

    let likely_bottleneck = if router_high_lane_backpressure_total > 0 {
        "router control-plane saturation".to_string()
    } else {
        "router saturation".to_string()
    };
    let severity = if router_high_lane_backpressure_total > 0 {
        DiagnosticSeverity::High
    } else {
        DiagnosticSeverity::Medium
    };
    let mut hints = Vec::new();
    if router_backpressure_total > 0 {
        hints.push(format!(
            "{router_backpressure_total} router mailbox saturation event(s)"
        ));
    }
    if router_high_lane_backpressure_total > 0 {
        hints.push(format!(
            "{router_high_lane_backpressure_total} router high-lane saturation event(s)"
        ));
    }

    let snapshot = DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: DiagnosisLabel::Throughput,
        trend: DiagnosticTrend::Growing,
        severity,
        likely_bottleneck: Some(likely_bottleneck.clone()),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: 0,
        waiter_count: 0,
        explanation_hints: hints,
    });

    Some(ScoredHotspot {
        score: score_u64(router_backpressure_total) * 3.0
            + score_u64(router_high_lane_backpressure_total) * 12.0,
        hotspot: DiagnosticHotspot {
            domain: "broker".to_string(),
            realm: None,
            area: None,
            resource: None,
            operation: None,
            family: None,
            backlog: None,
            inflight: None,
            ready: None,
            delayed: None,
            dead_letters: None,
            workers: None,
            subscriptions: None,
            owner_session: None,
            worker_session: None,
            snapshot,
        },
        last_changed_at: None,
    })
}

struct RuntimeDomainSnapshot {
    kv: DomainAnalysis,
    stream: DomainAnalysis,
    notice: DomainAnalysis,
    queue: DomainAnalysis,
    rpc: DomainAnalysis,
    lease: DomainAnalysis,
    schedule: DomainAnalysis,
}

fn collect_runtime_domain_analyses(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    schedule_counters: &ScheduleDiagnosticCounters,
    recent: &PressureTotals,
    now: DateTime<Utc>,
) -> RuntimeDomainSnapshot {
    let claims = if schedule_counters.pending_fire_claims > 0 {
        pending_schedule_claims(
            runtime,
            snapshot
                .schedules
                .iter()
                .map(|schedule| schedule.route_family),
        )
    } else {
        Vec::new()
    };
    RuntimeDomainSnapshot {
        kv: analyze_kv(&snapshot.kv_transactions, now),
        stream: analyze_stream(
            &snapshot.streams,
            runtime.stream_request_latency_buckets(),
            now,
        ),
        notice: with_notice_drops(
            analyze_notice(&snapshot.notice_subscriptions, &snapshot.notice_routes, now),
            recent.notice_delivery_drops,
        ),
        queue: analyze_queue(
            &snapshot.queues,
            &snapshot.queue_inflight,
            &snapshot.queue_dead_letters,
            runtime.queue_dead_letter_transitions_total(),
            runtime.queue_complete_rejected_total(),
            now,
        ),
        rpc: analyze_rpc(
            &snapshot.rpc_workers,
            &snapshot.rpc_pending,
            recent.rpc_request_timeouts,
            recent.rpc_backpressure_rejects,
            recent.rpc_duplicate_correlation_rejects,
            recent.rpc_wrong_worker_rejects,
            runtime.rpc_responses_dropped_closed_caller_total(),
            recent.rpc_responses_missing_pending,
            now,
        ),
        lease: analyze_lease(&snapshot.leases, now),
        schedule: with_unmatched_claims(
            analyze_schedule(
                &snapshot.schedules,
                &claims,
                recent.schedule_latency,
                recent.schedule_notify_failures,
                recent.schedule_ack_failures,
                schedule_counters.overdue_normalizations,
                now,
            ),
            schedule_counters
                .pending_fire_claims
                .saturating_sub(claims.len()),
            None,
            true,
        ),
    }
}

fn collect_runtime_hotspots(
    analyses: &RuntimeDomainSnapshot,
    recent: &PressureTotals,
) -> Vec<ScoredHotspot> {
    let mut all_hotspots = Vec::new();
    all_hotspots.extend(analyses.kv.hotspots.iter().cloned());
    all_hotspots.extend(analyses.stream.hotspots.iter().cloned());
    all_hotspots.extend(analyses.notice.hotspots.iter().cloned());
    all_hotspots.extend(analyses.queue.hotspots.iter().cloned());
    all_hotspots.extend(analyses.rpc.hotspots.iter().cloned());
    all_hotspots.extend(analyses.lease.hotspots.iter().cloned());
    all_hotspots.extend(analyses.schedule.hotspots.iter().cloned());

    if let Some(router_hotspot) = broker_router_hotspot(
        recent.router_backpressure,
        recent.router_high_lane_backpressure,
    ) {
        all_hotspots.push(router_hotspot);
    }

    all_hotspots
}

fn last_significant_runtime_transition(
    all_hotspots: &[ScoredHotspot],
    analyses: &RuntimeDomainSnapshot,
) -> Option<DateTime<Utc>> {
    all_hotspots
        .iter()
        .filter_map(|candidate| candidate.last_changed_at)
        .max()
        .or_else(|| {
            [
                analyses.kv.last_changed_at,
                analyses.stream.last_changed_at,
                analyses.notice.last_changed_at,
                analyses.queue.last_changed_at,
                analyses.rpc.last_changed_at,
                analyses.lease.last_changed_at,
                analyses.schedule.last_changed_at,
            ]
            .into_iter()
            .flatten()
            .max()
        })
}

pub(crate) fn summarize_incident(top_bottleneck: Option<&DiagnosticHotspot>) -> IncidentSummary {
    let Some(top) = top_bottleneck else {
        return IncidentSummary {
            status: IncidentStatus::Healthy,
            title: "Broker is healthy".to_string(),
            likely_bottleneck: None,
            severity: DiagnosticSeverity::Informational,
            confidence: 1.0,
            explanation:
                "No domain is currently showing elevated backlog, contention, or failure pressure."
                    .to_string(),
            recommended_next_query: None,
            suggested_next_queries: Vec::new(),
        };
    };

    let label = top.snapshot.diagnosis_label();
    let status = match top.snapshot.severity {
        DiagnosticSeverity::High | DiagnosticSeverity::Critical => IncidentStatus::Stalled,
        DiagnosticSeverity::Medium | DiagnosticSeverity::Low => IncidentStatus::Degraded,
        DiagnosticSeverity::Informational => IncidentStatus::Healthy,
    };

    let title = format!(
        "{} hotspot in {}",
        label.display_name(),
        if top.domain == "broker" && top.family.is_none() {
            "broker scope".to_string()
        } else {
            top.path()
                .or_else(|| top.family.map(|family| format!("route family {family}")))
                .unwrap_or_else(|| "unknown scope".to_string())
        }
    );
    let explanation = if top.snapshot.explanation_hints.is_empty() {
        label.explanation_hint().to_string()
    } else {
        top.snapshot.explanation_hints.join("; ")
    };
    let suggested_next_queries = top.suggested_queries();

    IncidentSummary {
        status,
        title,
        likely_bottleneck: top.snapshot.likely_bottleneck.clone(),
        severity: top.snapshot.severity.clone(),
        confidence: top.snapshot.confidence,
        explanation,
        recommended_next_query: suggested_next_queries
            .first()
            .map(|query| query.endpoint.clone()),
        suggested_next_queries,
    }
}

#[cfg(test)]
mod tests;
