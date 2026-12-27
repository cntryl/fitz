use super::model::DiagnosticSnapshotInput;
use super::{
    is_recent, parse_rfc3339, rfc3339, DiagnosisLabel, DiagnosticSeverity, DiagnosticSnapshot,
    DiagnosticTrend, QueueAgeBuckets,
};
use crate::boot::Runtime;
use time::UtcDateTime;

/// Read-only transactions block nobody, so the caller must leave them out.
pub(crate) fn kv_resource_diagnostics(read_write_transactions: usize) -> DiagnosticSnapshot {
    if read_write_transactions == 0 {
        return DiagnosticSnapshot::healthy();
    }

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: DiagnosisLabel::Contention,
        trend: if read_write_transactions > 1 {
            DiagnosticTrend::Growing
        } else {
            DiagnosticTrend::Steady
        },
        severity: DiagnosticSeverity::Medium,
        likely_bottleneck: Some("transaction coordination".to_string()),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: usize_to_u64(read_write_transactions),
        waiter_count: read_write_transactions,
        explanation_hints: vec![format!("{read_write_transactions} open transaction(s)")],
    })
}

pub(crate) fn queue_resource_diagnostics(
    messages_ready: usize,
    messages_delayed: usize,
    messages_inflight: usize,
    messages_dead_lettered: usize,
    oldest_backlog_age_seconds: u64,
    delay_age_buckets: QueueAgeBuckets,
) -> DiagnosticSnapshot {
    // No worker can take a delayed message yet, so it is no sign of trouble.
    let backlog = messages_ready;
    let has_dead_letters = messages_dead_lettered > 0;
    let has_backlog = backlog > 0;
    let has_inflight = messages_inflight > 0;

    let (label, trend, severity, bottleneck) = if has_dead_letters {
        (
            DiagnosisLabel::DeadLetterPressure,
            DiagnosticTrend::Stalled,
            DiagnosticSeverity::High,
            Some("dead-letter pressure".to_string()),
        )
    } else if has_backlog && !has_inflight {
        (
            DiagnosisLabel::WorkerStarvation,
            if oldest_backlog_age_seconds >= 30 {
                DiagnosticTrend::Growing
            } else {
                DiagnosticTrend::Steady
            },
            DiagnosticSeverity::High,
            Some("worker starvation".to_string()),
        )
    } else if has_backlog && oldest_backlog_age_seconds >= 30 {
        (
            DiagnosisLabel::BacklogGrowth,
            DiagnosticTrend::Growing,
            DiagnosticSeverity::Medium,
            Some("backlog growth".to_string()),
        )
    } else if has_inflight {
        (
            DiagnosisLabel::Throughput,
            DiagnosticTrend::Steady,
            DiagnosticSeverity::Low,
            Some("queue throughput".to_string()),
        )
    } else {
        (
            DiagnosisLabel::Healthy,
            DiagnosticTrend::Steady,
            DiagnosticSeverity::Informational,
            None,
        )
    };

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: label,
        trend,
        severity,
        likely_bottleneck: bottleneck,
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: if oldest_backlog_age_seconds > 0 {
            Some(oldest_backlog_age_seconds)
        } else {
            None
        },
        recent_transition_count: 0,
        failure_count: usize_to_u64(messages_dead_lettered),
        contention_count: usize_to_u64(backlog),
        waiter_count: backlog,
        explanation_hints: {
            let mut hints = Vec::new();
            if has_backlog {
                hints.push(format!("{backlog} message(s) waiting"));
            }
            if messages_delayed > 0 {
                hints.push(format!("{messages_delayed} delayed message(s)"));
            }
            if messages_dead_lettered > 0 {
                hints.push(format!("{messages_dead_lettered} dead-lettered message(s)"));
            }
            if delay_age_buckets.over_15m > 0 {
                hints.push(format!(
                    "{} delayed message(s) are 15m+ old",
                    delay_age_buckets.over_15m
                ));
            }
            if oldest_backlog_age_seconds > 0 {
                hints.push(format!(
                    "oldest backlog message is {oldest_backlog_age_seconds}s old"
                ));
            }
            hints
        },
    })
}

pub(crate) fn stream_resource_diagnostics(
    offset: u64,
    watermark: u64,
    sessions_active: usize,
) -> DiagnosticSnapshot {
    let lag = offset.saturating_sub(watermark);
    if lag == 0 && sessions_active == 0 {
        return DiagnosticSnapshot::healthy();
    }

    let (label, trend, severity, bottleneck) = if lag > 0 {
        (
            DiagnosisLabel::Throughput,
            DiagnosticTrend::Stalled,
            DiagnosticSeverity::Medium,
            Some("append lag".to_string()),
        )
    } else {
        (
            DiagnosisLabel::Throughput,
            DiagnosticTrend::Steady,
            DiagnosticSeverity::Low,
            Some("append throughput".to_string()),
        )
    };

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: label,
        trend,
        severity,
        likely_bottleneck: bottleneck,
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: lag,
        waiter_count: sessions_active,
        explanation_hints: {
            let mut hints = Vec::new();
            if lag > 0 {
                hints.push(format!("stream lag is {lag} event(s)"));
            }
            if sessions_active > 0 {
                hints.push(format!("{sessions_active} live append session(s)"));
            }
            hints
        },
    })
}

pub(crate) fn lease_resource_diagnostics(
    active_leases: usize,
    oldest_lease_age_seconds: Option<u64>,
    renewals_total: usize,
) -> DiagnosticSnapshot {
    if active_leases == 0 {
        return DiagnosticSnapshot::healthy();
    }

    // Renewals alone are not ownership churn: a lease renewed by its
    // existing holder keeps the same owner and fencing token. Multiple
    // concurrently active leases under the same resource grouping is the
    // only contention signal available here.
    let severity = if active_leases > 1 {
        DiagnosticSeverity::Medium
    } else {
        DiagnosticSeverity::Low
    };

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: DiagnosisLabel::Contention,
        trend: if active_leases > 1 {
            DiagnosticTrend::Growing
        } else {
            DiagnosticTrend::Steady
        },
        severity,
        likely_bottleneck: Some("lease ownership".to_string()),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: oldest_lease_age_seconds,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: usize_to_u64(renewals_total),
        waiter_count: active_leases,
        explanation_hints: {
            let mut hints = vec![format!("{active_leases} active lease(s)")];
            if renewals_total > 0 {
                hints.push(format!("{renewals_total} renewals recorded"));
            }
            hints
        },
    })
}

/// What to tell an admin who asks about a Notice family that failed.
pub(crate) fn notice_family_failure(runtime: &Runtime, family: u64) -> Option<String> {
    let failed = runtime
        .admin_read_model()
        .failed_notice_families(Some(family));
    failed.first().copied().map(notice_failure_message)
}

fn notice_failure_message(family: u64) -> String {
    family_failure_message("Notice", family)
}

/// The bottleneck of a diagnosis that covers a failed family.
pub(super) const FAILED_FAMILY_BOTTLENECK: &str = "failed route family";

fn family_failure_message(domain: &str, family: u64) -> String {
    format!("{domain} family {family} has failed and serves no requests until the broker restarts")
}

/// Failed or loading families beyond this many are counted, not listed, so
/// that an answer stays within the size an MCP client is given.
pub(crate) const LISTED_FAMILIES: usize = 10;

/// The diagnosis of a domain view that covers the failed families.
pub(crate) fn failed_family_diagnostics(
    domain: &str,
    failed_families: &[u64],
) -> DiagnosticSnapshot {
    let mut hints: Vec<_> = failed_families
        .iter()
        .take(LISTED_FAMILIES)
        .map(|family| family_failure_message(domain, *family))
        .collect();
    let unlisted = failed_families.len().saturating_sub(LISTED_FAMILIES);
    if unlisted > 0 {
        hints.push(format!("{unlisted} more {domain} families have failed"));
    }
    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: DiagnosisLabel::WorkerStarvation,
        trend: DiagnosticTrend::Stalled,
        severity: DiagnosticSeverity::Critical,
        likely_bottleneck: Some(FAILED_FAMILY_BOTTLENECK.to_string()),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: usize_to_u64(failed_families.len()),
        contention_count: 0,
        waiter_count: 0,
        explanation_hints: hints,
    })
}

/// `subscriptions_active` counts the healthy families, and `failed_families`
/// are the failed ones that the same view covers.
pub(crate) fn notice_resource_diagnostics(
    subscriptions_active: usize,
    failed_families: &[u64],
) -> DiagnosticSnapshot {
    if !failed_families.is_empty() {
        return failed_family_diagnostics("Notice", failed_families);
    }
    if subscriptions_active == 0 {
        return DiagnosticSnapshot::healthy();
    }

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: DiagnosisLabel::Throughput,
        trend: DiagnosticTrend::Steady,
        // The size of an audience is no sign of trouble.
        severity: DiagnosticSeverity::Low,
        likely_bottleneck: Some("subscription fanout".to_string()),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: 0,
        waiter_count: 0,
        explanation_hints: vec![format!("{subscriptions_active} active subscription(s)")],
    })
}

pub(crate) fn rpc_operation_diagnostics(
    workers_registered: usize,
    requests_pending: usize,
    slowest_worker_average_latency_ms: Option<f64>,
) -> DiagnosticSnapshot {
    if workers_registered == 0 && requests_pending == 0 {
        return DiagnosticSnapshot::healthy();
    }

    let slowest_worker_average_latency_ms = slowest_worker_average_latency_ms.unwrap_or(0.0);
    let (label, trend, severity, bottleneck) = if workers_registered == 0 {
        (
            DiagnosisLabel::WorkerStarvation,
            DiagnosticTrend::Growing,
            DiagnosticSeverity::High,
            Some("worker starvation".to_string()),
        )
    } else if requests_pending > workers_registered && requests_pending >= workers_registered * 2 {
        (
            DiagnosisLabel::BacklogGrowth,
            DiagnosticTrend::Growing,
            DiagnosticSeverity::Medium,
            Some("route backlog".to_string()),
        )
    } else if requests_pending > workers_registered {
        (
            DiagnosisLabel::Contention,
            DiagnosticTrend::Growing,
            DiagnosticSeverity::Medium,
            Some("route contention".to_string()),
        )
    } else if slowest_worker_average_latency_ms >= 100.0 {
        (
            DiagnosisLabel::Throughput,
            DiagnosticTrend::Steady,
            if slowest_worker_average_latency_ms >= 250.0 {
                DiagnosticSeverity::High
            } else {
                DiagnosticSeverity::Medium
            },
            Some("slow worker latency".to_string()),
        )
    } else {
        (
            DiagnosisLabel::Throughput,
            DiagnosticTrend::Steady,
            DiagnosticSeverity::Low,
            Some("route throughput".to_string()),
        )
    };

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: label,
        trend,
        severity,
        likely_bottleneck: bottleneck,
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: usize_to_u64(requests_pending),
        waiter_count: requests_pending,
        explanation_hints: {
            let mut hints = Vec::new();
            if workers_registered > 0 {
                hints.push(format!("{workers_registered} registered worker(s)"));
            }
            if requests_pending > 0 {
                hints.push(format!("{requests_pending} pending request(s)"));
            }
            if slowest_worker_average_latency_ms > 0.0 {
                hints.push(format!(
                    "slowest worker average latency is {slowest_worker_average_latency_ms:.1}ms"
                ));
            }
            hints
        },
    })
}

pub(crate) fn schedule_resource_diagnostics(
    enabled: bool,
    next_run: Option<&str>,
    last_run: Option<&str>,
    executions_total: u64,
) -> DiagnosticSnapshot {
    let now = UtcDateTime::now();
    let next_run_at = next_run.and_then(parse_rfc3339);
    let last_run_at = last_run.and_then(parse_rfc3339);
    let is_overdue = enabled && next_run_at.is_some_and(|next| next <= now);
    let age_seconds = if is_overdue {
        next_run_at.map(|next| duration_to_u64((now - next).whole_seconds()))
    } else {
        last_run_at.map(|last| duration_to_u64((now - last).whole_seconds()))
    };

    if !enabled && next_run_at.is_none() && last_run_at.is_none() {
        return DiagnosticSnapshot::healthy();
    }

    let (label, trend, severity, bottleneck) = if is_overdue {
        (
            DiagnosisLabel::StaleHandoff,
            DiagnosticTrend::Stalled,
            DiagnosticSeverity::High,
            Some("durable handoff".to_string()),
        )
    } else if enabled && executions_total > 0 {
        (
            DiagnosisLabel::Throughput,
            DiagnosticTrend::Steady,
            DiagnosticSeverity::Medium,
            Some("scheduled work".to_string()),
        )
    } else if enabled {
        (
            DiagnosisLabel::Healthy,
            DiagnosticTrend::Steady,
            DiagnosticSeverity::Informational,
            None,
        )
    } else {
        (
            DiagnosisLabel::Healthy,
            DiagnosticTrend::Unknown,
            DiagnosticSeverity::Informational,
            None,
        )
    };

    let mut hints = Vec::new();
    if let Some(next) = next_run_at {
        hints.push(format!("next run at {}", rfc3339(next)));
    }
    if let Some(last) = last_run_at {
        hints.push(format!("last run at {}", rfc3339(last)));
    }
    if executions_total > 0 {
        hints.push(format!("{executions_total} total execution(s)"));
    }
    if is_overdue {
        hints.push("schedule is overdue".to_string());
    }

    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: label,
        trend,
        severity,
        likely_bottleneck: bottleneck,
        last_changed_at: last_run_at.or(next_run_at),
        last_success_at: last_run_at,
        last_failure_at: None,
        age_seconds,
        recent_transition_count: u64::from(last_run_at.is_some_and(|last| is_recent(last, now))),
        failure_count: 0,
        contention_count: u64::from(is_overdue),
        waiter_count: usize::from(u8::from(is_overdue)),
        explanation_hints: hints,
    })
}

fn duration_to_u64(seconds: i64) -> u64 {
    u64::try_from(seconds).unwrap_or(0)
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
