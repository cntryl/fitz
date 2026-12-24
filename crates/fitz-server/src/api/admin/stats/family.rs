//! What a view of one route family measures, and what it names as unknown.

use super::{DomainStats, GlobalStats};
use crate::api::admin::troubleshooting;
use crate::api::http::Response;
use crate::boot::Runtime;
use crate::control::admin::read_model::CutPage;
use crate::runtime::DomainKind;
use serde::Serialize;

/// One domain's stats of a route family.
#[derive(Serialize)]
struct FamilyDomainStats<T> {
    #[serde(flatten)]
    stats: T,
    /// As [`GlobalStats::unavailable_fields`], relative to this object.
    unavailable_fields: Vec<String>,
}

/// Values that a view of one family cannot measure: the broker counts them for
/// all families together.
const FAMILY_UNMEASURED: &[(&str, &[&str])] = &[
    (
        "/broker",
        &[
            "uptime_seconds",
            "messages_per_second",
            "router_backpressure_total",
            "router_high_lane_backpressure_total",
        ],
    ),
    (
        "/domains/kv",
        &[
            "commits_failed_total",
            "invalid_transaction_rejects_total",
            "operations_per_second",
        ],
    ),
    (
        "/domains/stream",
        &[
            "requests_total",
            "success_total",
            "failure_total",
            "append_sessions_started_total",
            "append_sessions_ended_total",
            "append_conflicts_total",
            "notify_drops_total",
            "request_latency_buckets",
            "operations_per_second",
        ],
    ),
    (
        "/domains/notice",
        &[
            "requests_total",
            "success_total",
            "failure_total",
            "delivery_drops_total",
            "unsubscribes_total",
            "wildcard_limit_rejects_total",
            "publishes_per_second",
        ],
    ),
    (
        "/domains/queue",
        &[
            "requests_total",
            "success_total",
            "failure_total",
            "enqueues_total",
            "reserves_total",
            "completes_total",
            "releases_total",
            "extends_total",
            "notify_drops_total",
            "redeliveries_total",
            "dead_letter_transitions_total",
            "complete_rejected_total",
            "operations_per_second",
        ],
    ),
    (
        "/domains/rpc",
        &[
            "requests_total",
            "success_total",
            "failure_total",
            "cancelled_total",
            "request_timeouts_total",
            "backpressure_rejects_total",
            "duplicate_correlation_rejects_total",
            "wrong_worker_rejects_total",
            "responses_dropped_closed_caller_total",
            "responses_missing_pending_total",
            "invalid_sequence_responses_total",
            "invalid_sequence_errors_forwarded_total",
            "invalid_sequence_errors_dropped_total",
            "operations_per_second",
        ],
    ),
    (
        "/domains/lease",
        &[
            "requests_total",
            "success_total",
            "failure_total",
            "acquire_timeouts_total",
            "forced_releases_total",
            "invalid_token_rejects_total",
            "ownership_churn_total",
            "operations_per_second",
        ],
    ),
    (
        "/domains/schedule",
        &[
            "request_latency_buckets",
            "create_persistence_failures_total",
            "upsert_persistence_failures_total",
            "cancel_persistence_failures_total",
        ],
    ),
];

/// Values that nobody knows any more once the family has failed. Its counters
/// are not among them: they keep what they had reached.
pub(super) const FAILED_FAMILY_UNKNOWN: &[(DomainKind, &str, &[&str])] = &[
    (DomainKind::Kv, "/domains/kv", &["transactions_active"]),
    (
        DomainKind::Stream,
        "/domains/stream",
        &[
            "streams_active",
            "append_sessions_active",
            "events_total",
            "watermark_lag_buckets",
            "subscriptions_active",
        ],
    ),
    (
        DomainKind::Notice,
        "/domains/notice",
        &[
            "subscriptions_active",
            "routes_active",
            "max_route_subscribers",
        ],
    ),
    (
        DomainKind::Queue,
        "/domains/queue",
        &[
            "messages_ready",
            "messages_delayed",
            "messages_pending",
            "messages_dead_lettered",
            "inflight_active",
            "oldest_message_age_seconds",
            "oldest_backlog_age_seconds",
            "backlog_age_buckets",
            "delay_age_buckets",
        ],
    ),
    (
        DomainKind::Rpc,
        "/domains/rpc",
        &[
            "workers_registered",
            "requests_pending",
            "oldest_pending_request_age_seconds",
            "pending_routes_active",
            "slowest_worker_average_latency_ms",
            "worker_latency_buckets",
        ],
    ),
    (
        DomainKind::Lease,
        "/domains/lease",
        &["leases_active", "waiter_depth", "oldest_lease_age_seconds"],
    ),
    (
        DomainKind::Schedule,
        "/domains/schedule",
        &[
            "schedules_active",
            "executions_per_minute",
            "subscriptions_active",
            "pending_fire_claims",
            "pending_ack_retries",
            "oldest_pending_claim_age_seconds",
        ],
    ),
];

fn unmeasured_family_fields() -> Vec<String> {
    FAMILY_UNMEASURED
        .iter()
        .flat_map(|(object, fields)| fields.iter().map(move |field| format!("{object}/{field}")))
        .collect()
}

/// The Queue statistics that a family publishes, so that no page of rows is
/// needed for them.
const PUBLISHED_QUEUE_COUNTS: [&str; 5] = [
    "/domains/queue/messages_ready",
    "/domains/queue/messages_delayed",
    "/domains/queue/messages_pending",
    "/domains/queue/messages_dead_lettered",
    "/domains/queue/inflight_active",
];

/// The statistics that are computed from one page of rows. The Queue oldest
/// ages are among them: what is published covers only queues that are not
/// loaded.
pub(super) fn page_values(page: CutPage) -> &'static [&'static str] {
    match page {
        CutPage::KvTransactions => &["/domains/kv/transactions_active"],
        CutPage::Streams => &[
            "/domains/stream/streams_active",
            "/domains/stream/append_sessions_active",
        ],
        CutPage::NoticeSubscriptions => &["/domains/notice/subscriptions_active"],
        CutPage::NoticeRoutes => &[
            "/domains/notice/routes_active",
            "/domains/notice/max_route_subscribers",
        ],
        CutPage::Queues => &[
            "/domains/queue/messages_ready",
            "/domains/queue/messages_delayed",
            "/domains/queue/messages_pending",
            "/domains/queue/messages_dead_lettered",
            "/domains/queue/inflight_active",
            "/domains/queue/backlog_age_buckets",
            "/domains/queue/delay_age_buckets",
            "/domains/queue/oldest_message_age_seconds",
            "/domains/queue/oldest_backlog_age_seconds",
        ],
        CutPage::RpcWorkers => &[
            "/domains/rpc/workers_registered",
            "/domains/rpc/slowest_worker_average_latency_ms",
            "/domains/rpc/worker_latency_buckets",
        ],
        CutPage::RpcPending => &[
            "/domains/rpc/requests_pending",
            "/domains/rpc/oldest_pending_request_age_seconds",
            "/domains/rpc/pending_routes_active",
        ],
        CutPage::Leases => &["/domains/lease/leases_active"],
        CutPage::Schedules => &["/domains/schedule/schedules_active"],
    }
}

/// Fill in what the family itself, or its own rows, can tell.
pub(super) fn measure_family_values(
    runtime: &Runtime,
    family: u64,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    stats: &mut GlobalStats,
) {
    let domains = &mut stats.domains;
    let latency = troubleshooting::summarize_rpc_worker_latency(snapshot.rpc_workers.iter());
    domains.rpc.slowest_worker_average_latency_ms = latency.slowest_worker_average_latency_ms;
    domains.rpc.worker_latency_buckets = latency.worker_latency_buckets;

    let model = runtime.admin_read_model();
    // The snapshot holds one page of the sessions, which is not their number.
    let sessions = model.session_count(family);
    stats.broker.connections = sessions;
    stats.broker.sessions = sessions;
    domains.lease.waiter_depth = model.lease.lease_family_waiter_count(family);
    domains.lease.oldest_lease_age_seconds = model
        .lease
        .oldest_family_lease_age(family)
        .map_or(0, |age| age.as_secs());

    let queue = &mut domains.queue;
    let mut unpublished = Vec::new();
    let published = runtime.queue_family_counts(family);
    if let Some(counts) = published {
        queue.messages_ready = counts.ready;
        queue.messages_delayed = counts.delayed;
        queue.messages_pending = counts.pending;
        queue.messages_dead_lettered = counts.dead_letters;
        queue.inflight_active = counts.inflight;
        queue.oldest_message_age_seconds = counts.oldest_stored_ready_age_seconds;
        queue.oldest_backlog_age_seconds = counts.oldest_stored_waiting_age_seconds;
    } else {
        unpublished.extend([
            "/domains/queue/oldest_message_age_seconds",
            "/domains/queue/oldest_backlog_age_seconds",
        ]);
    }
    for row in &snapshot.queues {
        queue.oldest_message_age_seconds = queue
            .oldest_message_age_seconds
            .max(row.oldest_message_age_seconds);
        queue.oldest_backlog_age_seconds = queue
            .oldest_backlog_age_seconds
            .max(row.oldest_backlog_age_seconds);
        queue.backlog_age_buckets.merge(row.backlog_age_buckets);
        queue.delay_age_buckets.merge(row.delay_age_buckets);
    }

    if let Some(subscriptions) = runtime.stream_family_subscription_count(family) {
        domains.stream.subscriptions_active = subscriptions;
    } else {
        unpublished.push("/domains/stream/subscriptions_active");
    }
    // The projection holds a bounded sample of resources. These come from the
    // same per-family observations as the metrics endpoint.
    if let Some(observed) =
        runtime.stream_durable_metrics_snapshot(crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT)
    {
        domains.stream.events_total = observed.family_events_total(family);
        domains.stream.watermark_lag_buckets = observed.family_watermark_lag_buckets(family);
    }

    let schedule = &mut domains.schedule;
    if let Some(counts) = runtime.schedule_family_counts(family) {
        schedule.subscriptions_active = counts.subscriptions;
        schedule.executions_per_minute = counts.executions_per_minute;
        schedule.pending_ack_retries = counts.pending_ack_retries;
        schedule.notify_failures_total = counts.notify_failures;
        schedule.ack_failures_total = counts.ack_failures;
        schedule.overdue_normalizations_total = counts.overdue_normalizations;
        if let Some(age) = counts.oldest_pending_claim_age_seconds {
            schedule.oldest_pending_claim_age_seconds = age;
        } else {
            unpublished.push("/domains/schedule/oldest_pending_claim_age_seconds");
        }
    } else {
        unpublished.extend([
            "/domains/schedule/subscriptions_active",
            "/domains/schedule/executions_per_minute",
            "/domains/schedule/pending_ack_retries",
            "/domains/schedule/oldest_pending_claim_age_seconds",
            "/domains/schedule/notify_failures_total",
            "/domains/schedule/ack_failures_total",
            "/domains/schedule/overdue_normalizations_total",
        ]);
    }

    for page in &snapshot.cut_pages {
        unpublished.extend_from_slice(page_values(*page));
    }
    if published.is_some() {
        unpublished.retain(|value| !PUBLISHED_QUEUE_COUNTS.contains(value));
    }

    stats.unavailable_fields = unmeasured_family_fields();
    stats
        .unavailable_fields
        .extend(unpublished.into_iter().map(str::to_string));
    list_failed_family_values(runtime, Some(family), &mut stats.unavailable_fields);
}

/// Add the values that nobody knows because a family that a view of `family`,
/// or of all families, covers has failed.
pub(super) fn list_failed_family_values(
    runtime: &Runtime,
    family: Option<u64>,
    unavailable: &mut Vec<String>,
) {
    for (kind, object, fields) in FAILED_FAMILY_UNKNOWN {
        if runtime.failed_families(*kind, family).is_empty() {
            continue;
        }
        for field in *fields {
            let pointer = format!("{object}/{field}");
            if !unavailable.contains(&pointer) {
                unavailable.push(pointer);
            }
        }
    }
}

/// Answer with one domain of a family's stats, saying which values of it were
/// not measured.
pub(super) fn family_domain_response<T: Serialize>(
    stats: T,
    domain: &str,
    unmeasured: &[String],
) -> Response {
    let prefix = format!("/domains/{domain}");
    crate::api::admin::json_response(FamilyDomainStats {
        stats,
        unavailable_fields: unmeasured
            .iter()
            .filter_map(|pointer| pointer.strip_prefix(&prefix))
            .filter(|field| field.starts_with('/'))
            .map(str::to_string)
            .collect(),
    })
}

/// The counts leave out a failed family, so each diagnosis must name it.
pub(super) fn report_failed_families(
    runtime: &Runtime,
    family: Option<u64>,
    domains: &mut DomainStats,
) {
    let reported = [
        (DomainKind::Kv, "KV", &mut domains.kv.diagnostics),
        (
            DomainKind::Stream,
            "Stream",
            &mut domains.stream.diagnostics,
        ),
        (
            DomainKind::Notice,
            "Notice",
            &mut domains.notice.diagnostics,
        ),
        (DomainKind::Queue, "Queue", &mut domains.queue.diagnostics),
        (DomainKind::Rpc, "RPC", &mut domains.rpc.diagnostics),
        (DomainKind::Lease, "Lease", &mut domains.lease.diagnostics),
        (
            DomainKind::Schedule,
            "Schedule",
            &mut domains.schedule.diagnostics,
        ),
    ];
    for (kind, name, diagnostics) in reported {
        let failed = runtime.failed_families(kind, family);
        if !failed.is_empty() {
            diagnostics.snapshot = troubleshooting::failed_family_diagnostics(name, &failed);
        }
    }
    if family.is_none() {
        report_families_without_counts(runtime, &mut domains.schedule.diagnostics);
    }
}

/// Broker totals leave out a family until it has published its counts. Only a
/// Schedule family can take that long, while it loads what it stores.
fn report_families_without_counts(
    runtime: &Runtime,
    diagnostics: &mut troubleshooting::DomainDiagnostics,
) {
    let missing = runtime.schedule_families_without_counts();
    note_unpublished_families(&mut diagnostics.snapshot, &missing);
}

/// Name the unpublished families without hiding what else the domain reports.
pub(super) fn note_unpublished_families(
    snapshot: &mut troubleshooting::DiagnosticSnapshot,
    missing: &[u64],
) {
    if missing.is_empty() {
        return;
    }
    // The diagnosis stays. No label means "loading", and an unknown one would
    // be read as healthy.
    let loading = "a route family is still loading";
    snapshot.likely_bottleneck = Some(match snapshot.likely_bottleneck.take() {
        Some(bottleneck) => format!("{bottleneck}; {loading}"),
        None => loading.to_string(),
    });
    snapshot.explanation_hints.push(
        "A Schedule route family is still loading, so the Schedule totals are incomplete"
            .to_string(),
    );
    let listed = troubleshooting::LISTED_FAMILIES;
    snapshot
        .explanation_hints
        .extend(missing.iter().take(listed).map(|family| {
            format!(
                "Schedule route family {family} has not published its counts; totals leave it out"
            )
        }));
    if missing.len() > listed {
        snapshot.explanation_hints.push(format!(
            "{} more Schedule route families have not published their counts",
            missing.len() - listed
        ));
    }
}
