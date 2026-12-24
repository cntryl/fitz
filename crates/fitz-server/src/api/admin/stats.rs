//! Domain statistics endpoints
//!
//! Routes:
//! - GET /api/v1/stats - Global broker and domain statistics
//! - GET /api/v1/kv/stats - KV domain statistics
//! - GET /api/v1/stream/stats - Stream domain statistics
//! - GET /api/v1/notice/stats - Notice domain statistics
//! - GET /api/v1/queue/stats - Queue domain statistics
//! - GET /api/v1/rpc/stats - RPC domain statistics
//! - GET /api/v1/lease/stats - Lease domain statistics

mod family;
use family::{family_domain_response, measure_family_values, report_failed_families};

use super::troubleshooting;
use crate::api::http::Response;
use crate::boot::Runtime;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct GlobalStats {
    pub broker: BrokerStats,
    pub domains: DomainStats,
    pub diagnostics: troubleshooting::GlobalTroubleshootingDiagnostics,
    /// JSON pointers to values in this answer that were not measured. Their
    /// zeros mean unknown. Empty for broker-wide stats.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable_fields: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BrokerStats {
    pub uptime_seconds: u64,
    pub connections: usize,
    pub sessions: usize,
    pub realms: Vec<String>,
    pub messages_per_second: f64,
    pub router_backpressure_total: u64,
    pub router_high_lane_backpressure_total: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DomainStats {
    pub kv: KvStats,
    pub stream: StreamStats,
    pub notice: NoticeStats,
    pub queue: QueueStats,
    pub rpc: RpcStats,
    pub lease: LeaseStats,
    pub schedule: ScheduleStats,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct KvStats {
    pub transactions_active: usize,
    pub commits_failed_total: u64,
    pub invalid_transaction_rejects_total: u64,
    pub operations_per_second: f64,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct StreamStats {
    pub streams_active: usize,
    pub append_sessions_active: usize,
    pub events_total: usize,
    pub requests_total: u64,
    pub success_total: u64,
    pub failure_total: u64,
    pub append_sessions_started_total: u64,
    pub append_sessions_ended_total: u64,
    pub append_conflicts_total: u64,
    pub notify_drops_total: u64,
    pub watermark_lag_buckets: crate::api::admin::StreamLagBuckets,
    pub request_latency_buckets: crate::api::admin::StreamLatencyBuckets,
    pub operations_per_second: f64,
    pub subscriptions_active: usize,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoticeStats {
    pub subscriptions_active: usize,
    pub routes_active: usize,
    pub max_route_subscribers: usize,
    pub requests_total: u64,
    pub success_total: u64,
    pub failure_total: u64,
    pub delivery_drops_total: u64,
    pub unsubscribes_total: u64,
    pub wildcard_limit_rejects_total: u64,
    pub publishes_per_second: f64,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct QueueStats {
    pub messages_ready: usize,
    pub messages_delayed: usize,
    pub messages_pending: usize,
    pub messages_dead_lettered: usize,
    pub oldest_message_age_seconds: u64,
    pub oldest_backlog_age_seconds: u64,
    pub backlog_age_buckets: crate::api::admin::QueueAgeBuckets,
    pub delay_age_buckets: crate::api::admin::QueueAgeBuckets,
    pub inflight_active: usize,
    pub requests_total: u64,
    pub success_total: u64,
    pub failure_total: u64,
    pub enqueues_total: u64,
    pub reserves_total: u64,
    pub completes_total: u64,
    pub releases_total: u64,
    pub extends_total: u64,
    pub notify_drops_total: u64,
    pub redeliveries_total: u64,
    pub dead_letter_transitions_total: u64,
    pub complete_rejected_total: u64,
    pub operations_per_second: f64,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RpcStats {
    pub workers_registered: usize,
    pub requests_pending: usize,
    pub oldest_pending_request_age_seconds: u64,
    pub pending_routes_active: usize,
    pub slowest_worker_average_latency_ms: f64,
    pub worker_latency_buckets: crate::api::admin::RpcLatencyBuckets,
    pub requests_total: u64,
    pub success_total: u64,
    pub failure_total: u64,
    pub cancelled_total: u64,
    pub request_timeouts_total: u64,
    pub backpressure_rejects_total: u64,
    pub duplicate_correlation_rejects_total: u64,
    pub wrong_worker_rejects_total: u64,
    pub responses_dropped_closed_caller_total: u64,
    pub responses_missing_pending_total: u64,
    pub invalid_sequence_responses_total: u64,
    pub invalid_sequence_errors_forwarded_total: u64,
    pub invalid_sequence_errors_dropped_total: u64,
    pub operations_per_second: f64,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LeaseStats {
    pub leases_active: usize,
    pub waiter_depth: usize,
    pub oldest_lease_age_seconds: u64,
    pub requests_total: u64,
    pub success_total: u64,
    pub failure_total: u64,
    pub acquire_timeouts_total: u64,
    pub forced_releases_total: u64,
    pub invalid_token_rejects_total: u64,
    pub ownership_churn_total: u64,
    pub operations_per_second: f64,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ScheduleStats {
    pub schedules_active: usize,
    pub executions_per_minute: f64,
    pub subscriptions_active: usize,
    pub pending_fire_claims: usize,
    pub pending_ack_retries: usize,
    pub oldest_pending_claim_age_seconds: u64,
    pub request_latency_buckets: crate::api::admin::ScheduleLatencyBuckets,
    pub notify_failures_total: u64,
    pub ack_failures_total: u64,
    pub overdue_normalizations_total: u64,
    pub create_persistence_failures_total: u64,
    pub upsert_persistence_failures_total: u64,
    pub cancel_persistence_failures_total: u64,
    pub diagnostics: troubleshooting::DomainDiagnostics,
}

/// Build the `/api/v1/stats` response body.
pub(crate) fn build_global_stats(runtime: &Runtime) -> GlobalStats {
    let troubleshooting::TroubleshootingSnapshot {
        global,
        kv,
        stream,
        notice,
        queue,
        rpc,
        lease,
        schedule,
    } = troubleshooting::build_troubleshooting_snapshot(runtime);

    let mut stats = GlobalStats {
        broker: build_broker_stats(runtime),
        domains: DomainStats {
            kv: build_kv_stats(runtime, kv),
            stream: build_stream_stats(runtime, stream),
            notice: build_notice_stats(runtime, notice),
            queue: build_queue_stats(runtime, queue),
            rpc: build_rpc_stats(runtime, rpc),
            lease: build_lease_stats(runtime, lease),
            schedule: build_schedule_stats(runtime, schedule),
        },
        diagnostics: global,
        unavailable_fields: Vec::new(),
    };
    report_failed_families(runtime, None, &mut stats.domains);
    stats
}

/// The statistics of a view of one family that has its own `snapshot`, with
/// every value and diagnosis taken from that family. See
/// [`troubleshooting::family_view_diagnostics`] for `read_claims`.
pub(crate) fn build_family_view_stats(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
    family: u64,
    read_claims: bool,
) -> GlobalStats {
    let mut stats = build_snapshot_stats(snapshot);
    measure_family_values(runtime, family, snapshot, &mut stats);
    let own = troubleshooting::family_view_diagnostics(runtime, snapshot, family, read_claims);
    stats.diagnostics = own.global;
    stats.domains.kv.diagnostics = own.kv;
    stats.domains.stream.diagnostics = own.stream;
    stats.domains.notice.diagnostics = own.notice;
    stats.domains.queue.diagnostics = own.queue;
    stats.domains.rpc.diagnostics = own.rpc;
    stats.domains.lease.diagnostics = own.lease;
    stats.domains.schedule.diagnostics = own.schedule;
    report_failed_families(runtime, Some(family), &mut stats.domains);
    stats
}

pub(crate) fn build_bounded_global_stats(
    runtime: &Runtime,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
) -> GlobalStats {
    let troubleshooting::TroubleshootingSnapshot {
        global,
        kv,
        stream,
        notice,
        queue,
        rpc,
        lease,
        schedule,
    } = troubleshooting::build_bounded_runtime_diagnostics(runtime, snapshot);
    let mut stats = build_snapshot_stats(snapshot);
    stats.broker = BrokerStats {
        uptime_seconds: runtime.uptime().as_secs(),
        connections: runtime.connection_count(),
        sessions: runtime.session_count(),
        realms: stats.broker.realms,
        messages_per_second: runtime.messages_per_second(),
        router_backpressure_total: runtime.router_backpressure_total(),
        router_high_lane_backpressure_total: runtime.router_high_lane_backpressure_total(),
    };
    apply_bounded_projection_stats(&mut stats.domains, snapshot);
    apply_fixed_global_metrics(runtime, &mut stats.domains);
    stats.domains.kv.diagnostics = kv;
    stats.domains.stream.diagnostics = stream;
    stats.domains.notice.diagnostics = notice;
    stats.domains.queue.diagnostics = queue;
    stats.domains.rpc.diagnostics = rpc;
    stats.domains.lease.diagnostics = lease;
    stats.domains.schedule.diagnostics = schedule;
    stats.diagnostics = global;
    stats
}

fn apply_bounded_projection_stats(
    domains: &mut DomainStats,
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
) {
    domains.stream.events_total = snapshot.streams.iter().fold(0_usize, |total, stream| {
        total.saturating_add(usize::try_from(stream.committed_event_count).unwrap_or(usize::MAX))
    });
    domains.stream.subscriptions_active = snapshot
        .streams
        .iter()
        .map(|stream| stream.subscriptions_active)
        .sum();
    for queue in &snapshot.queues {
        domains.queue.oldest_message_age_seconds = domains
            .queue
            .oldest_message_age_seconds
            .max(queue.oldest_message_age_seconds);
        domains.queue.oldest_backlog_age_seconds = domains
            .queue
            .oldest_backlog_age_seconds
            .max(queue.oldest_backlog_age_seconds);
        domains
            .queue
            .backlog_age_buckets
            .merge(queue.backlog_age_buckets);
        domains
            .queue
            .delay_age_buckets
            .merge(queue.delay_age_buckets);
    }
    let latency = troubleshooting::summarize_rpc_worker_latency(snapshot.rpc_workers.iter());
    domains.rpc.slowest_worker_average_latency_ms = latency.slowest_worker_average_latency_ms;
    domains.rpc.worker_latency_buckets = latency.worker_latency_buckets;
    domains.lease.oldest_lease_age_seconds = snapshot
        .leases
        .iter()
        .filter_map(|lease| troubleshooting::age_seconds_since(&lease.acquired_at))
        .max()
        .unwrap_or(0);
}

// Every getter here reads a scalar metric or fixed-size histogram. Actor-wide
// queries and projection copies belong to the full REST builders below.
fn apply_fixed_global_metrics(runtime: &Runtime, domains: &mut DomainStats) {
    let kv = &mut domains.kv;
    kv.commits_failed_total = runtime.kv_commits_failed_total();
    kv.invalid_transaction_rejects_total = runtime.kv_invalid_transaction_rejects_total();
    let stream = &mut domains.stream;
    stream.requests_total = runtime.stream_requests_total();
    stream.success_total = runtime.stream_success_total();
    stream.failure_total = runtime.stream_failure_total();
    stream.append_sessions_started_total = runtime.stream_append_sessions_started_total();
    stream.append_sessions_ended_total = runtime.stream_append_sessions_ended_total();
    stream.append_conflicts_total = runtime.stream_append_conflicts_total();
    stream.notify_drops_total = runtime.stream_notify_drops_total();
    stream.request_latency_buckets = runtime.stream_request_latency_buckets();
    stream.operations_per_second = runtime.stream_operations_per_second();
    let notice = &mut domains.notice;
    notice.requests_total = runtime.notice_requests_total();
    notice.success_total = runtime.notice_success_total();
    notice.failure_total = runtime.notice_failure_total();
    notice.delivery_drops_total = runtime.notice_delivery_drops_total();
    notice.unsubscribes_total = runtime.notice_unsubscribes_total();
    notice.wildcard_limit_rejects_total = runtime.notice_wildcard_limit_rejects_total();
    notice.publishes_per_second = runtime.notice_publishes_per_second();
    let queue = &mut domains.queue;
    queue.requests_total = runtime.queue_requests_total();
    queue.success_total = runtime.queue_success_total();
    queue.failure_total = runtime.queue_failure_total();
    queue.enqueues_total = runtime.queue_enqueues_total();
    queue.reserves_total = runtime.queue_reserves_total();
    queue.completes_total = runtime.queue_completes_total();
    queue.releases_total = runtime.queue_releases_total();
    queue.extends_total = runtime.queue_extends_total();
    queue.notify_drops_total = runtime.queue_notify_drops_total();
    queue.redeliveries_total = runtime.queue_redeliveries_total();
    queue.dead_letter_transitions_total = runtime.queue_dead_letter_transitions_total();
    queue.complete_rejected_total = runtime.queue_complete_rejected_total();
    queue.operations_per_second = runtime.queue_operations_per_second();
    let rpc = &mut domains.rpc;
    rpc.requests_total = runtime.rpc_requests_total();
    rpc.success_total = runtime.rpc_success_total();
    rpc.failure_total = runtime.rpc_failure_total();
    rpc.cancelled_total = runtime.rpc_cancelled_total();
    rpc.request_timeouts_total = runtime.rpc_request_timeouts_total();
    rpc.backpressure_rejects_total = runtime.rpc_backpressure_rejects_total();
    rpc.duplicate_correlation_rejects_total = runtime.rpc_duplicate_correlation_rejects_total();
    rpc.wrong_worker_rejects_total = runtime.rpc_wrong_worker_rejects_total();
    rpc.responses_dropped_closed_caller_total = runtime.rpc_responses_dropped_closed_caller_total();
    rpc.responses_missing_pending_total = runtime.rpc_responses_missing_pending_total();
    rpc.invalid_sequence_responses_total = runtime.rpc_invalid_sequence_responses_total();
    rpc.invalid_sequence_errors_forwarded_total =
        runtime.rpc_invalid_sequence_errors_forwarded_total();
    rpc.invalid_sequence_errors_dropped_total = runtime.rpc_invalid_sequence_errors_dropped_total();
    rpc.operations_per_second = runtime.rpc_operations_per_second();
    let lease = &mut domains.lease;
    lease.waiter_depth = runtime.lease_waiter_depth();
    lease.requests_total = runtime.lease_requests_total();
    lease.success_total = runtime.lease_success_total();
    lease.failure_total = runtime.lease_failure_total();
    lease.acquire_timeouts_total = runtime.lease_acquire_timeouts_total();
    lease.forced_releases_total = runtime.lease_forced_releases_total();
    lease.invalid_token_rejects_total = runtime.lease_invalid_token_rejects_total();
    lease.ownership_churn_total = runtime.lease_ownership_churn_total();
    lease.operations_per_second = runtime.lease_operations_per_second();
    let schedule = &mut domains.schedule;
    schedule.request_latency_buckets = runtime.schedule_request_latency_buckets();
    schedule.subscriptions_active = runtime.schedule_subscriptions_active();
    schedule.executions_per_minute = runtime.schedule_executions_per_minute();
    schedule.pending_ack_retries = runtime.schedule_pending_ack_retries();
    schedule.notify_failures_total = runtime.schedule_notify_failures();
    schedule.ack_failures_total = runtime.schedule_ack_failures();
    schedule.create_persistence_failures_total =
        runtime.schedule_create_persistence_failures_total();
    schedule.upsert_persistence_failures_total =
        runtime.schedule_upsert_persistence_failures_total();
    schedule.cancel_persistence_failures_total =
        runtime.schedule_cancel_persistence_failures_total();
}

fn build_broker_stats(runtime: &Runtime) -> BrokerStats {
    BrokerStats {
        uptime_seconds: runtime.uptime().as_secs(),
        connections: runtime.connection_count(),
        sessions: runtime.session_count(),
        realms: runtime.active_realms(),
        messages_per_second: runtime.messages_per_second(),
        router_backpressure_total: runtime.router_backpressure_total(),
        router_high_lane_backpressure_total: runtime.router_high_lane_backpressure_total(),
    }
}

fn build_kv_stats(runtime: &Runtime, diagnostics: troubleshooting::DomainDiagnostics) -> KvStats {
    KvStats {
        transactions_active: runtime.kv_transactions_active(),
        commits_failed_total: runtime.kv_commits_failed_total(),
        invalid_transaction_rejects_total: runtime.kv_invalid_transaction_rejects_total(),
        operations_per_second: runtime.kv_operations_per_second(),
        diagnostics,
    }
}

fn build_stream_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> StreamStats {
    StreamStats {
        streams_active: runtime.stream_active(),
        append_sessions_active: runtime.stream_append_sessions_active(),
        watermark_lag_buckets: runtime.stream_watermark_lag_buckets(),
        request_latency_buckets: runtime.stream_request_latency_buckets(),
        events_total: runtime.stream_events_total(),
        requests_total: runtime.stream_requests_total(),
        success_total: runtime.stream_success_total(),
        failure_total: runtime.stream_failure_total(),
        append_sessions_started_total: runtime.stream_append_sessions_started_total(),
        append_sessions_ended_total: runtime.stream_append_sessions_ended_total(),
        append_conflicts_total: runtime.stream_append_conflicts_total(),
        notify_drops_total: runtime.stream_notify_drops_total(),
        operations_per_second: runtime.stream_operations_per_second(),
        subscriptions_active: runtime.stream_subscriptions_active(),
        diagnostics,
    }
}

fn build_notice_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> NoticeStats {
    NoticeStats {
        subscriptions_active: runtime.notice_subscriptions_active(),
        routes_active: runtime.notice_routes_active(),
        max_route_subscribers: runtime.notice_max_route_subscribers(),
        requests_total: runtime.notice_requests_total(),
        success_total: runtime.notice_success_total(),
        failure_total: runtime.notice_failure_total(),
        delivery_drops_total: runtime.notice_delivery_drops_total(),
        unsubscribes_total: runtime.notice_unsubscribes_total(),
        wildcard_limit_rejects_total: runtime.notice_wildcard_limit_rejects_total(),
        publishes_per_second: runtime.notice_publishes_per_second(),
        diagnostics,
    }
}

fn build_queue_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> QueueStats {
    QueueStats {
        messages_ready: runtime.queue_messages_ready(),
        messages_delayed: runtime.queue_messages_delayed(),
        messages_pending: runtime.queue_messages_pending(),
        messages_dead_lettered: runtime.queue_messages_dead_lettered(),
        oldest_message_age_seconds: runtime.queue_oldest_message_age_seconds(),
        oldest_backlog_age_seconds: runtime.queue_oldest_backlog_age_seconds(),
        backlog_age_buckets: runtime.queue_backlog_age_buckets(),
        delay_age_buckets: runtime.queue_delay_age_buckets(),
        inflight_active: runtime.queue_inflight_active(),
        requests_total: runtime.queue_requests_total(),
        success_total: runtime.queue_success_total(),
        failure_total: runtime.queue_failure_total(),
        enqueues_total: runtime.queue_enqueues_total(),
        reserves_total: runtime.queue_reserves_total(),
        completes_total: runtime.queue_completes_total(),
        releases_total: runtime.queue_releases_total(),
        extends_total: runtime.queue_extends_total(),
        notify_drops_total: runtime.queue_notify_drops_total(),
        redeliveries_total: runtime.queue_redeliveries_total(),
        dead_letter_transitions_total: runtime.queue_dead_letter_transitions_total(),
        complete_rejected_total: runtime.queue_complete_rejected_total(),
        operations_per_second: runtime.queue_operations_per_second(),
        diagnostics,
    }
}

fn build_rpc_stats(runtime: &Runtime, diagnostics: troubleshooting::DomainDiagnostics) -> RpcStats {
    RpcStats {
        workers_registered: runtime.rpc_workers_registered(),
        requests_pending: runtime.rpc_requests_pending(),
        oldest_pending_request_age_seconds: runtime.rpc_oldest_pending_request_age_seconds(),
        pending_routes_active: runtime.rpc_pending_routes_active(),
        slowest_worker_average_latency_ms: runtime.rpc_slowest_worker_average_latency_ms(),
        worker_latency_buckets: runtime.rpc_worker_latency_buckets(),
        requests_total: runtime.rpc_requests_total(),
        success_total: runtime.rpc_success_total(),
        failure_total: runtime.rpc_failure_total(),
        cancelled_total: runtime.rpc_cancelled_total(),
        request_timeouts_total: runtime.rpc_request_timeouts_total(),
        backpressure_rejects_total: runtime.rpc_backpressure_rejects_total(),
        duplicate_correlation_rejects_total: runtime.rpc_duplicate_correlation_rejects_total(),
        wrong_worker_rejects_total: runtime.rpc_wrong_worker_rejects_total(),
        responses_dropped_closed_caller_total: runtime.rpc_responses_dropped_closed_caller_total(),
        responses_missing_pending_total: runtime.rpc_responses_missing_pending_total(),
        invalid_sequence_responses_total: runtime.rpc_invalid_sequence_responses_total(),
        invalid_sequence_errors_forwarded_total: runtime
            .rpc_invalid_sequence_errors_forwarded_total(),
        invalid_sequence_errors_dropped_total: runtime.rpc_invalid_sequence_errors_dropped_total(),
        operations_per_second: runtime.rpc_operations_per_second(),
        diagnostics,
    }
}

fn build_lease_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> LeaseStats {
    LeaseStats {
        leases_active: runtime.lease_active(),
        waiter_depth: runtime.lease_waiter_depth(),
        oldest_lease_age_seconds: runtime.lease_oldest_lease_age_seconds(),
        requests_total: runtime.lease_requests_total(),
        success_total: runtime.lease_success_total(),
        failure_total: runtime.lease_failure_total(),
        acquire_timeouts_total: runtime.lease_acquire_timeouts_total(),
        forced_releases_total: runtime.lease_forced_releases_total(),
        invalid_token_rejects_total: runtime.lease_invalid_token_rejects_total(),
        ownership_churn_total: runtime.lease_ownership_churn_total(),
        operations_per_second: runtime.lease_operations_per_second(),
        diagnostics,
    }
}

fn build_schedule_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> ScheduleStats {
    ScheduleStats {
        schedules_active: runtime.schedule_active(),
        executions_per_minute: runtime.schedule_executions_per_minute(),
        subscriptions_active: runtime.schedule_subscriptions_active(),
        pending_fire_claims: runtime.schedule_pending_fire_claims(),
        pending_ack_retries: runtime.schedule_pending_ack_retries(),
        oldest_pending_claim_age_seconds: runtime.schedule_oldest_pending_claim_age_seconds(),
        request_latency_buckets: runtime.schedule_request_latency_buckets(),
        notify_failures_total: runtime.schedule_notify_failures(),
        ack_failures_total: runtime.schedule_ack_failures(),
        overdue_normalizations_total: runtime.schedule_overdue_normalizations(),
        create_persistence_failures_total: runtime.schedule_create_persistence_failures_total(),
        upsert_persistence_failures_total: runtime.schedule_upsert_persistence_failures_total(),
        cancel_persistence_failures_total: runtime.schedule_cancel_persistence_failures_total(),
        diagnostics,
    }
}

pub(crate) fn build_global_troubleshooting(
    runtime: &Runtime,
) -> troubleshooting::GlobalTroubleshootingDiagnostics {
    let troubleshooting::TroubleshootingSnapshot { global, .. } =
        troubleshooting::build_troubleshooting_snapshot(runtime);

    global
}

/// Handle `/api/v1/stats`.
pub fn handle_global_stats(runtime: &Runtime) -> Response {
    crate::api::admin::json_response(build_global_stats(runtime))
}

/// Build a stats snapshot containing only state attributable to one route
/// family. Broker-wide counters and diagnostics are intentionally omitted
/// rather than copied into a narrower authorization scope.
pub(crate) fn build_family_stats(runtime: &Runtime, family: u64) -> GlobalStats {
    let snapshot = runtime.refreshed_admin_snapshot(
        Some(family),
        crate::api::admin::list::MAX_ADMIN_RECORD_LIMIT,
    );
    let mut stats = build_snapshot_stats(&snapshot);
    report_failed_families(runtime, Some(family), &mut stats.domains);
    measure_family_values(runtime, family, &snapshot, &mut stats);
    stats
}

// This maps the existing seven-domain REST DTO; keeping its zero/unavailable fields
// together makes the family-scoped contract reviewable.
#[allow(clippy::too_many_lines)]
pub(crate) fn build_snapshot_stats(
    snapshot: &crate::control::admin::read_model::AdminSnapshot,
) -> GlobalStats {
    let sessions = &snapshot.sessions;
    let kv_transactions = &snapshot.kv_transactions;
    let streams = &snapshot.streams;
    let notice_subscriptions = &snapshot.notice_subscriptions;
    let notice_routes = &snapshot.notice_routes;
    let queues = &snapshot.queues;
    let rpc_workers = &snapshot.rpc_workers;
    let rpc_pending = &snapshot.rpc_pending;
    let leases = &snapshot.leases;
    let schedules = &snapshot.schedules;
    let pending_fire_claims = snapshot.pending_fire_claims;
    let mut realms = BTreeSet::new();
    realms.extend(kv_transactions.iter().map(|item| item.realm.clone()));
    realms.extend(streams.iter().map(|item| item.realm.clone()));
    realms.extend(notice_subscriptions.iter().map(|item| item.realm.clone()));
    realms.extend(queues.iter().map(|item| item.realm.clone()));
    realms.extend(rpc_workers.iter().map(|item| item.realm.clone()));
    realms.extend(leases.iter().map(|item| item.realm.clone()));
    realms.extend(schedules.iter().map(|item| item.realm.clone()));

    let queue_messages_ready = queues
        .iter()
        .map(|queue| queue.messages_ready)
        .sum::<usize>();
    let queue_messages_delayed = queues
        .iter()
        .map(|queue| queue.messages_delayed)
        .sum::<usize>();
    let queue_messages_inflight = queues
        .iter()
        .map(|queue| queue.messages_inflight)
        .sum::<usize>();
    let queue_messages_dead_lettered = queues
        .iter()
        .map(|queue| queue.messages_dead_lettered)
        .sum::<usize>();
    let queue_messages_pending = queue_messages_ready.saturating_add(queue_messages_delayed);
    let healthy = troubleshooting::healthy_domain_diagnostics();

    GlobalStats {
        broker: BrokerStats {
            uptime_seconds: 0,
            connections: sessions.len(),
            sessions: sessions.len(),
            realms: realms.into_iter().collect(),
            messages_per_second: 0.0,
            router_backpressure_total: 0,
            router_high_lane_backpressure_total: 0,
        },
        domains: DomainStats {
            kv: KvStats {
                transactions_active: kv_transactions.len(),
                commits_failed_total: 0,
                invalid_transaction_rejects_total: 0,
                operations_per_second: 0.0,
                diagnostics: healthy.clone(),
            },
            stream: StreamStats {
                streams_active: streams
                    .iter()
                    .filter(|stream| stream.committed_event_count > 0)
                    .count(),
                append_sessions_active: streams.iter().map(|stream| stream.sessions_active).sum(),
                events_total: 0,
                requests_total: 0,
                success_total: 0,
                failure_total: 0,
                append_sessions_started_total: 0,
                append_sessions_ended_total: 0,
                append_conflicts_total: 0,
                notify_drops_total: 0,
                watermark_lag_buckets: crate::api::admin::StreamLagBuckets::default(),
                request_latency_buckets: crate::api::admin::StreamLatencyBuckets::default(),
                operations_per_second: 0.0,
                subscriptions_active: 0,
                diagnostics: healthy.clone(),
            },
            notice: NoticeStats {
                subscriptions_active: notice_subscriptions.len(),
                routes_active: notice_routes.len(),
                max_route_subscribers: notice_routes
                    .iter()
                    .map(|route| route.subscribers)
                    .max()
                    .unwrap_or(0),
                requests_total: 0,
                success_total: 0,
                failure_total: 0,
                delivery_drops_total: 0,
                unsubscribes_total: 0,
                wildcard_limit_rejects_total: 0,
                publishes_per_second: 0.0,
                diagnostics: healthy.clone(),
            },
            queue: QueueStats {
                messages_ready: queue_messages_ready,
                messages_delayed: queue_messages_delayed,
                messages_pending: queue_messages_pending,
                messages_dead_lettered: queue_messages_dead_lettered,
                oldest_message_age_seconds: 0,
                oldest_backlog_age_seconds: 0,
                backlog_age_buckets: crate::api::admin::QueueAgeBuckets::default(),
                delay_age_buckets: crate::api::admin::QueueAgeBuckets::default(),
                inflight_active: queue_messages_inflight,
                requests_total: 0,
                success_total: 0,
                failure_total: 0,
                enqueues_total: 0,
                reserves_total: 0,
                completes_total: 0,
                releases_total: 0,
                extends_total: 0,
                notify_drops_total: 0,
                redeliveries_total: 0,
                dead_letter_transitions_total: 0,
                complete_rejected_total: 0,
                operations_per_second: 0.0,
                diagnostics: healthy.clone(),
            },
            rpc: RpcStats {
                workers_registered: rpc_workers.len(),
                requests_pending: rpc_pending.len(),
                oldest_pending_request_age_seconds: rpc_pending
                    .iter()
                    .map(|request| request.age_seconds)
                    .max()
                    .unwrap_or(0),
                pending_routes_active: rpc_pending
                    .iter()
                    .map(|request| request.route.as_str())
                    .collect::<BTreeSet<_>>()
                    .len(),
                slowest_worker_average_latency_ms: 0.0,
                worker_latency_buckets: crate::api::admin::RpcLatencyBuckets::default(),
                requests_total: 0,
                success_total: 0,
                failure_total: 0,
                cancelled_total: 0,
                request_timeouts_total: 0,
                backpressure_rejects_total: 0,
                duplicate_correlation_rejects_total: 0,
                wrong_worker_rejects_total: 0,
                responses_dropped_closed_caller_total: 0,
                responses_missing_pending_total: 0,
                invalid_sequence_responses_total: 0,
                invalid_sequence_errors_forwarded_total: 0,
                invalid_sequence_errors_dropped_total: 0,
                operations_per_second: 0.0,
                diagnostics: healthy.clone(),
            },
            lease: LeaseStats {
                leases_active: leases.len(),
                waiter_depth: 0,
                oldest_lease_age_seconds: 0,
                requests_total: 0,
                success_total: 0,
                failure_total: 0,
                acquire_timeouts_total: 0,
                forced_releases_total: 0,
                invalid_token_rejects_total: 0,
                ownership_churn_total: 0,
                operations_per_second: 0.0,
                diagnostics: healthy.clone(),
            },
            schedule: ScheduleStats {
                schedules_active: schedules.len(),
                executions_per_minute: 0.0,
                subscriptions_active: 0,
                pending_fire_claims,
                pending_ack_retries: 0,
                oldest_pending_claim_age_seconds: 0,
                request_latency_buckets: crate::api::admin::ScheduleLatencyBuckets::default(),
                notify_failures_total: 0,
                ack_failures_total: 0,
                overdue_normalizations_total: 0,
                create_persistence_failures_total: 0,
                upsert_persistence_failures_total: 0,
                cancel_persistence_failures_total: 0,
                diagnostics: healthy,
            },
        },
        diagnostics: troubleshooting::build_projection_troubleshooting(snapshot),
        unavailable_fields: Vec::new(),
    }
}

/// Handle statistics scoped to one authorized route family.
pub fn handle_family_stats(runtime: &Runtime, family: u64) -> Response {
    crate::api::admin::json_response(build_family_stats(runtime, family))
}

/// Handle `/api/v1/troubleshooting`.
pub fn handle_global_troubleshooting(runtime: &Runtime) -> Response {
    super::json_response(build_global_troubleshooting(runtime))
}

/// Handle troubleshooting guidance scoped to one authorized route family.
pub fn handle_family_troubleshooting(runtime: &Runtime, family: u64) -> Response {
    super::json_response(troubleshooting::build_family_troubleshooting(
        runtime, family,
    ))
}

/// Handle domain-specific stats endpoints
pub fn handle_domain_stats(runtime: &Runtime, domain: &str, family: Option<u64>) -> Response {
    if let Some(family) = family {
        if domain == "notice" {
            let failed =
                crate::api::admin::list::failed_notice_family_response(runtime, Some(family));
            if let Some(response) = failed {
                return response;
            }
        }
        let stats = build_family_stats(runtime, family);
        let unmeasured = &stats.unavailable_fields;
        return match crate::runtime::DomainKind::from_scheme(domain) {
            Some(crate::runtime::DomainKind::Kv) => {
                family_domain_response(stats.domains.kv, "kv", unmeasured)
            }
            Some(crate::runtime::DomainKind::Stream) => {
                family_domain_response(stats.domains.stream, "stream", unmeasured)
            }
            Some(crate::runtime::DomainKind::Notice) => {
                family_domain_response(stats.domains.notice, "notice", unmeasured)
            }
            Some(crate::runtime::DomainKind::Queue) => {
                family_domain_response(stats.domains.queue, "queue", unmeasured)
            }
            Some(crate::runtime::DomainKind::Rpc) => {
                family_domain_response(stats.domains.rpc, "rpc", unmeasured)
            }
            Some(crate::runtime::DomainKind::Lease) => {
                family_domain_response(stats.domains.lease, "lease", unmeasured)
            }
            Some(crate::runtime::DomainKind::Schedule) => {
                family_domain_response(stats.domains.schedule, "schedule", unmeasured)
            }
            None => crate::api::admin::not_found(),
        };
    }

    let troubleshooting::TroubleshootingSnapshot {
        kv,
        stream,
        notice,
        queue,
        rpc,
        lease,
        schedule,
        ..
    } = troubleshooting::build_troubleshooting_snapshot(runtime);
    match crate::runtime::DomainKind::from_scheme(domain) {
        Some(crate::runtime::DomainKind::Kv) => handle_kv_stats(runtime, kv),
        Some(crate::runtime::DomainKind::Stream) => handle_stream_stats(runtime, stream),
        Some(crate::runtime::DomainKind::Notice) => handle_notice_stats(runtime, notice),
        Some(crate::runtime::DomainKind::Queue) => handle_queue_stats(runtime, queue),
        Some(crate::runtime::DomainKind::Rpc) => handle_rpc_stats(runtime, rpc),
        Some(crate::runtime::DomainKind::Lease) => handle_lease_stats(runtime, lease),
        Some(crate::runtime::DomainKind::Schedule) => handle_schedule_stats(runtime, schedule),
        None => crate::api::admin::not_found(),
    }
}

fn handle_kv_stats(runtime: &Runtime, diagnostics: troubleshooting::DomainDiagnostics) -> Response {
    crate::api::admin::json_response(build_kv_stats(runtime, diagnostics))
}

fn handle_stream_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> Response {
    crate::api::admin::json_response(build_stream_stats(runtime, diagnostics))
}

fn handle_notice_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> Response {
    crate::api::admin::json_response(build_notice_stats(runtime, diagnostics))
}

fn handle_queue_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> Response {
    crate::api::admin::json_response(build_queue_stats(runtime, diagnostics))
}

fn handle_rpc_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> Response {
    crate::api::admin::json_response(build_rpc_stats(runtime, diagnostics))
}

fn handle_lease_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> Response {
    crate::api::admin::json_response(build_lease_stats(runtime, diagnostics))
}

fn handle_schedule_stats(
    runtime: &Runtime,
    diagnostics: troubleshooting::DomainDiagnostics,
) -> Response {
    crate::api::admin::json_response(build_schedule_stats(runtime, diagnostics))
}

#[cfg(test)]
mod tests;
