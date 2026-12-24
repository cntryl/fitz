//! Statistics of the whole broker from one bounded page of rows and from what
//! the families publish. Neither waits for a family.

use super::family::{list_failed_family_values, page_values};
use super::{
    apply_fixed_global_metrics, build_snapshot_stats, report_failed_families, BrokerStats,
    DomainStats, GlobalStats,
};
use crate::api::admin::troubleshooting;
use crate::boot::Runtime;
use crate::control::admin::read_model::{AdminSnapshot, CutPage};

/// Values of a page that the families publish as well.
const PUBLISHED_VALUES: [&str; 11] = [
    "/domains/kv/transactions_active",
    "/domains/stream/append_sessions_active",
    "/domains/queue/messages_ready",
    "/domains/queue/messages_delayed",
    "/domains/queue/messages_pending",
    "/domains/queue/messages_dead_lettered",
    "/domains/queue/inflight_active",
    "/domains/rpc/workers_registered",
    "/domains/rpc/requests_pending",
    "/domains/lease/leases_active",
    "/domains/schedule/schedules_active",
];

pub(crate) fn build_bounded_global_stats(
    runtime: &Runtime,
    snapshot: &AdminSnapshot,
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
    let stored_ages = runtime.queue_stored_ages();
    if let Some(ages) = stored_ages {
        apply_published_counts(runtime, &mut stats.domains, ages);
    }
    stats.domains.kv.diagnostics = kv;
    stats.domains.stream.diagnostics = stream;
    stats.domains.notice.diagnostics = notice;
    stats.domains.queue.diagnostics = queue;
    stats.domains.rpc.diagnostics = rpc;
    stats.domains.lease.diagnostics = lease;
    stats.domains.schedule.diagnostics = schedule;
    stats.diagnostics = global;
    stats.unavailable_fields = page_only_values(snapshot, stored_ages.is_some());
    report_failed_families(runtime, None, &mut stats.domains);
    list_failed_family_values(runtime, None, &mut stats.unavailable_fields);
    stats
}

/// The values that only the cut pages of `snapshot` tell. Without running
/// domains, nothing is published.
fn page_only_values(snapshot: &AdminSnapshot, published: bool) -> Vec<String> {
    let mut values = Vec::new();
    for page in &snapshot.cut_pages {
        values.extend(
            page_values(*page)
                .iter()
                .copied()
                .filter(|value| !published || !PUBLISHED_VALUES.contains(value)),
        );
        // A family view reads these from its family.
        let broker_only: &[&str] = match page {
            _ if published => &[],
            CutPage::Streams => &[
                "/domains/stream/events_total",
                "/domains/stream/subscriptions_active",
            ],
            CutPage::Queues => &[
                "/domains/queue/oldest_message_age_seconds",
                "/domains/queue/oldest_backlog_age_seconds",
            ],
            CutPage::Leases => &["/domains/lease/oldest_lease_age_seconds"],
            _ => &[],
        };
        values.extend_from_slice(broker_only);
    }
    values.into_iter().map(str::to_string).collect()
}

/// Put what the families published in place of the sums over the page.
fn apply_published_counts(
    runtime: &Runtime,
    domains: &mut DomainStats,
    (oldest_ready, oldest_waiting): (u64, u64),
) {
    domains.kv.transactions_active = runtime.kv_transactions_active();
    let stream = &mut domains.stream;
    stream.append_sessions_active = runtime.stream_append_sessions_active();
    stream.subscriptions_active = runtime.stream_subscriptions_active();
    stream.events_total = runtime.stream_events_total();
    let queue = &mut domains.queue;
    queue.messages_ready = runtime.queue_messages_ready();
    queue.messages_delayed = runtime.queue_messages_delayed();
    queue.messages_pending = runtime.queue_messages_pending();
    queue.messages_dead_lettered = runtime.queue_messages_dead_lettered();
    queue.inflight_active = runtime.queue_inflight_active();
    queue.oldest_message_age_seconds = queue.oldest_message_age_seconds.max(oldest_ready);
    queue.oldest_backlog_age_seconds = queue.oldest_backlog_age_seconds.max(oldest_waiting);
    domains.rpc.workers_registered = runtime.rpc_workers_registered();
    domains.rpc.requests_pending = runtime.rpc_requests_pending();
    domains.lease.leases_active = runtime.lease_active();
    domains.lease.oldest_lease_age_seconds = runtime.lease_oldest_lease_age_seconds();
    domains.schedule.schedules_active = runtime.schedule_active();
    domains.schedule.pending_fire_claims = runtime.schedule_pending_fire_claims();
}

fn apply_bounded_projection_stats(domains: &mut DomainStats, snapshot: &AdminSnapshot) {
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
