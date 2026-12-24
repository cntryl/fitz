use super::analysis_queue_rpc::route_path_segments;
use super::model::DiagnosticSnapshotInput;
use chrono::{DateTime, Utc};
use std::collections::HashMap;

use super::{
    is_recent, parse_rfc3339, saturating_usize, score_u64, score_usize, trend_from_pressure,
    DiagnosisLabel, DiagnosticHotspot, DiagnosticSeverity, DiagnosticSnapshot, DiagnosticTrend,
    DomainAnalysis, KvTransaction, NoticeRouteInfo, NoticeSubscription, ScoredHotspot, StreamInfo,
    StreamLatencyBuckets,
};

/// Route family, realm, area and resource. The same route in two families is
/// two resources.
type ResourceKey = (u64, String, String, String);

/// Only read-write transactions hold a resource, so only they are a hotspot.
pub(crate) fn analyze_kv(transactions: &[KvTransaction], now: DateTime<Utc>) -> DomainAnalysis {
    let mut grouped: HashMap<ResourceKey, Vec<&KvTransaction>> = HashMap::new();
    for tx in transactions.iter().filter(|tx| tx.is_read_write()) {
        grouped
            .entry((
                tx.route_family,
                tx.realm.clone(),
                tx.area.clone(),
                tx.resource.clone(),
            ))
            .or_default()
            .push(tx);
    }

    let mut hotspots = Vec::new();
    let mut last_changed_at: Option<DateTime<Utc>> = None;

    for (key, txs) in grouped {
        let hotspot = build_kv_hotspot(key, &txs, now);
        if let Some(candidate_changed_at) = hotspot.last_changed_at {
            let previous = last_changed_at;
            last_changed_at = Some(match previous {
                Some(current) => current.max(candidate_changed_at),
                None => candidate_changed_at,
            });
        }
        hotspots.push(hotspot);
    }

    if hotspots.is_empty() {
        DomainAnalysis::healthy()
    } else {
        DomainAnalysis::from_hotspots(hotspots)
    }
}

fn build_kv_hotspot(
    (family, realm, area, resource): ResourceKey,
    txs: &[&KvTransaction],
    now: DateTime<Utc>,
) -> ScoredHotspot {
    let waiter_count = txs.len();
    let age_seconds = txs.iter().map(|tx| tx.idle_seconds).max();
    let last_change = txs
        .iter()
        .filter_map(|tx| parse_rfc3339(&tx.started_at))
        .max();
    let recent_transition_count = u64::try_from(
        txs.iter()
            .filter(|tx| {
                parse_rfc3339(&tx.started_at).is_some_and(|started| is_recent(started, now))
            })
            .count(),
    )
    .unwrap_or(u64::MAX);
    let failure_count = 0;
    let contention_count = u64::try_from(waiter_count).unwrap_or(u64::MAX);
    let label = if waiter_count > 0 {
        DiagnosisLabel::Contention
    } else {
        DiagnosisLabel::Healthy
    };
    let trend = trend_from_pressure(waiter_count, age_seconds.unwrap_or(0));
    let bottleneck = if waiter_count > 0 {
        Some("transaction coordination".to_string())
    } else {
        None
    };
    let mut hints = vec![];
    if let Some(age) = age_seconds {
        hints.push(format!("oldest transaction idle for {age}s"));
    }
    if waiter_count > 0 {
        hints.push(format!("{waiter_count} open transaction(s)"));
    }

    let snapshot = DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: label,
        trend,
        severity: if waiter_count > 0 {
            DiagnosticSeverity::Medium
        } else {
            DiagnosticSeverity::Informational
        },
        likely_bottleneck: bottleneck,
        last_changed_at: last_change,
        last_success_at: None,
        last_failure_at: None,
        age_seconds,
        recent_transition_count,
        failure_count,
        contention_count,
        waiter_count,
        explanation_hints: hints,
    });

    ScoredHotspot {
        score: score_usize(waiter_count) * 3.0 + score_u64(age_seconds.unwrap_or(0)) / 15.0,
        hotspot: DiagnosticHotspot {
            domain: "kv".to_string(),
            realm: Some(realm),
            area: Some(area),
            resource: Some(resource),
            operation: None,
            family: Some(family),
            backlog: Some(waiter_count),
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
        last_changed_at: last_change,
    }
}

pub(crate) fn analyze_stream(
    streams: &[StreamInfo],
    request_latency_buckets: StreamLatencyBuckets,
    _now: DateTime<Utc>,
) -> DomainAnalysis {
    let mut grouped: HashMap<ResourceKey, Vec<&StreamInfo>> = HashMap::new();
    for stream in streams {
        grouped
            .entry((
                stream.route_family,
                stream.realm.clone(),
                stream.area.clone(),
                stream.resource.clone(),
            ))
            .or_default()
            .push(stream);
    }

    let mut hotspots = Vec::new();
    let latency_pressure = stream_latency_pressure(request_latency_buckets);

    for ((family, realm, area, resource), streams) in grouped {
        if let Some(mut hotspot) =
            build_stream_hotspot(realm, area, resource, &streams, &latency_pressure)
        {
            hotspot.hotspot.family = Some(family);
            hotspots.push(hotspot);
        }
    }

    if hotspots.is_empty() {
        DomainAnalysis::healthy()
    } else {
        DomainAnalysis::from_hotspots(hotspots)
    }
}

#[derive(Clone, Copy)]
struct StreamLatencyPressure {
    total: usize,
    tail_count: usize,
    active: bool,
}

fn stream_latency_pressure(buckets: StreamLatencyBuckets) -> StreamLatencyPressure {
    let total = buckets.total();
    let tail_count = buckets.slow_tail_count();
    let tail_ratio = buckets.slow_tail_ratio();

    StreamLatencyPressure {
        total,
        tail_count,
        active: super::slow_requests_are_pressure(tail_count, total, tail_ratio),
    }
}

fn build_stream_hotspot(
    realm: String,
    area: String,
    resource: String,
    streams: &[&StreamInfo],
    latency_pressure: &StreamLatencyPressure,
) -> Option<ScoredHotspot> {
    let backlog = streams
        .iter()
        .map(|stream| saturating_usize(stream.offset.saturating_sub(stream.watermark)))
        .sum::<usize>();
    let workers = streams
        .iter()
        .map(|stream| stream.sessions_active)
        .sum::<usize>();
    let max_lag = streams
        .iter()
        .map(|stream| stream.offset.saturating_sub(stream.watermark))
        .max()
        .unwrap_or(0);

    let (label, trend, severity, _contention_count) = if backlog > 0 || workers > 0 {
        let backlog_u64 = u64::try_from(backlog).unwrap_or(u64::MAX);
        let tail_count_u64 = u64::try_from(latency_pressure.tail_count).unwrap_or(u64::MAX);
        (
            DiagnosisLabel::Throughput,
            if backlog > 0 {
                DiagnosticTrend::Stalled
            } else {
                DiagnosticTrend::Steady
            },
            if backlog > 0 {
                DiagnosticSeverity::Medium
            } else {
                DiagnosticSeverity::Low
            },
            backlog_u64.saturating_add(tail_count_u64),
        )
    } else {
        (
            DiagnosisLabel::Healthy,
            DiagnosticTrend::Unknown,
            DiagnosticSeverity::Informational,
            0,
        )
    };

    let mut hints = Vec::new();
    if backlog > 0 {
        hints.push(format!("stream lag is {max_lag} event(s)"));
    }
    if latency_pressure.active {
        hints.push(format!(
            "stream request latency tail is {} of {} observation(s) over 100ms, counted for all of Stream, not for this stream",
            latency_pressure.tail_count, latency_pressure.total
        ));
    }
    if workers > 0 {
        hints.push(format!("{workers} live append session(s)"));
    }

    let snapshot = DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: label,
        trend,
        severity,
        likely_bottleneck: stream_bottleneck(backlog, workers),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: 0,
        failure_count: 0,
        contention_count: u64::try_from(backlog)
            .unwrap_or(u64::MAX)
            .saturating_add(u64::try_from(latency_pressure.tail_count).unwrap_or(u64::MAX)),
        waiter_count: workers,
        explanation_hints: hints,
    });

    (!matches!(snapshot.severity, DiagnosticSeverity::Informational)).then_some(ScoredHotspot {
        score: score_usize(backlog) * 2.0 + score_usize(workers) * 0.5,
        hotspot: DiagnosticHotspot {
            domain: "stream".to_string(),
            realm: Some(realm),
            area: Some(area),
            resource: Some(resource),
            operation: None,
            family: None,
            backlog: Some(backlog),
            inflight: Some(workers),
            ready: None,
            delayed: None,
            dead_letters: None,
            workers: Some(workers),
            subscriptions: None,
            owner_session: None,
            worker_session: None,
            snapshot,
        },
        last_changed_at: None,
    })
}

fn stream_bottleneck(backlog: usize, workers: usize) -> Option<String> {
    if backlog > 0 {
        Some("append lag".to_string())
    } else if workers > 0 {
        Some("append throughput".to_string())
    } else {
        None
    }
}

pub(crate) fn analyze_notice(
    subscriptions: &[NoticeSubscription],
    routes: &[NoticeRouteInfo],
    now: DateTime<Utc>,
) -> DomainAnalysis {
    let route_map = group_notice_routes(routes);
    let subscriptions_by_route = group_notice_subscriptions(subscriptions);
    let mut hotspots = Vec::new();

    for (resource, routes) in group_by_resource(&route_map) {
        let all_routes: Vec<_> = routes
            .iter()
            .flat_map(|(_, route_items)| route_items.iter().copied())
            .collect();
        // Concentration is judged across the routes of a resource, and then
        // the resource has one entry. Otherwise each route has its own.
        let judged = if notice_route_metrics(&all_routes).4 {
            let all_subscriptions: Vec<_> = subscriptions_by_route
                .iter()
                .filter(|(key, _)| notice_resource_key(key) == resource)
                .flat_map(|(_, items)| items.iter().copied())
                .collect();
            vec![(resource, all_routes, all_subscriptions)]
        } else {
            routes
                .into_iter()
                .map(|(key, route_items)| {
                    let own = subscriptions_by_route.get(key).cloned().unwrap_or_default();
                    (key.clone(), route_items.clone(), own)
                })
                .collect()
        };
        for ((family, path), route_items, route_subscriptions) in judged {
            let mut hotspot = build_notice_hotspot(
                route_path_segments(&path),
                &route_items,
                &route_subscriptions,
                now,
            );
            hotspot.hotspot.family = Some(family);
            hotspots.push(hotspot);
        }
    }

    if hotspots.is_empty() {
        DomainAnalysis::healthy()
    } else {
        DomainAnalysis::from_hotspots(hotspots)
    }
}

/// Notifications dropped within the recent window. The broker counts drops
/// without a route, so the entry names none.
pub(crate) fn notice_drop_hotspot(recent_drops: u64) -> Option<ScoredHotspot> {
    if recent_drops == 0 {
        return None;
    }
    let snapshot = DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: DiagnosisLabel::TransportBackpressure,
        trend: DiagnosticTrend::Growing,
        severity: DiagnosticSeverity::High,
        likely_bottleneck: Some("notification delivery".to_string()),
        last_changed_at: None,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: recent_drops,
        failure_count: recent_drops,
        contention_count: 0,
        waiter_count: 0,
        explanation_hints: vec![format!(
            "{recent_drops} notification(s) dropped in the last 5 minutes"
        )],
    });
    Some(ScoredHotspot {
        // Above any route entry, which only describes traffic.
        score: score_u64(recent_drops) * 2.0 + 2.0,
        hotspot: DiagnosticHotspot {
            domain: "notice".to_string(),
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

/// Route family and route path. Notice routes have any depth.
type NoticeKey = (u64, String);

fn notice_key(family: u64, route: &str) -> NoticeKey {
    let path = route.split_once("://").map_or(route, |(_, path)| path);
    (family, path.to_string())
}

/// The family and the first three segments of a route, or all of a shallow one.
fn notice_resource_key((family, path): &NoticeKey) -> NoticeKey {
    let resource = path.split('/').take(3).collect::<Vec<_>>().join("/");
    (*family, resource)
}

type ResourceRoutes<'a, 'b> =
    HashMap<NoticeKey, Vec<(&'a NoticeKey, &'a Vec<&'b NoticeRouteInfo>)>>;

fn group_by_resource<'a, 'b>(
    route_map: &'a HashMap<NoticeKey, Vec<&'b NoticeRouteInfo>>,
) -> ResourceRoutes<'a, 'b> {
    let mut resources: ResourceRoutes<'a, 'b> = HashMap::new();
    for (key, route_items) in route_map {
        resources
            .entry(notice_resource_key(key))
            .or_default()
            .push((key, route_items));
    }
    resources
}

fn group_notice_routes(routes: &[NoticeRouteInfo]) -> HashMap<NoticeKey, Vec<&NoticeRouteInfo>> {
    let mut route_map: HashMap<NoticeKey, Vec<&NoticeRouteInfo>> = HashMap::new();
    for route_info in routes {
        route_map
            .entry(notice_key(route_info.route_family, &route_info.route))
            .or_default()
            .push(route_info);
    }
    route_map
}

fn group_notice_subscriptions(
    subscriptions: &[NoticeSubscription],
) -> HashMap<NoticeKey, Vec<&NoticeSubscription>> {
    let mut grouped: HashMap<NoticeKey, Vec<&NoticeSubscription>> = HashMap::new();
    for subscription in subscriptions {
        grouped
            .entry(notice_key(subscription.route_family, &subscription.pattern))
            .or_default()
            .push(subscription);
    }
    grouped
}

fn build_notice_hotspot(
    [realm, area, resource, operation]: [Option<String>; 4],
    route_items: &[&NoticeRouteInfo],
    route_subscriptions: &[&NoticeSubscription],
    now: DateTime<Utc>,
) -> ScoredHotspot {
    let recent: Vec<_> = route_subscriptions
        .iter()
        .filter_map(|subscription| parse_rfc3339(&subscription.created_at))
        .filter(|created_at| is_recent(*created_at, now))
        .collect();
    let last_change = recent.iter().copied().max();
    let (subscribers, routes_active, max_route_subscribers, publishes_per_minute, concentration) =
        notice_route_metrics(route_items);
    let hints = notice_hotspot_hints(
        subscribers,
        routes_active,
        max_route_subscribers,
        concentration,
        publishes_per_minute,
    );
    let snapshot = build_notice_snapshot(
        subscribers,
        concentration,
        u64::try_from(recent.len()).unwrap_or(u64::MAX),
        last_change,
        hints,
    );

    ScoredHotspot {
        // Audience and traffic must not push real problems down the list.
        score: if concentration { 1.0 } else { 0.0 },
        hotspot: DiagnosticHotspot {
            domain: "notice".to_string(),
            realm,
            area,
            resource,
            // What a deep route has below its resource.
            operation,
            family: None,
            backlog: None,
            inflight: None,
            ready: None,
            delayed: None,
            dead_letters: None,
            workers: None,
            subscriptions: Some(route_subscriptions.len()),
            owner_session: None,
            worker_session: None,
            snapshot,
        },
        last_changed_at: last_change,
    }
}

fn notice_route_metrics(route_items: &[&NoticeRouteInfo]) -> (usize, usize, usize, f64, bool) {
    let subscribers = route_items
        .iter()
        .map(|route| route.subscribers)
        .sum::<usize>();
    let routes_active = route_items.len();
    let max_route_subscribers = route_items
        .iter()
        .map(|route| route.subscribers)
        .max()
        .unwrap_or(0);
    let publishes_per_minute = route_items
        .iter()
        .map(|route| route.publishes_per_minute)
        .fold(0.0_f64, f64::max);
    let concentration = routes_active > 1
        && max_route_subscribers > 0
        && max_route_subscribers * 2 >= subscribers.max(1);

    (
        subscribers,
        routes_active,
        max_route_subscribers,
        publishes_per_minute,
        concentration,
    )
}

fn notice_hotspot_hints(
    subscribers: usize,
    routes_active: usize,
    max_route_subscribers: usize,
    concentration: bool,
    publishes_per_minute: f64,
) -> Vec<String> {
    let mut hints = vec![];
    if subscribers > 0 {
        hints.push(format!("{subscribers} subscriber(s) on route"));
    }
    if concentration {
        hints.push(format!(
            "route concentration: {max_route_subscribers} subscriber(s) on one route across {routes_active} route(s)"
        ));
    }
    if publishes_per_minute > 0.0 {
        hints.push(format!("{publishes_per_minute:.1} publish(es)/min"));
    }
    hints
}

fn build_notice_snapshot(
    subscribers: usize,
    concentration: bool,
    recent_subscription_count: u64,
    last_change: Option<DateTime<Utc>>,
    hints: Vec<String>,
) -> DiagnosticSnapshot {
    DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
        current_stage: if subscribers > 0 {
            DiagnosisLabel::Throughput
        } else {
            DiagnosisLabel::Healthy
        },
        trend: if subscribers > 0 {
            DiagnosticTrend::Steady
        } else {
            DiagnosticTrend::Unknown
        },
        severity: if concentration {
            DiagnosticSeverity::Medium
        } else if subscribers > 0 {
            DiagnosticSeverity::Low
        } else {
            DiagnosticSeverity::Informational
        },
        likely_bottleneck: if concentration {
            Some("route concentration".to_string())
        } else if subscribers > 0 {
            Some("subscription fanout".to_string())
        } else {
            None
        },
        last_changed_at: last_change,
        last_success_at: None,
        last_failure_at: None,
        age_seconds: None,
        recent_transition_count: recent_subscription_count,
        failure_count: 0,
        contention_count: 0,
        waiter_count: 0,
        explanation_hints: hints,
    })
}
