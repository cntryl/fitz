//! The same route in two route families is two independent entries.

use super::{
    analyze_kv, analyze_lease, analyze_notice, analyze_rpc, analyze_schedule, analyze_stream,
};
use super::{DiagnosisLabel, ScoredHotspot};
use crate::api::admin::list::{
    KvTransaction, LeaseInfo, NoticeRouteInfo, NoticeSubscription, RpcPendingRequest, RpcWorker,
    ScheduleInfo, ScheduleLatencyBuckets, StreamInfo, StreamLatencyBuckets,
};
use fitz_core::runtime::utc::rfc3339;
use std::collections::BTreeSet;
use time::{SignedDuration, UtcDateTime};

fn families(hotspots: &[ScoredHotspot]) -> Vec<Option<u64>> {
    let mut families: Vec<_> = hotspots.iter().map(|item| item.hotspot.family).collect();
    families.sort_unstable();
    families
}

#[test]
fn should_keep_schedules_of_two_route_families_in_separate_hotspots() {
    // Arrange
    let now = UtcDateTime::now();
    let row = |route_family: u64| ScheduleInfo {
        route_family,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: "billing".to_string(),
        operation: "send".to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
        next_run: rfc3339(now + SignedDuration::seconds(1800)),
        last_run: Some(rfc3339(now - SignedDuration::seconds(60))),
        executions_total: 7,
        enabled: true,
    };

    // Act
    let analysis = analyze_schedule(
        &[row(1), row(2)],
        &[],
        ScheduleLatencyBuckets::default(),
        0,
        0,
        0,
        now,
    );

    // Assert
    assert_eq!(families(&analysis.hotspots), [Some(1), Some(2)]);
}

#[test]
fn should_report_starvation_when_only_another_family_has_a_worker_for_the_route() {
    // Arrange
    let route = "rpc://prod/api/users/get";
    let workers = [RpcWorker {
        route_family: 2,
        session_id: "9002".to_string(),
        realm: "prod".to_string(),
        route: route.to_string(),
        registered_at: rfc3339(UtcDateTime::now()),
        requests_handled: 12,
        average_latency_ms: 4.5,
    }];
    let pending = [RpcPendingRequest {
        route_family: 1,
        correlation_id: "1".to_string(),
        route: route.to_string(),
        submitted_at: rfc3339(UtcDateTime::now()),
        age_seconds: 20,
        worker_session_id: None,
    }];

    // Act
    let analysis = analyze_rpc(&workers, &pending, 0, 0, 0, 0, 0, 0, UtcDateTime::now());
    let hotspot = &analysis
        .hotspots
        .iter()
        .find(|item| {
            item.hotspot.domain == "rpc"
                && item.hotspot.family == Some(1)
                && item.hotspot.resource.as_deref() == Some("users")
        })
        .expect("entry of rpc://prod/api/users/get in family 1")
        .hotspot;

    // Assert
    assert_eq!(
        (analysis.hotspots.len(), hotspot.snapshot.diagnosis_label()),
        (1, DiagnosisLabel::WorkerStarvation)
    );
}

#[test]
fn should_keep_notice_routes_of_two_route_families_in_separate_hotspots() {
    // Arrange
    let now = UtcDateTime::now();
    let route = "notice://prod/events/orders";
    let subscriptions = [1, 2].map(|family| NoticeSubscription {
        route_family: family,
        subscription_id: family,
        session_id: format!("session-{family}"),
        realm: "prod".to_string(),
        pattern: route.to_string(),
        created_at: rfc3339(now),
        notifications_received: 0,
    });
    let routes = [1, 2].map(|family| NoticeRouteInfo {
        route_family: family,
        route: route.to_string(),
        subscribers: 1,
        publishes_total: 0,
        publishes_per_minute: 0.0,
    });

    // Act
    let analysis = analyze_notice(&subscriptions, &routes, now);
    let entries: BTreeSet<_> = analysis
        .hotspots
        .iter()
        .map(|item| (item.hotspot.family, item.hotspot.subscriptions))
        .collect();

    // Assert
    assert_eq!(
        entries,
        BTreeSet::from([(Some(1), Some(1)), (Some(2), Some(1))])
    );
}

#[test]
fn should_keep_leases_of_two_route_families_in_separate_hotspots() {
    // Arrange
    let now = UtcDateTime::now();
    let row = |route_family: u64| LeaseInfo {
        route_family,
        realm: "prod".to_string(),
        area: "locks".to_string(),
        resource: "leader".to_string(),
        owner_id: "worker".to_string(),
        owner_session_id: "7".to_string(),
        acquired_at: rfc3339(now),
        expires_at: rfc3339(now + SignedDuration::seconds(600)),
        renewals: 0,
        fencing_token: 1,
    };

    // Act
    let analysis = analyze_lease(&[row(1), row(2)], now);

    // Assert
    assert_eq!(families(&analysis.hotspots), [Some(1), Some(2)]);
}

#[test]
fn should_keep_kv_transactions_of_two_route_families_in_separate_hotspots() {
    // Arrange
    let now = UtcDateTime::now();
    let row = |route_family: u64| KvTransaction {
        route_family,
        tx_id: route_family,
        realm: "prod".to_string(),
        area: "app".to_string(),
        resource: "users".to_string(),
        mode: "readwrite".to_string(),
        started_at: rfc3339(now),
        operations_count: 1,
        idle_seconds: 1,
    };

    // Act
    let analysis = analyze_kv(&[row(1), row(2)], now);

    // Assert
    assert_eq!(families(&analysis.hotspots), [Some(1), Some(2)]);
}

#[test]
fn should_keep_streams_of_two_route_families_in_separate_hotspots() {
    // Arrange
    let row = |route_family: u64| StreamInfo {
        route_family,
        realm: "prod".to_string(),
        area: "logs".to_string(),
        resource: "application".to_string(),
        committed_event_count: 6,
        offset: 5,
        watermark: 1,
        size_bytes: 1024,
        sessions_active: 0,
        subscriptions_active: 0,
    };

    // Act
    let analysis = analyze_stream(
        &[row(1), row(2)],
        StreamLatencyBuckets::default(),
        UtcDateTime::now(),
    );

    // Assert
    assert_eq!(families(&analysis.hotspots), [Some(1), Some(2)]);
}
