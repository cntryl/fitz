use super::model::DiagnosticSnapshotInput;
use super::{
    analyze_lease, analyze_notice, analyze_queue, analyze_rpc, analyze_schedule, analyze_stream,
    kv_resource_diagnostics, lease_resource_diagnostics, queue_resource_diagnostics,
    rpc_operation_diagnostics, schedule_resource_diagnostics, summarize_incident,
    summarize_rpc_worker_latency, DiagnosisLabel, DiagnosticHotspot, DiagnosticSeverity,
    DiagnosticSnapshot, DiagnosticTrend, IncidentStatus,
};
use crate::api::admin::list::{
    LeaseInfo, NoticeRouteInfo, NoticeSubscription, QueueDeadLetter, QueueInfo, RpcWorker,
    ScheduleInfo, ScheduleLatencyBuckets, StreamInfo, StreamLatencyBuckets,
};
use crate::api::admin::QueueAgeBuckets;
use fitz_core::runtime::utc::{epoch_ms, rfc3339};
use time::{SignedDuration, UtcDateTime};

#[test]
fn should_mark_empty_snapshot_healthy() {
    // Arrange
    let snapshot = DiagnosticSnapshot::healthy();

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert!(snapshot.is_healthy());
    assert_eq!(snapshot.current_stage, "healthy");
    assert_eq!(diagnosis_label, DiagnosisLabel::Healthy);
}

#[test]
fn should_derive_confidence_from_supporting_signals() {
    // Arrange
    let snapshot = queue_resource_diagnostics(4, 2, 1, 0, 45, QueueAgeBuckets::default());

    // Act
    let justification = snapshot
        .confidence_justification
        .as_ref()
        .expect("confidence justification");

    // Assert
    assert!(snapshot.confidence >= 0.85);
    assert!(justification
        .signals_matched
        .iter()
        .any(|signal| signal == "backlog_age_or_waiters_present"));
    assert!(justification
        .signals_matched
        .iter()
        .any(|signal| signal == "fresh_telemetry"));
    assert!(justification
        .signals_matched
        .iter()
        .any(|signal| signal == "bottleneck_identified"));
}

#[test]
fn should_mark_missing_freshness_when_signal_context_is_sparse() {
    // Arrange
    let snapshot = kv_resource_diagnostics(2);

    // Act
    let justification = snapshot
        .confidence_justification
        .as_ref()
        .expect("confidence justification");

    // Assert
    assert!(snapshot.confidence < 0.85);
    assert!(justification
        .signals_missing
        .iter()
        .any(|signal| signal == "fresh_telemetry"));
}

#[test]
fn should_prioritize_current_snapshot_for_queue_backlog_growth() {
    // Arrange
    let hotspot = DiagnosticHotspot {
        domain: "queue".to_string(),
        realm: Some("prod".to_string()),
        area: Some("jobs".to_string()),
        resource: Some("worker".to_string()),
        operation: None,
        family: Some(1),
        backlog: Some(6),
        inflight: Some(2),
        ready: Some(4),
        delayed: Some(2),
        dead_letters: Some(0),
        workers: None,
        subscriptions: None,
        owner_session: None,
        worker_session: None,
        snapshot: queue_resource_diagnostics(4, 2, 1, 0, 45, QueueAgeBuckets::default()),
    };

    // Act
    let suggestions = hotspot.suggested_queries();

    // Assert
    assert_eq!(suggestions.len(), 2);
    assert_eq!(suggestions[0].priority, 1);
    assert_eq!(suggestions[0].title, "Inspect current resource snapshot");
    assert!(suggestions[0]
        .endpoint
        .contains("/api/v1/1/queue/realms/prod/areas/jobs/resources/worker"));
    assert!(suggestions[0].remediation.contains("backlog"));
    assert_eq!(suggestions[1].priority, 2);
    assert_eq!(suggestions[1].title, "Inspect recent transitions");
    assert!(suggestions[1]
        .endpoint
        .ends_with("/resources/worker/events"));
}

#[test]
fn should_round_trip_canonical_diagnosis_labels() {
    // Arrange
    let data_loss_stage = "data_loss_risk";
    let backlog_stage = "backlog_growth";

    // Act
    let data_loss_label = DiagnosisLabel::from_stage(data_loss_stage);
    let backlog_label = DiagnosisLabel::from_stage(backlog_stage);

    // Assert
    assert_eq!(data_loss_label, Some(DiagnosisLabel::DataLossRisk));
    assert_eq!(backlog_label, Some(DiagnosisLabel::BacklogGrowth));
}

#[test]
fn should_classify_queue_backlog_growth() {
    // Arrange
    let snapshot = queue_resource_diagnostics(4, 2, 1, 0, 45, QueueAgeBuckets::default());

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert_eq!(snapshot.current_stage, "backlog_growth");
    assert_eq!(diagnosis_label, DiagnosisLabel::BacklogGrowth);
    assert_eq!(snapshot.severity, DiagnosticSeverity::Medium);
    assert!(snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint.contains("Backlog is growing")));
}

#[test]
fn should_classify_queue_dead_letter_pressure_for_the_affected_queue() {
    // Arrange
    let now = UtcDateTime::now();
    let queues = [
        QueueInfo {
            family: 1,
            realm: "prod".to_string(),
            area: "jobs".to_string(),
            resource: "worker".to_string(),
            subscriptions_active: 0,
            messages_ready: 0,
            messages_delayed: 0,
            messages_inflight: 0,
            messages_dead_lettered: 2,
            messages_total: 2,
            oldest_message_age_seconds: 0,
            oldest_backlog_age_seconds: 0,
            backlog_age_buckets: QueueAgeBuckets::default(),
            delay_age_buckets: QueueAgeBuckets::default(),
            enqueue_success_total: 0,
            complete_success_total: 0,
            in_rate_per_second: 0.0,
            out_rate_per_second: 0.0,
            status: "backlogged".to_string(),
        },
        QueueInfo {
            family: 2,
            ..queue_with_scheduled_messages()
        },
    ];
    let dead_letters = vec![QueueDeadLetter {
        message_id: 42,
        family: 1,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: "worker".to_string(),
        dead_lettered_at: rfc3339(now - SignedDuration::seconds(15)),
        attempts: 3,
        reason: "max_attempts_exceeded".to_string(),
    }];

    // Act
    let analysis = analyze_queue(&queues, &[], &dead_letters, now);
    let hotspot = analysis.hotspots.first().expect("queue hotspot");

    // Assert
    assert_eq!(
        hotspot.hotspot.snapshot.current_stage,
        "dead_letter_pressure"
    );
    assert_eq!(
        hotspot.hotspot.snapshot.diagnosis_label(),
        DiagnosisLabel::DeadLetterPressure
    );
    assert_eq!(hotspot.hotspot.dead_letters, Some(2));
    let other = &analysis.hotspots[1].hotspot;
    assert_eq!(other.family, Some(2));
    assert_eq!(other.dead_letters, Some(0));
    for scored in &analysis.hotspots {
        let hints = &scored.hotspot.snapshot.explanation_hints;
        assert!(!hints
            .iter()
            .any(|hint| hint.contains("transition") || hint.contains("rejection")));
    }
}

#[test]
fn should_not_classify_stream_latency_as_pressure_when_watermarks_are_caught_up() {
    // Arrange
    let streams = vec![StreamInfo {
        route_family: 1,
        realm: "prod".to_string(),
        area: "events".to_string(),
        resource: "orders".to_string(),
        committed_event_count: 1224,
        offset: 1223,
        watermark: 1223,
        size_bytes: 8192,
        sessions_active: 0,
        subscriptions_active: 0,
    }];
    let latency_buckets = StreamLatencyBuckets {
        under_100ms: 1650,
        under_500ms: 810,
        ..StreamLatencyBuckets::default()
    };

    // Act
    let analysis = analyze_stream(&streams, latency_buckets, UtcDateTime::now());

    // Assert
    assert!(analysis.hotspots.is_empty());
    assert!(analysis.diagnostics.snapshot.is_healthy());
    assert_eq!(
        analysis.diagnostics.snapshot.severity,
        DiagnosticSeverity::Informational
    );
    assert_eq!(analysis.diagnostics.snapshot.likely_bottleneck, None);
}

#[test]
fn should_classify_rpc_worker_starvation() {
    // Arrange
    let snapshot = rpc_operation_diagnostics(0, 3, None);

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert_eq!(snapshot.current_stage, "worker_starvation");
    assert_eq!(diagnosis_label, DiagnosisLabel::WorkerStarvation);
    assert_eq!(snapshot.severity, DiagnosticSeverity::High);
}

#[test]
fn should_summarize_rpc_worker_latency_buckets() {
    // Arrange
    let workers = [
        RpcWorker {
            route_family: 1,
            session_id: "9001".to_string(),
            realm: "prod".to_string(),
            route: "rpc://prod/api/users/get".to_string(),
            registered_at: "2026-03-14T12:00:00Z".to_string(),
            requests_handled: 12,
            average_latency_ms: 4.5,
        },
        RpcWorker {
            route_family: 1,
            session_id: "9002".to_string(),
            realm: "prod".to_string(),
            route: "rpc://prod/api/users/get".to_string(),
            registered_at: "2026-03-14T12:00:01Z".to_string(),
            requests_handled: 13,
            average_latency_ms: 22.0,
        },
        RpcWorker {
            route_family: 1,
            session_id: "9003".to_string(),
            realm: "prod".to_string(),
            route: "rpc://prod/api/users/get".to_string(),
            registered_at: "2026-03-14T12:00:02Z".to_string(),
            requests_handled: 14,
            average_latency_ms: 63.0,
        },
        RpcWorker {
            route_family: 1,
            session_id: "9004".to_string(),
            realm: "prod".to_string(),
            route: "rpc://prod/api/users/get".to_string(),
            registered_at: "2026-03-14T12:00:03Z".to_string(),
            requests_handled: 15,
            average_latency_ms: 125.0,
        },
    ];

    // Act
    let summary = summarize_rpc_worker_latency(workers.iter());

    // Assert
    assert!((summary.slowest_worker_average_latency_ms - 125.0).abs() < f64::EPSILON);
    assert_eq!(summary.worker_latency_buckets.under_5ms, 1);
    assert_eq!(summary.worker_latency_buckets.under_25ms, 1);
    assert_eq!(summary.worker_latency_buckets.under_100ms, 1);
    assert_eq!(summary.worker_latency_buckets.over_100ms, 1);
}

#[test]
fn should_classify_rpc_worker_latency_pressure() {
    // Arrange
    let snapshot = rpc_operation_diagnostics(3, 0, Some(180.0));

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert_eq!(snapshot.current_stage, "throughput");
    assert_eq!(diagnosis_label, DiagnosisLabel::Throughput);
    assert_eq!(snapshot.severity, DiagnosticSeverity::Medium);
    assert_eq!(
        snapshot.likely_bottleneck.as_deref(),
        Some("slow worker latency")
    );
    assert!(snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint.contains("slowest worker average latency is 180.0ms")));
}

#[test]
fn should_classify_rpc_data_loss_risk() {
    // Arrange
    let now = UtcDateTime::now();

    // Act
    let analysis = analyze_rpc(&[], &[], 0, 0, 0, 0, 3, 2, now);
    let hotspot = analysis.hotspots.first().expect("rpc hotspot");

    // Assert
    assert_eq!(hotspot.hotspot.snapshot.current_stage, "data_loss_risk");
    assert_eq!(
        hotspot.hotspot.snapshot.diagnosis_label(),
        DiagnosisLabel::DataLossRisk
    );
    assert_eq!(
        hotspot.hotspot.snapshot.likely_bottleneck.as_deref(),
        Some("missing pending response")
    );
    assert_eq!(hotspot.hotspot.snapshot.severity, DiagnosticSeverity::High);
    assert!(hotspot
        .hotspot
        .snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint.contains("no pending request state")));
}

#[test]
fn should_not_classify_expected_closed_caller_responses_as_data_loss() {
    // Arrange
    let now = UtcDateTime::now();

    // Act
    let analysis = analyze_rpc(&[], &[], 0, 0, 0, 0, 3, 0, now);

    // Assert
    assert!(analysis.hotspots.is_empty());
}

#[test]
fn should_classify_lease_contention() {
    // Arrange
    let snapshot = lease_resource_diagnostics(1, Some(120), 0);

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert_eq!(snapshot.current_stage, "contention");
    assert_eq!(diagnosis_label, DiagnosisLabel::Contention);
    assert_eq!(snapshot.severity, DiagnosticSeverity::Low);
}

#[test]
fn should_not_classify_renewals_alone_as_lease_churn() {
    // Arrange: a single lease with renewals is normal renewal activity, not
    // ownership churn — renewal keeps the same owner and fencing token.
    let snapshot = lease_resource_diagnostics(1, Some(120), 3);

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert_eq!(snapshot.current_stage, "contention");
    assert_eq!(diagnosis_label, DiagnosisLabel::Contention);
    assert_eq!(snapshot.severity, DiagnosticSeverity::Low);
    assert_eq!(
        snapshot.likely_bottleneck.as_deref(),
        Some("lease ownership")
    );
    assert_eq!(snapshot.trend, DiagnosticTrend::Steady);
    assert!(snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint.contains("renewals recorded")));
}

#[test]
fn should_not_rank_lease_hotspot_as_churn_when_only_renewals_present() {
    // Arrange: one actively renewed lease is not ownership churn — churn is
    // a transfer to a genuinely different owner, not renewal by the holder.
    let now = UtcDateTime::now();
    let leases = vec![LeaseInfo {
        route_family: 1,
        realm: "prod".to_string(),
        area: "locks".to_string(),
        resource: "cache".to_string(),
        owner_id: String::new(),
        owner_session_id: "session-1".to_string(),
        acquired_at: rfc3339(now - SignedDuration::seconds(40)),
        expires_at: rfc3339(now + SignedDuration::seconds(50)),
        renewals: 4,
        fencing_token: 11,
    }];

    // Act
    let analysis = analyze_lease(&leases, now);
    let hotspot = analysis.hotspots.first().expect("lease hotspot");

    // Assert
    assert_eq!(analysis.diagnostics.snapshot.current_stage, "contention");
    assert_eq!(
        hotspot.hotspot.snapshot.likely_bottleneck.as_deref(),
        Some("lease ownership")
    );
    assert_eq!(hotspot.hotspot.snapshot.trend, DiagnosticTrend::Steady);
    assert_eq!(hotspot.hotspot.snapshot.severity, DiagnosticSeverity::Low);
}

#[test]
fn should_classify_schedule_stale_handoff() {
    // Arrange
    let now = UtcDateTime::now();
    let snapshot = schedule_resource_diagnostics(
        true,
        Some(&rfc3339(now - SignedDuration::seconds(45))),
        Some(&rfc3339(now - SignedDuration::seconds(90))),
        4,
    );

    // Act
    let diagnosis_label = snapshot.diagnosis_label();

    // Assert
    assert_eq!(snapshot.current_stage, "stale_handoff");
    assert_eq!(diagnosis_label, DiagnosisLabel::StaleHandoff);
    assert_eq!(snapshot.severity, DiagnosticSeverity::High);
}

#[test]
fn should_classify_notice_route_concentration() {
    // Arrange
    let now = UtcDateTime::now();
    let subscriptions = vec![
        NoticeSubscription {
            route_family: 1,
            subscription_id: 1,
            session_id: "sub-1".to_string(),
            realm: "prod".to_string(),
            pattern: "notice://prod/events/orders/created".to_string(),
            created_at: rfc3339(now - SignedDuration::seconds(5)),
            notifications_received: 3,
        },
        NoticeSubscription {
            route_family: 1,
            subscription_id: 2,
            session_id: "sub-2".to_string(),
            realm: "prod".to_string(),
            pattern: "notice://prod/events/orders/created".to_string(),
            created_at: rfc3339(now - SignedDuration::seconds(3)),
            notifications_received: 1,
        },
        NoticeSubscription {
            route_family: 1,
            subscription_id: 3,
            session_id: "sub-3".to_string(),
            realm: "prod".to_string(),
            pattern: "notice://prod/events/orders/updated".to_string(),
            created_at: rfc3339(now - SignedDuration::seconds(2)),
            notifications_received: 0,
        },
    ];
    let routes = vec![
        NoticeRouteInfo {
            route_family: 1,
            route: "notice://prod/events/orders/created".to_string(),
            subscribers: 2,
            publishes_total: 0,
            publishes_per_minute: 0.0,
        },
        NoticeRouteInfo {
            route_family: 1,
            route: "notice://prod/events/orders/updated".to_string(),
            subscribers: 1,
            publishes_total: 0,
            publishes_per_minute: 0.0,
        },
    ];

    // Act
    let analysis = analyze_notice(&subscriptions, &routes, now);

    // Assert
    assert_eq!(analysis.diagnostics.snapshot.current_stage, "throughput");
    assert_eq!(
        analysis.diagnostics.snapshot.likely_bottleneck.as_deref(),
        Some("route concentration")
    );
    assert_eq!(
        analysis.diagnostics.snapshot.severity,
        DiagnosticSeverity::Medium
    );
    assert_eq!(analysis.hotspots.len(), 1);
}

#[test]
fn should_rank_schedule_with_pending_claim_pressure() {
    // Arrange
    let now = UtcDateTime::now();
    let schedules = vec![ScheduleInfo {
        route_family: 1,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: "billing".to_string(),
        operation: "send".to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
        next_run: rfc3339(now - SignedDuration::seconds(45)),
        last_run: Some(rfc3339(now - SignedDuration::seconds(90))),
        executions_total: 7,
        enabled: true,
    }];

    let claim = |fire_ms: u64| crate::control::admin::SchedulePendingClaimInfo {
        route_family: 1,
        route: "schedule://prod/jobs/billing/send".to_string(),
        delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
        fire_ms,
        claimed_at_ms: u64::try_from(epoch_ms(now)).expect("time") - 45_000,
    };

    // Act
    let analysis = analyze_schedule(
        &schedules,
        &[claim(1), claim(2)],
        ScheduleLatencyBuckets::default(),
        0,
        1,
        0,
        now,
    );
    let hotspot = analysis.hotspots.first().expect("schedule hotspot");

    // Assert
    assert_eq!(hotspot.hotspot.snapshot.current_stage, "stale_handoff");
    assert_eq!(
        hotspot.hotspot.snapshot.diagnosis_label(),
        DiagnosisLabel::StaleHandoff
    );
    assert_eq!(hotspot.hotspot.backlog, Some(2));
    assert_eq!(hotspot.hotspot.snapshot.age_seconds, Some(45));
    assert!(hotspot
        .hotspot
        .snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint.contains("pending fire claim")));
}

#[test]
fn should_classify_schedule_latency_pressure() {
    // Arrange
    let now = UtcDateTime::now();
    let schedules = vec![ScheduleInfo {
        route_family: 1,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: "billing".to_string(),
        operation: "send".to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
        next_run: rfc3339(now + SignedDuration::seconds(30)),
        last_run: Some(rfc3339(now - SignedDuration::seconds(60))),
        executions_total: 7,
        enabled: true,
    }];
    let request_latency_buckets = ScheduleLatencyBuckets {
        under_1ms: 10,
        under_500ms: 40,
        ..Default::default()
    };

    // Act
    let analysis = analyze_schedule(&schedules, &[], request_latency_buckets, 0, 0, 0, now);
    let hotspot = analysis.hotspots.first().expect("schedule hotspot");

    // Assert
    assert_eq!(hotspot.hotspot.snapshot.current_stage, "throughput");
    assert_eq!(
        hotspot.hotspot.snapshot.likely_bottleneck.as_deref(),
        Some("schedule latency")
    );
    assert_eq!(hotspot.hotspot.snapshot.severity, DiagnosticSeverity::High);
    assert!(hotspot
        .hotspot
        .snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint.contains("schedule request latency tail")));
}

#[test]
fn should_summarize_incident_given_hotspot() {
    // Arrange
    let hotspot = DiagnosticHotspot {
        domain: "queue".to_string(),
        realm: Some("prod".to_string()),
        area: Some("jobs".to_string()),
        resource: Some("worker".to_string()),
        operation: None,
        family: Some(1),
        backlog: Some(6),
        inflight: Some(2),
        ready: Some(4),
        delayed: Some(2),
        dead_letters: Some(0),
        workers: None,
        subscriptions: None,
        owner_session: None,
        worker_session: None,
        snapshot: queue_resource_diagnostics(4, 2, 1, 0, 45, QueueAgeBuckets::default()),
    };

    // Act
    let summary = summarize_incident(Some(&hotspot));

    // Assert
    assert_eq!(summary.status, IncidentStatus::Degraded);
    assert!(summary.title.contains("backlog growth"));
    assert!(summary.explanation.contains("Backlog is growing"));
    assert_eq!(
        summary.recommended_next_query.as_deref(),
        Some("/api/v1/1/queue/realms/prod/areas/jobs/resources/worker")
    );
}

#[test]
fn should_summarize_incident_given_broker_hotspot() {
    // Arrange
    let hotspot = DiagnosticHotspot {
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
        snapshot: DiagnosticSnapshot::with_stage(DiagnosticSnapshotInput {
            current_stage: DiagnosisLabel::Throughput,
            trend: DiagnosticTrend::Growing,
            severity: DiagnosticSeverity::Medium,
            likely_bottleneck: Some("router saturation".to_string()),
            last_changed_at: None,
            last_success_at: None,
            last_failure_at: None,
            age_seconds: None,
            recent_transition_count: 0,
            failure_count: 0,
            contention_count: 0,
            waiter_count: 0,
            explanation_hints: vec!["5 router mailbox saturation event(s)".to_string()],
        }),
    };

    // Act
    let summary = summarize_incident(Some(&hotspot));

    // Assert
    assert_eq!(summary.status, IncidentStatus::Degraded);
    assert!(summary.title.contains("broker scope"));
    assert_eq!(
        summary.likely_bottleneck.as_deref(),
        Some("router saturation")
    );
    assert_eq!(
        summary.recommended_next_query.as_deref(),
        Some("/api/v1/stats")
    );
    assert_eq!(summary.suggested_next_queries.len(), 2);
    assert_eq!(
        summary.suggested_next_queries[1].endpoint,
        "/api/v1/all/metrics"
    );
}

#[test]
fn should_report_rpc_response_loss_as_ephemeral_not_durable() {
    // Arrange
    // RPC holds no durable state: a lost response is in-flight work dropped
    // under transport backpressure. Calling it a "durability gap" and warning
    // about "durable-state loss" sends an operator hunting for storage
    // corruption that cannot exist.
    let label = DiagnosisLabel::DataLossRisk;

    // Act
    let hints = crate::api::admin::troubleshooting::model::canonical_explanation_hints(
        label,
        vec![super::analysis_queue_rpc::RPC_RESPONSE_LOSS_HINT.to_string()],
    );

    // Assert
    let joined = hints.join(" | ");
    assert!(
        hints
            .iter()
            .any(|hint| hint.contains("Ephemeral RPC response loss")),
        "expected an ephemeral RPC explanation, got {joined}"
    );
    assert!(
        !joined.contains("durable-state loss"),
        "must not claim durable-state loss for an ephemeral domain: {joined}"
    );
}

#[test]
fn should_classify_rpc_transport_backpressure() {
    // Arrange
    // request_timeouts_total + backpressure_rejects_total was computed as
    // `transport_pressure` and then used only in a hint string, so a broker
    // shedding load under transport saturation still reported healthy with a
    // zero failure count.
    let now = UtcDateTime::now();

    // Act
    let analysis = analyze_rpc(&[], &[], 4, 7, 0, 0, 0, 0, now);
    let hotspot = analysis.hotspots.first().expect("rpc hotspot");

    // Assert
    assert_eq!(
        hotspot.hotspot.snapshot.diagnosis_label(),
        DiagnosisLabel::TransportBackpressure,
        "transport pressure must drive the diagnosis, not just a hint"
    );
    assert_eq!(
        hotspot.hotspot.snapshot.failure_count, 11,
        "timeouts and backpressure rejections must both be counted"
    );
    assert_ne!(
        hotspot.hotspot.snapshot.severity,
        DiagnosticSeverity::Informational
    );
}

/// A queue whose only messages are scheduled for later.
fn queue_with_scheduled_messages() -> QueueInfo {
    QueueInfo {
        family: 1,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: "worker".to_string(),
        subscriptions_active: 0,
        messages_ready: 0,
        messages_delayed: 3,
        messages_inflight: 0,
        messages_dead_lettered: 0,
        messages_total: 3,
        oldest_message_age_seconds: 0,
        oldest_backlog_age_seconds: 5,
        backlog_age_buckets: QueueAgeBuckets::default(),
        delay_age_buckets: QueueAgeBuckets::default(),
        enqueue_success_total: 3,
        complete_success_total: 0,
        in_rate_per_second: 0.0,
        out_rate_per_second: 0.0,
        status: "backlogged".to_string(),
    }
}

fn queue_timeline(queue: QueueInfo) -> String {
    let path = crate::api::admin::ResourcePath {
        realm: "prod",
        area: "jobs",
        resource: "worker",
    };
    let timeline = super::queue_resource_timeline(&[queue], &[], &[], &path, Some(1), 10);
    serde_json::to_string(&timeline).expect("timeline JSON")
}

#[test]
fn should_not_report_delayed_messages_as_dead_letters_in_the_queue_timeline() {
    // Arrange
    let queue = queue_with_scheduled_messages();

    // Act
    let view = queue_timeline(queue);

    // Assert
    assert!(view.contains("3 delayed"), "{view}");
    assert!(view.contains("0 dead-lettered"), "{view}");
    assert!(!view.contains("dead_letter_pressure"), "{view}");
}

#[test]
fn should_report_counted_dead_letters_without_rows_in_the_queue_timeline() {
    // Arrange
    let mut queue = queue_with_scheduled_messages();
    queue.messages_dead_lettered = 2;

    // Act
    let view = queue_timeline(queue);

    // Assert
    assert!(view.contains("2 dead-lettered"), "{view}");
}

#[test]
fn should_not_diagnose_scheduled_messages_as_worker_starvation() {
    // Arrange
    let (ready, delayed, inflight, dead_letters) = (0, 3, 0, 0);

    // Act
    let snapshot = queue_resource_diagnostics(
        ready,
        delayed,
        inflight,
        dead_letters,
        5,
        QueueAgeBuckets::default(),
    );

    // Assert
    assert_eq!(snapshot.current_stage, "healthy", "{snapshot:?}");
    assert!(snapshot
        .explanation_hints
        .iter()
        .any(|hint| hint == "3 delayed message(s)"));
}

#[test]
fn should_not_list_scheduled_messages_as_a_starved_hotspot() {
    // Arrange
    let queues = [queue_with_scheduled_messages()];

    // Act
    let analysis = analyze_queue(&queues, &[], &[], UtcDateTime::now());

    // Assert
    let starved = analysis
        .hotspots
        .iter()
        .filter(|scored| scored.hotspot.snapshot.current_stage == "worker_starvation")
        .count();
    assert_eq!(starved, 0);
}

#[test]
fn should_name_only_the_session_in_a_timeline_of_a_lease_without_an_owner_id() {
    // Arrange
    let lease = LeaseInfo::snapshot(
        1,
        "acme",
        "locks",
        "job",
        "7",
        "2026-07-31T12:00:00Z",
        "2036-07-31T12:00:00Z".to_string(),
        0,
        1,
    );
    let path = crate::api::admin::ResourcePath {
        realm: "acme",
        area: "locks",
        resource: "job",
    };

    // Act
    let timeline = crate::api::admin::troubleshooting::lease_resource_timeline(&[lease], &path, 10);

    // Assert
    assert!(
        timeline
            .events
            .iter()
            .any(|event| event.summary == "Lease owned by session 7 until 2036-07-31T12:00:00Z"),
        "{:?}",
        timeline
            .events
            .iter()
            .map(|event| &event.summary)
            .collect::<Vec<_>>()
    );
}

#[test]
fn should_percent_encode_names_in_an_inspection_hint() {
    // Arrange
    let hotspot = DiagnosticHotspot {
        domain: "queue".to_string(),
        realm: Some("prod east".to_string()),
        area: Some("jobs+more".to_string()),
        resource: Some("100%".to_string()),
        operation: None,
        family: Some(1),
        backlog: None,
        inflight: None,
        ready: None,
        delayed: None,
        dead_letters: None,
        workers: None,
        subscriptions: None,
        owner_session: None,
        worker_session: None,
        snapshot: DiagnosticSnapshot::healthy(),
    };

    // Act
    let endpoints: Vec<String> = hotspot
        .suggested_queries()
        .into_iter()
        .map(|query| query.endpoint)
        .collect();

    // Assert
    let resource = "/api/v1/1/queue/realms/prod%20east/areas/jobs%2Bmore/resources/100%25";
    assert_eq!(
        endpoints,
        [resource.to_string(), format!("{resource}/events")]
    );
}
