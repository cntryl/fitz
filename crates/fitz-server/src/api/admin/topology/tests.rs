use super::*;
use crate::api::admin::QueueAgeBuckets;
use crate::control::admin::{
    read_model::AdminReadModel, LeaseInfo, NoticeSubscription, QueueInflight, QueueInfo,
    QueueInfoSnapshot, RpcPendingRequest, RpcWorker, StreamInfo,
};
use crate::runtime::Router;
use fitz_queue::control::admin::QueueInflightSnapshot;
use fitz_stream::control::admin::StreamInfoSnapshot;
use std::sync::Arc;

fn runtime_with_identical_routes_in_two_families() -> Runtime {
    let model = AdminReadModel::new();
    model.replace_notice_subscriptions(
        (1..=2)
            .map(|family| {
                NoticeSubscription::snapshot(
                    family,
                    family,
                    family,
                    "acme",
                    "notice://acme/jobs/work".into(),
                    "2026-10-04T00:00:00Z",
                )
            })
            .collect(),
    );
    model.replace_rpc_workers(
        (1..=2)
            .map(|family| {
                RpcWorker::snapshot(
                    family,
                    family,
                    "acme",
                    "rpc://acme/jobs/work/run",
                    "2026-10-04T00:00:00Z",
                    0,
                    0.0,
                )
            })
            .collect(),
    );
    model.replace_rpc_pending(
        (1..=2)
            .map(|family| {
                RpcPendingRequest::snapshot(
                    family,
                    &format!("pending-{family}"),
                    "rpc://acme/jobs/work/run",
                    "2026-10-04T00:00:00Z",
                    0,
                    Some(family.to_string()),
                )
            })
            .collect(),
    );
    Runtime::with_admin_read_model(Arc::new(Router::new()), model)
}

fn connections_for(
    model: Arc<AdminReadModel>,
    kind: types::TopologyConnectionKind,
) -> Vec<types::TopologyConnection> {
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    build_messaging_topology(&runtime)
        .connections
        .items
        .into_iter()
        .filter(|item| item.kind == kind)
        .collect()
}

#[test]
fn should_distinguish_lease_owners_on_the_same_route_in_two_families() {
    // Arrange
    let model = AdminReadModel::new();
    let lease = |family: u64| {
        LeaseInfo::snapshot(
            family,
            "acme",
            "jobs",
            "work",
            &family.to_string(),
            "2026-10-04T00:00:00Z",
            "2036-10-04T00:00:00Z".to_string(),
            0,
            1,
        )
    };
    model.replace_leases(vec![lease(1), lease(2)]);

    // Act
    let owners = connections_for(model, types::TopologyConnectionKind::LeaseOwner);

    // Assert
    assert_eq!(owners.len(), 2);
    assert_ne!(owners[0].id, owners[1].id);
}

#[test]
fn should_distinguish_stream_append_connections_and_targets_across_families() {
    // Arrange
    let model = AdminReadModel::new();
    let stream = |route_family| {
        StreamInfo::snapshot(StreamInfoSnapshot {
            route_family,
            realm: "acme",
            area: "jobs",
            resource: "work",
            committed_event_count: 0,
            offset: 0,
            watermark: 0,
            size_bytes: 0,
            sessions_active: 1,
        })
    };
    model.replace_streams(vec![stream(1), stream(2)]);

    // Act
    let appends = connections_for(model, types::TopologyConnectionKind::StreamAppendActivity);

    // Assert
    assert_eq!(appends.len(), 2);
    assert_ne!(appends[0].id, appends[1].id);
    assert_ne!(appends[0].target, appends[1].target);
}

#[test]
fn should_distinguish_pending_rpc_calls_with_the_same_correlation_in_two_families() {
    // Arrange
    let model = AdminReadModel::new();
    let pending = |family| {
        RpcPendingRequest::snapshot(
            family,
            &"same-call",
            "rpc://acme/jobs/work/run",
            "2026-10-04T00:00:00Z",
            0,
            None,
        )
    };
    model.replace_rpc_pending(vec![pending(1), pending(2)]);

    // Act
    let calls = connections_for(model, types::TopologyConnectionKind::RpcPendingAssignment);

    // Assert
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0].id, calls[1].id);
    assert_ne!(calls[0].target, calls[1].target);
}

#[test]
fn should_distinguish_inflight_messages_with_the_same_id_in_two_queues() {
    // Arrange
    let model = AdminReadModel::new();
    let message = |resource, session_id| {
        QueueInflight::snapshot(&QueueInflightSnapshot {
            family: 1,
            realm: "acme",
            area: "jobs",
            resource,
            message_id: 1,
            inflight_token: 1,
            session_id: Some(session_id),
            expires_at: "2036-10-04T00:00:00Z",
            attempts: 1,
        })
    };
    model.replace_queue_inflight(vec![message("email", 1), message("sms", 2)]);

    // Act
    let messages = connections_for(model, types::TopologyConnectionKind::QueueInflightConsumer);

    // Assert
    assert_eq!(messages.len(), 2);
    assert_ne!(messages[0].id, messages[1].id);
}

#[test]
fn should_preserve_global_rest_topology_scope_consistency() {
    // Arrange
    let runtime = runtime_with_identical_routes_in_two_families();

    // Act
    let topology = build_messaging_topology(&runtime);

    // Assert
    for connection in topology.connections.items.iter().filter(|item| {
        matches!(
            item.kind,
            types::TopologyConnectionKind::NoticeSubscription
                | types::TopologyConnectionKind::RpcWorker
                | types::TopologyConnectionKind::RpcPendingAssignment
        )
    }) {
        assert_eq!(connection.scope.route_family, None);
        assert_eq!(connection.scope.realm.as_deref(), Some("acme"));
    }
    for lane in topology
        .lanes
        .iter()
        .filter(|lane| matches!(lane.id.as_str(), "notice" | "rpc"))
    {
        assert_eq!(lane.top_scoped_resources.len(), 1);
        assert_eq!(lane.top_scoped_resources[0].scope.route_family, None);
    }
}

#[test]
fn should_keep_route_families_distinct_in_all_family_mcp_topology() {
    // Arrange
    let runtime = runtime_with_identical_routes_in_two_families();

    // Act
    let topology = mcp_topology_value(&runtime, None);

    // Assert
    for lane in topology["lanes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|lane| matches!(lane["id"].as_str(), Some("notice" | "rpc")))
    {
        let resources = lane["top_scoped_resources"].as_array().unwrap();
        assert_eq!(resources.len(), 2);
        assert_eq!(resources[0]["scope"]["route_family"], 1);
        assert_eq!(resources[1]["scope"]["route_family"], 2);
        assert_ne!(resources[0]["id"], resources[1]["id"]);
    }
}

#[test]
fn should_preserve_selected_family_topology_scope_consistency() {
    // Arrange
    let runtime = runtime_with_identical_routes_in_two_families();

    // Act
    let topology = build_family_topology(&runtime, 1);

    // Assert
    assert_eq!(topology.connections.items.len(), 3);
    assert!(topology
        .connections
        .items
        .iter()
        .all(|connection| connection.scope.route_family == Some(1)));
    for lane in topology
        .lanes
        .iter()
        .filter(|lane| matches!(lane.id.as_str(), "notice" | "rpc"))
    {
        assert_eq!(lane.top_scoped_resources.len(), 1);
        assert_eq!(lane.top_scoped_resources[0].scope.route_family, Some(1));
    }
}

#[test]
fn should_collect_family_topology_before_applying_connection_limit() {
    // Arrange
    let model = AdminReadModel::new();
    let mut workers = (0..300)
        .map(|id| {
            RpcWorker::snapshot(
                2,
                id,
                "other",
                "rpc://other/app/work/run",
                "2026-10-04T00:00:00Z",
                0,
                0.0,
            )
        })
        .collect::<Vec<_>>();
    workers.push(RpcWorker::snapshot(
        1,
        301,
        "acme",
        "rpc://acme/app/work/run",
        "2026-10-04T00:00:00Z",
        0,
        0.0,
    ));
    model.replace_rpc_workers(workers);
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let topology = build_family_topology(&runtime, 1);

    // Assert
    assert!(topology
        .connections
        .items
        .iter()
        .any(|item| item.scope.route_family == Some(1)));
    assert!(topology
        .connections
        .items
        .iter()
        .all(|item| item.scope.route_family == Some(1)));
}

#[test]
fn should_bound_selected_family_topology_snapshot_before_building_connections() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_workers(
        (0..700)
            .map(|id| {
                RpcWorker::snapshot(
                    1,
                    id,
                    "acme",
                    &format!("rpc://acme/app/work-{id}/run"),
                    "2026-10-04T00:00:00Z",
                    0,
                    0.0,
                )
            })
            .collect(),
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let snapshot = family_topology_snapshot(&runtime, 1);

    // Assert
    assert_eq!(snapshot.rpc_workers.len(), 512);
    assert!(snapshot.truncated);
    assert!(snapshot
        .rpc_workers
        .iter()
        .all(|worker| worker.route_family == 1));
}

#[test]
fn should_bound_global_topology_projection_snapshot() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_workers(
        (0..700)
            .map(|id| {
                RpcWorker::snapshot(
                    1,
                    id,
                    "acme",
                    &format!("rpc://acme/app/work-{id}/run"),
                    "2026-10-04T00:00:00Z",
                    0,
                    0.0,
                )
            })
            .collect(),
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let topology = build_messaging_topology(&runtime);

    // Assert
    assert!(topology.connections.truncated);
    let rpc = topology.lanes.iter().find(|lane| lane.id == "rpc").unwrap();
    assert_eq!(rpc.consumers, 512);
}

#[test]
fn should_name_a_recent_schedule_failure_next_to_the_lane_it_marks() {
    // Arrange
    let runtime = Runtime::with_test_domains_for_tests();
    // Other tests raise the process-wide counters, such as the Schedule request
    // latency. Only what grows from here on is recent.
    *runtime.pressure_history.lock() =
        crate::api::admin::troubleshooting::PressureHistory::without_samples();
    runtime.observe_pressure(std::time::Instant::now());
    // The Schedule domain counts an event of another family as a notify failure.
    runtime
        .router()
        .route(crate::runtime::Envelope::new(
            crate::runtime::routing::RouteAddress::new(
                crate::runtime::routing::RouteFamily::new(1),
                crate::runtime::routing::Route::new("schedule://events/test"),
            ),
            crate::runtime::DomainPublishEvent::new(
                crate::runtime::routing::RouteFamily::new(2),
                crate::runtime::routing::Route::new("schedule://acme/jobs/report/run"),
                bytes::Bytes::new(),
            ),
        ))
        .expect("deliver schedule event");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while runtime.schedule_notify_failures() == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    runtime.admin_read_model().replace_schedules(vec![
        crate::control::admin::ScheduleInfo::enabled_snapshot(
            1,
            "acme".into(),
            "jobs".into(),
            "report".into(),
            "run".into(),
            "0 * * * *".into(),
            "2999-01-01T00:00:00Z",
        ),
    ]);

    // Act
    let topology = mcp_topology_value(&runtime, None);

    // Assert
    let schedule_lane = topology["lanes"]
        .as_array()
        .expect("lanes")
        .iter()
        .find(|lane| lane["id"] == "schedule")
        .expect("schedule lane");
    assert_eq!(schedule_lane["state"], "pressure");
    assert!(topology["diagnostics"]["hotspots"]
        .as_array()
        .expect("hotspots")
        .iter()
        .any(|hotspot| hotspot["likely_bottleneck"] == "schedule failure"));
}

#[test]
fn should_mark_the_queue_lane_for_a_backlog_beyond_the_page() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let message_id = fixture.seed_queue_dead_letter("operations", "jobs", "dispatch");
    let runtime = fixture.runtime();
    assert!(runtime
        .queue_replay_dead_letter(
            crate::runtime::routing::RouteFamily::new(1),
            "operations",
            "jobs",
            "dispatch",
            message_id.as_u64(),
        )
        .expect("replay the dead letter"));
    // Pages without rows: the queue is beyond them.
    let snapshot = runtime.refreshed_admin_snapshot(None, 0);

    // Act
    let topology = build_snapshot_topology(&runtime, &snapshot, None, false, false);

    // Assert
    let lanes = serde_json::to_value(&topology.lanes).expect("lanes JSON");
    assert_eq!(lanes[0]["id"], "queue");
    assert_ne!(lanes[0]["state"], "quiet");
}

#[test]
fn should_list_a_queue_lane_count_as_incomplete_without_published_counts() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queues(
        (0..=SNAPSHOT_COLLECTION_LIMIT)
            .map(|id| {
                QueueInfo::snapshot(&QueueInfoSnapshot {
                    family: 1,
                    realm: "acme",
                    area: "billing",
                    resource: &format!("invoices-{id}"),
                    subscriptions_active: 0,
                    messages_ready: usize::from(id == SNAPSHOT_COLLECTION_LIMIT),
                    messages_delayed: 0,
                    messages_inflight: 0,
                    messages_dead_lettered: 0,
                    messages_total: 1,
                    oldest_message_age_seconds: 0,
                    oldest_backlog_age_seconds: 0,
                    backlog_age_buckets: QueueAgeBuckets::default(),
                    delay_age_buckets: QueueAgeBuckets::default(),
                    enqueue_success_total: 0,
                    complete_success_total: 0,
                    in_rate_per_second: 0.0,
                    out_rate_per_second: 0.0,
                })
            })
            .collect(),
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let topology = build_messaging_topology(&runtime);

    // Assert
    let ready = "/lanes/0/counters/0/value".to_string();
    assert!(topology.unavailable_fields.contains(&ready));
}

#[test]
fn should_mark_the_queue_lane_of_a_family_for_a_backlog_beyond_the_page() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let message_id = fixture.seed_queue_dead_letter("operations", "jobs", "dispatch");
    let runtime = fixture.runtime();
    assert!(runtime
        .queue_replay_dead_letter(
            crate::runtime::routing::RouteFamily::new(1),
            "operations",
            "jobs",
            "dispatch",
            message_id.as_u64(),
        )
        .expect("replay the dead letter"));
    // Pages without rows: the queue is beyond them.
    let snapshot = runtime.refreshed_admin_snapshot(Some(1), 0);

    // Act
    let topology = build_snapshot_topology(&runtime, &snapshot, Some(1), true, false);

    // Assert
    let lanes = serde_json::to_value(&topology.lanes).expect("lanes JSON");
    assert_eq!(lanes[0]["id"], "queue");
    assert_ne!(lanes[0]["state"], "quiet");
}
