use super::build_bounded_global_stats;
use crate::api::admin::QueueAgeBuckets;
use crate::boot::Runtime;
use crate::control::admin::read_model::{AdminReadModel, AdminSnapshot, CutPage};
use crate::control::admin::NoticeSubscription;
use crate::control::admin::RpcWorker;
use crate::control::admin::{QueueInfo, QueueInfoSnapshot};
use crate::runtime::routing::RouteFamily;
use crate::runtime::Router;
use crate::session::{
    NewSessionConfig, Session, SessionMetadata, SessionPermissions, TransportKind,
};
use std::sync::Arc;

#[test]
fn should_build_global_subscription_count_from_bounded_projection() {
    // Arrange
    let read_model = AdminReadModel::new();
    read_model.replace_notice_subscriptions(
        (0..513)
            .map(|id| {
                NoticeSubscription::snapshot(
                    1,
                    id,
                    id,
                    "acme",
                    format!("notice://acme/jobs/job-{id}"),
                    "2026-10-04T00:00:00Z",
                )
            })
            .collect(),
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), read_model);
    let snapshot = runtime.admin_read_model().bounded_snapshot(None, 2);

    // Act
    let stats = build_bounded_global_stats(&runtime, &snapshot);

    // Assert
    assert!(snapshot.truncated);
    assert_eq!(stats.domains.notice.subscriptions_active, 2);
    assert_eq!(stats.broker.realms, ["acme"]);
}

#[test]
fn should_report_fresh_queue_counts_in_family_stats_without_an_intervening_list_call() {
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
        .unwrap());

    // Act
    let stats = super::build_family_stats(&runtime, 1);

    // Assert
    assert_eq!(stats.domains.queue.messages_ready, 1);
    assert_eq!(stats.domains.queue.messages_dead_lettered, 0);
}

#[test]
fn should_bound_family_stats_projection_snapshot() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_workers(
        (0..300)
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
    let stats = super::build_family_stats(&runtime, 1);

    // Assert
    assert_eq!(stats.domains.rpc.workers_registered, 100);
}

#[test]
fn should_list_each_family_stat_that_is_not_measured() {
    // Arrange
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new());

    // Act
    let stats = serde_json::to_value(super::build_family_stats(&runtime, 1)).expect("stats");

    // Assert
    let pointers = stats["unavailable_fields"].as_array().expect("pointers");
    assert!(pointers.contains(&serde_json::json!("/domains/kv/commits_failed_total")));
    for pointer in pointers {
        let pointer = pointer.as_str().expect("pointer");
        assert!(stats.pointer(pointer).is_some(), "{pointer}");
    }
}

#[test]
fn should_report_the_lease_waiters_of_the_family_in_its_stats() {
    // Arrange
    let model = AdminReadModel::new();
    model.lease.set_lease_family_waiter_count(1, 2);
    model.lease.set_lease_family_waiter_count(2, 7);
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let stats = super::build_family_stats(&runtime, 1);

    // Assert
    assert_eq!(stats.domains.lease.waiter_depth, 2);
}

#[test]
fn should_say_in_broker_stats_that_a_queue_family_has_failed() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let runtime = fixture.runtime();
    runtime.panic_queue_actor_for_failpoint();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);

    // Act
    let mut stage = String::new();
    while stage != "worker_starvation" && std::time::Instant::now() < deadline {
        let stats = super::build_global_stats(&runtime);
        stage = stats.domains.queue.diagnostics.snapshot.current_stage;
    }

    // Assert
    assert_eq!(stage, "worker_starvation");
}

/// Family stats once they say that a family of the domain has failed.
fn family_stats_after_failure(
    runtime: &Runtime,
    stage: impl Fn(&super::GlobalStats) -> &str,
) -> super::GlobalStats {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let stats = super::build_family_stats(runtime, 1);
        if stage(&stats) == "worker_starvation" {
            return stats;
        }
        assert!(std::time::Instant::now() < deadline, "family did not fail");
    }
}

#[test]
fn should_list_the_messages_of_a_failed_queue_family_as_unknown() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let runtime = fixture.runtime();
    runtime.panic_queue_actor_for_failpoint();

    // Act
    let stats = family_stats_after_failure(&runtime, |stats| {
        &stats.domains.queue.diagnostics.snapshot.current_stage
    });

    // Assert
    let pointer = "/domains/queue/messages_ready".to_string();
    assert!(stats.unavailable_fields.contains(&pointer));
}

#[test]
fn should_list_the_pending_claims_of_a_failed_schedule_family_as_unknown() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let runtime = fixture.runtime();
    let pointer = "/domains/schedule/pending_fire_claims".to_string();
    let healthy = super::build_family_stats(&runtime, 1);
    assert!(!healthy.unavailable_fields.contains(&pointer));
    runtime.panic_schedule_actor_for_failpoint();

    // Act
    let stats = family_stats_after_failure(&runtime, |stats| {
        &stats.domains.schedule.diagnostics.snapshot.current_stage
    });

    // Assert
    assert!(stats.unavailable_fields.contains(&pointer));
}

#[test]
fn should_point_each_unknown_value_of_a_failed_family_at_a_stat() {
    // Arrange
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new());
    let stats = serde_json::to_value(super::build_family_stats(&runtime, 1)).expect("stats");

    // Act
    let missing = super::family::FAILED_FAMILY_UNKNOWN
        .iter()
        .flat_map(|(_, object, fields)| fields.iter().map(move |field| format!("{object}/{field}")))
        .filter(|pointer| stats.pointer(pointer).is_none())
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(missing, Vec::<String>::new());
}

#[test]
fn should_keep_a_stale_handoff_visible_beside_an_unpublished_family() {
    // Arrange
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new());
    let mut snapshot = super::build_global_stats(&runtime)
        .domains
        .schedule
        .diagnostics
        .snapshot;
    snapshot.current_stage = "stale_handoff".to_string();
    snapshot.severity = crate::api::admin::troubleshooting::DiagnosticSeverity::High;
    snapshot.explanation_hints = vec!["a handoff is stale".to_string()];

    // Act
    super::family::note_unpublished_families(&mut snapshot, &[2]);

    // Assert
    let hints = snapshot.explanation_hints.join("; ");
    assert_eq!(
        (
            snapshot.current_stage.as_str(),
            snapshot.severity,
            hints.contains("a handoff is stale"),
            hints.contains("route family 2 has not published"),
        ),
        (
            "stale_handoff",
            crate::api::admin::troubleshooting::DiagnosticSeverity::High,
            true,
            true,
        )
    );
}

#[test]
fn should_keep_a_known_label_while_a_family_is_loading() {
    // Arrange
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new());
    let mut snapshot = super::build_global_stats(&runtime)
        .domains
        .schedule
        .diagnostics
        .snapshot;

    // Act
    super::family::note_unpublished_families(&mut snapshot, &[2]);

    // Assert
    assert_eq!(
        (
            snapshot.current_stage.as_str(),
            snapshot.likely_bottleneck.as_deref(),
        ),
        ("healthy", Some("a route family is still loading"))
    );
}

fn runtime_with_family_one_sessions(count: u64) -> Runtime {
    let model = AdminReadModel::new();
    for session_id in 1..=count {
        let config = NewSessionConfig::unauthenticated(
            TransportKind::Tcp,
            None,
            SessionPermissions::empty(),
            SessionMetadata::new(),
            1,
            None,
            RouteFamily::new(1),
        );
        model.record_session_open(&Session::new(session_id, config).info());
    }
    Runtime::with_admin_read_model(Arc::new(Router::new()), model)
}

#[test]
fn should_count_every_session_of_a_family_in_its_stats() {
    // Arrange
    let runtime = runtime_with_family_one_sessions(600);

    // Act
    let stats = super::build_family_stats(&runtime, 1);

    // Assert
    assert_eq!(stats.broker.sessions, 600);
}

#[test]
fn should_count_every_session_of_a_family_in_its_mcp_topology() {
    // Arrange
    let runtime = runtime_with_family_one_sessions(600);

    // Act
    let topology = crate::api::admin::mcp_topology_value(&runtime, Some(1));

    // Assert
    assert_eq!(topology["broker"]["connections"], 600);
}

#[test]
fn should_mark_queue_counts_that_are_summed_over_a_cut_page() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queues(
        (0..101)
            .map(|id| {
                QueueInfo::snapshot(&QueueInfoSnapshot {
                    family: 1,
                    realm: "acme",
                    area: "billing",
                    resource: &format!("invoices-{id}"),
                    subscriptions_active: 0,
                    messages_ready: 1,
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
    let stats = super::build_family_stats(&runtime, 1);

    // Assert
    assert!(stats
        .unavailable_fields
        .iter()
        .any(|pointer| pointer == "/domains/queue/messages_ready"));
}

/// The family stats of a snapshot whose listed pages of rows are cut.
fn family_stats_of_cut_pages(cut_pages: Vec<CutPage>) -> super::GlobalStats {
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), AdminReadModel::new());
    let snapshot = AdminSnapshot {
        cut_pages,
        ..AdminSnapshot::default()
    };
    let mut stats = super::build_snapshot_stats(&snapshot);
    super::family::measure_family_values(&runtime, 1, &snapshot, &mut stats);
    stats
}

#[test]
fn should_mark_the_counts_of_every_domain_that_are_taken_from_a_cut_page() {
    // Arrange
    let cut_pages = vec![
        CutPage::KvTransactions,
        CutPage::Streams,
        CutPage::NoticeSubscriptions,
        CutPage::NoticeRoutes,
        CutPage::RpcWorkers,
        CutPage::RpcPending,
        CutPage::Leases,
        CutPage::Schedules,
    ];

    // Act
    let stats = family_stats_of_cut_pages(cut_pages);

    // Assert
    let missing: Vec<_> = [
        "/domains/kv/transactions_active",
        "/domains/stream/streams_active",
        "/domains/stream/append_sessions_active",
        "/domains/notice/subscriptions_active",
        "/domains/notice/routes_active",
        "/domains/notice/max_route_subscribers",
        "/domains/rpc/workers_registered",
        "/domains/rpc/requests_pending",
        "/domains/lease/leases_active",
        "/domains/schedule/schedules_active",
    ]
    .into_iter()
    .filter(|pointer| !stats.unavailable_fields.iter().any(|item| item == pointer))
    .collect();
    assert_eq!(missing, Vec::<&str>::new());
}

#[test]
fn should_mark_the_count_of_a_cut_page_of_notice_subscriptions_in_family_stats() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_notice_subscriptions(
        (0..101)
            .map(|id| {
                NoticeSubscription::snapshot(
                    1,
                    id,
                    id,
                    "acme",
                    format!("notice://acme/jobs/job-{id}"),
                    "2026-10-04T00:00:00Z",
                )
            })
            .collect(),
    );
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);

    // Act
    let stats = super::build_family_stats(&runtime, 1);

    // Assert
    assert!(stats
        .unavailable_fields
        .iter()
        .any(|pointer| pointer == "/domains/notice/subscriptions_active"));
}

/// A fixture with one dead letter, and a snapshot whose pages hold no rows.
fn dead_letter_beyond_the_page() -> (crate::testkit::DomainRuntimeFixture, AdminSnapshot) {
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let message_id = fixture.seed_queue_dead_letter("operations", "jobs", "dispatch");
    let runtime = fixture.runtime();
    // The family started before the message was stored. The inspection makes it
    // load the queue, and the refresh waits until it has published its counts.
    assert!(runtime
        .queue_inspect_dead_letter(1, "operations", "jobs", "dispatch", message_id.as_u64())
        .expect("inspect the dead letter")
        .is_some());
    let snapshot = runtime.refreshed_admin_snapshot(None, 0);
    (fixture, snapshot)
}

#[test]
fn should_count_a_dead_letter_beyond_the_page_in_broker_stats() {
    // Arrange
    let (fixture, snapshot) = dead_letter_beyond_the_page();

    // Act
    let stats = build_bounded_global_stats(&fixture.runtime(), &snapshot);

    // Assert
    assert_eq!(stats.domains.queue.messages_dead_lettered, 1);
}

#[test]
fn should_not_mark_a_published_queue_count_as_incomplete() {
    // Arrange
    let (fixture, snapshot) = dead_letter_beyond_the_page();
    let pointer = "/domains/queue/messages_dead_lettered".to_string();

    // Act
    let stats = build_bounded_global_stats(&fixture.runtime(), &snapshot);

    // Assert
    assert!(!stats.unavailable_fields.contains(&pointer));
}

#[test]
fn should_mark_the_stream_numbers_that_only_a_partial_sample_tells() {
    // Arrange
    let model = AdminReadModel::new();
    model
        .stream
        .publish_stream_sample(Vec::new(), std::collections::BTreeSet::from([1]));
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    let snapshot = runtime.admin_read_model().bounded_snapshot(None, 10);

    // Act
    let stats = build_bounded_global_stats(&runtime, &snapshot);

    // Assert
    let missing: Vec<_> = [
        "/domains/stream/streams_active",
        "/domains/stream/events_total",
        "/domains/stream/subscriptions_active",
        "/domains/stream/append_sessions_active",
    ]
    .into_iter()
    .filter(|pointer| !stats.unavailable_fields.iter().any(|item| item == pointer))
    .collect();
    assert_eq!(missing, Vec::<&str>::new());
}

/// A broker with one ready message in a queue that no page of rows reaches.
fn ready_message_beyond_the_page() -> (crate::testkit::DomainRuntimeFixture, AdminSnapshot) {
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let message_id = fixture.seed_queue_dead_letter("operations", "jobs", "dispatch");
    let runtime = fixture.runtime();
    assert!(runtime
        .queue_replay_dead_letter(
            RouteFamily::new(1),
            "operations",
            "jobs",
            "dispatch",
            message_id.as_u64(),
        )
        .expect("replay the dead letter"));
    let snapshot = runtime.refreshed_admin_snapshot(None, 0);
    (fixture, snapshot)
}

#[test]
fn should_mark_the_queue_ages_when_a_loaded_queue_may_be_beyond_the_page() {
    // Arrange
    let (fixture, snapshot) = ready_message_beyond_the_page();

    // Act
    let stats = build_bounded_global_stats(&fixture.runtime(), &snapshot);

    // Assert
    let missing: Vec<_> = [
        "/domains/queue/oldest_message_age_seconds",
        "/domains/queue/oldest_backlog_age_seconds",
    ]
    .into_iter()
    .filter(|pointer| !stats.unavailable_fields.iter().any(|item| item == pointer))
    .collect();
    assert_eq!(missing, Vec::<&str>::new());
}

#[test]
fn should_list_the_messages_of_a_failed_queue_family_as_unknown_in_broker_stats() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let runtime = fixture.runtime();
    runtime.panic_queue_actor_for_failpoint();
    let pointer = "/domains/queue/messages_ready".to_string();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);

    // Act
    let mut listed = false;
    while !listed && std::time::Instant::now() < deadline {
        let snapshot = runtime.admin_read_model().bounded_snapshot(None, 10);
        let stats = build_bounded_global_stats(&runtime, &snapshot);
        listed = stats.unavailable_fields.contains(&pointer);
    }

    // Assert
    assert!(listed);
}
