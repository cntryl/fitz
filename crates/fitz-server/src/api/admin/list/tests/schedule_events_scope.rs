use super::*;
use crate::testkit::domain_internals::schedule::ScheduleFireClaim;

const DAY_MS: u64 = 86_400_000;

fn insert_schedule(store: &ScheduleStore, family: u64, route: &str) {
    store
        .insert(
            family,
            ScheduleInsert {
                route,
                cron: "0 0 1 1 *",
                delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
                payload: &Bytes::from_static(b"x"),
                next_fire_ms: current_epoch_ms() + DAY_MS,
                last_fire_ms: None,
                executions_total: 0,
            },
            crate::domains::WritePolicy::Buffered,
        )
        .expect("insert schedule");
}

/// Family 2 owns a pending claim. Family 1 owns an unrelated, idle schedule.
fn runtime_with_claim_only_in_family_two() -> Arc<Runtime> {
    let (runtime, domains) = unloaded_runtime_with_claim_in_family_two();
    domains
        .admin_ports()
        .preload_schedule_families()
        .expect("preload schedules");
    runtime
}

/// The same broker before its Schedule families have loaded what they store.
fn unloaded_runtime_with_claim_in_family_two() -> (Arc<Runtime>, Arc<BrokerDomains>) {
    let router = Arc::new(Router::new());
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let schedule_store = ScheduleStore::new(store.clone());
    insert_schedule(&schedule_store, 1, "schedule://acme/jobs/invoices/send");
    insert_schedule(&schedule_store, 2, "schedule://globex/jobs/payroll/run");
    insert_schedule(&schedule_store, 2, "schedule://globex/jobs/idle/run");
    insert_schedule(&schedule_store, 1, "schedule://globex/jobs/payroll/retry");
    let route = "schedule://globex/jobs/payroll/run";
    schedule_store
        .claim_due_batch(
            2,
            &[ScheduleFireClaim {
                route,
                cron: "0 0 1 1 *",
                delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
                payload: &Bytes::from_static(b"x"),
                claimed_at_ms: current_epoch_ms() - 30_000,
                next_fire_ms: current_epoch_ms() + 2 * DAY_MS,
                previous_fire_ms: current_epoch_ms() + DAY_MS,
                last_fire_ms: None,
                executions_total: 0,
            }],
            crate::domains::WritePolicy::Buffered,
        )
        .expect("claim fire in family 2");
    let runtime = Arc::new(Runtime::new(router.clone()));
    let model = runtime.admin_read_model();
    let domains = Arc::new(BrokerDomains::new(
        Arc::new(KvDomain::new(
            store.clone(),
            router.clone(),
            model.kv.clone(),
        )),
        Arc::new(QueueDomain::new(
            store.clone(),
            router.clone(),
            model.queue.clone(),
            crate::utils::idempotency::default_dedup_store(),
        )),
        Arc::new(NoticeDomain::new(router.clone(), model.notice.clone())),
        Arc::new(
            StreamDomain::try_new(
                store.clone(),
                router.clone(),
                model.stream.clone(),
                crate::domains::stream::StreamStorageWriteOptions::local(),
            )
            .expect("stream"),
        ),
        Arc::new(RpcDomain::new(router.clone(), model.rpc.clone())),
        Arc::new(LeaseDomain::new(router.clone(), model.lease.clone())),
        Arc::new(ScheduleDomain::new(
            ScheduleStore::new(store),
            router,
            model.schedule.clone(),
        )),
    ));
    runtime.attach_domains(domains.clone());
    (runtime, domains)
}

#[tokio::test]
async fn should_not_show_another_family_claims_in_a_family_scoped_timeline() {
    // Arrange
    let runtime = runtime_with_claim_only_in_family_two();
    let family = crate::runtime::routing::RouteFamily::new(1);
    assert_eq!(
        runtime
            .schedule_list_pending_claims(family)
            .map(|claims| claims.len()),
        Ok(0)
    );
    let path = ResourcePath {
        realm: "acme",
        area: "jobs",
        resource: "invoices",
    };

    // Act
    let response = schedule_events_for_resource(runtime.as_ref(), &path, Some(1), 10);
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("collect timeline");
    let timeline: serde_json::Value = serde_json::from_slice(&body).expect("timeline JSON");

    // Assert
    let events = timeline["events"].to_string();
    assert!(
        !events.contains("pending"),
        "family 1 timeline reports family 2 state: {events}"
    );
}

#[tokio::test]
async fn should_not_show_a_claim_on_another_resource_of_the_same_family() {
    // Arrange
    let runtime = runtime_with_claim_only_in_family_two();
    let path = ResourcePath {
        realm: "globex",
        area: "jobs",
        resource: "idle",
    };

    // Act
    let response = schedule_events_for_resource(runtime.as_ref(), &path, Some(2), 10);
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("collect timeline");
    let timeline: serde_json::Value = serde_json::from_slice(&body).expect("timeline JSON");

    // Assert
    let events = timeline["events"].to_string();
    assert!(!events.contains("pending"), "{events}");
}

#[tokio::test]
async fn should_show_the_claims_of_each_family_in_the_all_timeline() {
    // Arrange
    let runtime = runtime_with_claim_only_in_family_two();
    let path = ResourcePath {
        realm: "globex",
        area: "jobs",
        resource: "payroll",
    };

    // Act
    let response = schedule_events_for_resource(runtime.as_ref(), &path, None, 10);
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("collect timeline");
    let timeline: serde_json::Value = serde_json::from_slice(&body).expect("timeline JSON");

    // Assert
    let events = timeline["events"].to_string();
    assert!(events.contains("pending"), "{events}");
}

#[test]
fn should_not_read_a_silent_family_as_without_claims_in_the_all_timeline() {
    // Arrange
    let (runtime, domains) = unloaded_runtime_with_claim_in_family_two();
    domains
        .admin_ports()
        .preload_schedule_families()
        .expect("preload schedules");
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    let family = crate::runtime::routing::RouteFamily::new(2);
    domains.block_schedule_family_for_tests(family, entered_tx, release_rx);
    entered_rx.recv().expect("the family should block");
    let path = ResourcePath {
        realm: "globex",
        area: "jobs",
        resource: "payroll",
    };

    // Act
    let response = schedule_events_for_resource(runtime.as_ref(), &path, None, 10);
    drop(release_tx);

    // Assert
    assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn should_show_the_healthy_claims_beside_a_failed_family_in_the_all_timeline() {
    // Arrange
    let (runtime, domains) = unloaded_runtime_with_claim_in_family_two();
    domains
        .admin_ports()
        .preload_schedule_families()
        .expect("preload schedules");
    domains.panic_schedule_family_for_tests(crate::runtime::routing::RouteFamily::new(1));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while runtime
        .failed_families(crate::runtime::DomainKind::Schedule, None)
        .is_empty()
    {
        assert!(std::time::Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }
    let path = ResourcePath {
        realm: "globex",
        area: "jobs",
        resource: "payroll",
    };

    // Act
    let response = schedule_events_for_resource(runtime.as_ref(), &path, None, 10);
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("collect timeline");
    let timeline: serde_json::Value = serde_json::from_slice(&body).expect("timeline JSON");

    // Assert
    let events = timeline["events"].to_string();
    let hints = timeline["diagnostics"]["explanation_hints"].to_string();
    assert_eq!(
        (
            events.contains("pending"),
            hints.contains("family 1 has failed")
        ),
        (true, true),
        "{timeline}"
    );
}

#[test]
fn should_measure_the_oldest_claim_age_in_family_stats() {
    // Arrange
    let runtime = runtime_with_claim_only_in_family_two();
    for family in [1, 2] {
        let family = crate::runtime::routing::RouteFamily::new(family);
        let claims = runtime.schedule_list_pending_claims(family);
        claims.expect("the family answers");
    }

    // Act
    let claimed = crate::api::admin::stats::build_family_stats(&runtime, 2);
    let idle = crate::api::admin::stats::build_family_stats(&runtime, 1);

    // Assert
    let ages = (
        claimed.domains.schedule.oldest_pending_claim_age_seconds >= 30,
        idle.domains.schedule.oldest_pending_claim_age_seconds,
    );
    assert_eq!(ages, (true, 0));
}

#[test]
fn should_say_in_broker_stats_that_an_unloaded_schedule_family_is_left_out() {
    // Arrange
    let (runtime, _domains) = unloaded_runtime_with_claim_in_family_two();

    // Act
    let stats = crate::api::admin::stats::build_global_stats(&runtime);

    // Assert
    let hints = stats
        .domains
        .schedule
        .diagnostics
        .snapshot
        .explanation_hints
        .join("; ");
    assert!(
        hints.contains("route family 2 has not published"),
        "{hints}"
    );
}

#[test]
fn should_show_the_claims_of_a_busy_family_in_an_mcp_family_topology() {
    // Arrange
    let (runtime, domains) = unloaded_runtime_with_claim_in_family_two();
    domains
        .admin_ports()
        .preload_schedule_families()
        .expect("preload schedules");
    runtime.admin_auth().set_provisioned_route_families(&[1, 2]);
    runtime.refresh_admin_snapshots(None);
    let context = crate::api::mcp::McpExecutionContext::authenticated(
        crate::api::admin::auth::AdminPrincipal {
            username: "admin".to_string(),
            route_family_access: crate::api::admin::auth::AdminRouteFamilyAccess::wildcard(),
        },
        crate::auth::default_anonymous_permissions(),
    );
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    let family = crate::runtime::routing::RouteFamily::new(2);
    domains.block_schedule_family_for_tests(family, entered_tx, release_rx);
    entered_rx.recv().expect("the family should block");

    // Act
    let answer = crate::api::mcp::McpToolRegistry::read_only().execute(
        "get_topology",
        &runtime,
        &context,
        &crate::api::mcp::McpCapabilityPolicy::read_only(),
        Some(&serde_json::json!({ "route_family": 2 })),
    );
    drop(release_tx);

    // Assert
    let answer = answer.expect("answer within the topology budget");
    let hints = answer["diagnostics"]["hotspots"]
        .as_array()
        .expect("entries")
        .iter()
        .find(|entry| {
            entry["domain"] == "schedule" && entry["family"] == 2 && entry["resource"].is_null()
        })
        .and_then(|entry| entry["explanation_hints"].as_array()?.last().cloned());
    assert_eq!(
        hints,
        Some(serde_json::json!(
            "1 pending fire claim(s); the claims were not read"
        )),
        "{}",
        answer["diagnostics"]
    );
}

#[test]
fn should_list_a_schedule_created_in_the_second_family() {
    // Arrange
    let router = Arc::new(Router::new());
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let runtime = Arc::new(Runtime::new(router.clone()));
    let model = runtime.admin_read_model();
    let schedule = Arc::new(ScheduleDomain::new(
        ScheduleStore::new(store),
        router,
        model.schedule.clone(),
    ));
    let family = crate::runtime::routing::RouteFamily::new(2);
    let route = "schedule://globex/jobs/report/send";
    let request = crate::domains::schedule::ScheduleClientRequest::new(
        crate::runtime::ClientFrameMeta::new(7, crate::runtime::ClientChannel::Pub, 0, family),
        Ok(crate::domains::schedule::ScheduleMessage::Create {
            route: route.to_string(),
            cron: "0 0 1 1 *".to_string(),
            delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
            payload: Bytes::from_static(b"x"),
        }),
    );

    // Act
    crate::runtime::MailboxSink::deliver(
        schedule.as_ref(),
        crate::runtime::Envelope::new(
            crate::runtime::routing::RouteAddress::new(
                family,
                crate::runtime::routing::Route::new(route),
            ),
            request,
        ),
    )
    .expect("deliver");

    // Assert
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while runtime.schedule_list_schedules(Some("globex")).is_empty() {
        assert!(std::time::Instant::now() < deadline, "not listed");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}
