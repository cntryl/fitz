use super::handle_search;
mod by_id;
mod refresh;

use crate::api::admin::auth::{AdminPrincipal, AdminRouteFamilyAccess};
use crate::api::admin::{KvTransaction, ScheduleInfo};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::control::admin::{
    LeaseInfo, NoticeSubscription, QueueAgeBuckets, QueueDeadLetter, QueueDeadLetterSnapshot,
    QueueInflight, QueueInfo, QueueInfoSnapshot, RpcPendingRequest, RpcWorker,
};
use crate::runtime::{DomainKind, Router};
use fitz_queue::control::admin::QueueInflightSnapshot;
use fitz_storage::utils::storage_key::{self, DomainKeyspace};
use hyper::StatusCode;
use serde_json::Value;
use std::sync::Arc;

fn read_model_runtime(model: Arc<AdminReadModel>) -> Arc<Runtime> {
    let runtime = Arc::new(Runtime::with_admin_read_model(
        Arc::new(Router::new()),
        model,
    ));
    runtime
        .admin_auth()
        .set_provisioned_route_families(&[1, 2, 3]);
    runtime
}

fn broker() -> (
    Arc<Runtime>,
    Arc<cntryl_midge::Engine>,
    Arc<crate::boot::domains::BrokerDomains>,
) {
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2]);
    let router = Arc::new(Router::new());
    let runtime = Arc::new(Runtime::new(router.clone()));
    let options = crate::boot::domains::DomainSetupOptions {
        max_message_bytes: crate::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
        route_families: vec![1, 2],
        schedule_write_policy: crate::domains::WritePolicy::BestEffort,
        queue_fast_flush_interval: Some(std::time::Duration::from_millis(100)),
        queue_max_attempts: None,
        queue_retention: crate::domains::queue::retention::QueueRetention::default(),
        request_sync_write_policy: crate::domains::WritePolicy::Sync,
        request_buffered_write_policy: crate::domains::WritePolicy::Buffered,
        rpc_request_timeout: None,
        stream_storage_layout: crate::domains::stream::StreamStorageLayout::default(),
        stream_read_filter_limits: crate::domains::stream::StreamReadFilterLimits::default(),
        stream_subscription_limits: crate::domains::stream::StreamSubscriptionLimits::default(),
        kv_idle_transaction_ttl: std::time::Duration::from_secs(20),
        schedule_preload_timeout: crate::domains::schedule::DEFAULT_SCHEDULE_PRELOAD_TIMEOUT,
    };
    let domains =
        crate::boot::domains::setup(&router, &store, &runtime.admin_read_model(), &options)
            .expect("start domains");
    runtime.attach_domains(domains.clone());
    (runtime, store, domains)
}

fn started_broker() -> (Arc<Runtime>, Arc<cntryl_midge::Engine>) {
    let (runtime, store, _) = broker();
    (runtime, store)
}

fn seed_streams(store: &Arc<cntryl_midge::Engine>, prefix: &str, count: usize) {
    use crate::domains::stream::protocol::StreamWriteMode;
    use crate::testkit::domain_internals::stream::{
        CommitRecordsParams, EventPayload, StreamStore,
    };
    let streams = StreamStore::new(store.clone());
    for index in 0..count {
        let events = [EventPayload {
            body: bytes::Bytes::from_static(b"x"),
            metadata: None,
            discriminator: None,
        }];
        streams
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "prod",
                area: "orders",
                resource: &format!("{prefix}-{index:05}"),
                expected_resource_next_offset: 0,
                events: &events,
                ingest_metadata: None,
                mode: StreamWriteMode::Sync,
            })
            .expect("commit stream");
    }
}

/// Stores the inventory row that a committed KV resource has.
fn seed_kv_resource(store: &Arc<cntryl_midge::Engine>, resource: &str) {
    let suffix = format!("\u{2}orders\0{resource}\0");
    let key = storage_key::prefixed_key("prod", DomainKeyspace::Kv, suffix.as_bytes());
    let mut tx = store
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(key, vec![0], None).expect("put");
    tx.commit(cntryl_midge::WriteOptions::sync())
        .expect("commit");
}

fn seed_queue(store: &Arc<cntryl_midge::Engine>, resource: &str) {
    use crate::domains::queue::QueueKey;
    use crate::testkit::domain_internals::queue::QueueActor;
    let family = crate::runtime::routing::RouteFamily::new(1);
    let key = QueueKey {
        family,
        realm: "prod".into(),
        area: "orders".into(),
        resource: resource.into(),
    };
    let mut actor = QueueActor::new(
        family,
        key,
        store.clone(),
        None,
        crate::utils::idempotency::default_dedup_store(),
    );
    actor.handle_send(bytes::Bytes::from_static(b"work"), None);
}

fn lease(family: u64, resource: &str) -> LeaseInfo {
    LeaseInfo::snapshot(
        family,
        "prod",
        "orders",
        resource,
        "owner",
        "2026-12-01T00:00:00Z",
        "2036-12-01T00:00:00Z".to_string(),
        0,
        1,
    )
}

fn queue(family: u64, resource: &str) -> QueueInfo {
    QueueInfo::snapshot(&QueueInfoSnapshot {
        family,
        realm: "prod",
        area: "orders",
        resource,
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
        enqueue_success_total: 1,
        complete_success_total: 0,
        in_rate_per_second: 0.0,
        out_rate_per_second: 0.0,
    })
}

fn schedule(resource: &str, operation: &str) -> ScheduleInfo {
    ScheduleInfo::enabled_snapshot(
        1,
        "prod".to_string(),
        "orders".to_string(),
        resource.to_string(),
        operation.to_string(),
        "0 * * * *".to_string(),
        "2026-12-30T00:00:00Z",
    )
}

fn worker(family: u64, route: &str) -> RpcWorker {
    RpcWorker::snapshot(family, 7, "prod", route, "2026-12-01T00:00:00Z", 0, 0.0)
}

async fn send(runtime: &Runtime, query: &str, access: AdminRouteFamilyAccess) -> (u16, Value) {
    let uri = format!("/api/v1/search?{query}").parse().expect("uri");
    let principal = AdminPrincipal {
        username: "admin".to_string(),
        route_family_access: access,
    };
    let response = handle_search(&uri, runtime, &principal);
    let status = response.status().as_u16();
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("body");
    (status, serde_json::from_slice(&body).expect("json"))
}

async fn search(runtime: &Runtime, query: &str) -> Value {
    let (status, body) = send(runtime, query, AdminRouteFamilyAccess::wildcard()).await;
    assert_eq!(status, StatusCode::OK.as_u16(), "{body}");
    body
}

/// `family:realm/area/resource/operation` of each result, in order.
fn names(body: &Value) -> Vec<String> {
    body["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|result| {
            let path = ["realm", "area", "resource", "operation"]
                .iter()
                .filter_map(|field| result[*field].as_str())
                .collect::<Vec<_>>()
                .join("/");
            format!("{}:{path}", result["route_family"].as_str().unwrap_or("-"))
        })
        .collect()
}

#[tokio::test]
async fn should_find_every_stored_stream_by_its_exact_name() {
    // Arrange
    let (runtime, store) = started_broker();
    seed_streams(&store, "order", 150);

    // Act
    let mut found = Vec::new();
    for name in ["order-00000", "order-00099", "order-00100", "order-00149"] {
        let query = format!("route_family=1&domain=stream&q=prod/orders/{name}");
        found.extend(names(&search(&runtime, &query).await));
    }

    // Assert
    assert_eq!(
        found,
        [
            "1:prod/orders/order-00000",
            "1:prod/orders/order-00099",
            "1:prod/orders/order-00100",
            "1:prod/orders/order-00149"
        ]
    );
}

#[tokio::test]
async fn should_find_a_stream_created_after_startup() {
    // Arrange
    let (runtime, store) = started_broker();

    // Act
    seed_streams(&store, "later", 1);
    let body = search(&runtime, "route_family=1&domain=stream&q=prod/orders/later").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/later-00000"]);
}

#[tokio::test]
async fn should_find_a_stored_kv_resource() {
    // Arrange
    let (runtime, store) = started_broker();
    seed_kv_resource(&store, "ledger");

    // Act
    let body = search(&runtime, "route_family=1&domain=kv&q=prod/orders/led").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/ledger"]);
}

#[tokio::test]
async fn should_find_a_queue_that_is_only_stored() {
    // Arrange
    let (runtime, store) = started_broker();
    seed_queue(&store, "settlement");

    // Act
    let body = search(&runtime, "route_family=1&domain=queue&q=prod/orders/settle").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/settlement"]);
}

#[tokio::test]
async fn should_list_a_stored_area_under_its_realm() {
    // Arrange
    let (runtime, store) = started_broker();
    seed_streams(&store, "order", 3);

    // Act
    let body = search(&runtime, "route_family=1&domain=stream&q=prod/ord").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders"]);
}

#[tokio::test]
async fn should_link_an_area_to_its_page() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_lease(lease(1, "job"));
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "route_family=1&domain=lease&q=prod/ord").await;

    // Assert
    assert_eq!(body["results"][0]["href"], "/lease/prod/orders");
}

#[tokio::test]
async fn should_skip_realms_that_hold_only_other_domains() {
    // Arrange
    let (runtime, store) = started_broker();
    seed_streams(&store, "order", 1);

    // Act
    let body = search(&runtime, "route_family=1&domain=queue&q=pro").await;

    // Assert
    assert_eq!(body["results"], serde_json::json!([]));
}

#[tokio::test]
async fn should_find_an_exact_lease_behind_many_others() {
    // Arrange
    let model = AdminReadModel::new();
    for index in 0..150 {
        model.upsert_lease(lease(1, &format!("job-{index:05}")));
    }
    let runtime = read_model_runtime(model);

    // Act
    let body = search(
        &runtime,
        "route_family=1&domain=lease&q=prod/orders/job-00149",
    )
    .await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/job-00149"]);
}

#[tokio::test]
async fn should_match_only_from_the_start_of_a_name() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queues(vec![queue(1, "settlement")]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(
        &runtime,
        "route_family=1&domain=queue&q=prod/orders/ttlement",
    )
    .await;

    // Assert
    assert_eq!(body["results"], serde_json::json!([]));
}

#[tokio::test]
async fn should_not_let_another_family_crowd_out_the_selected_one() {
    // Arrange
    let model = AdminReadModel::new();
    let mut queues = (0..150)
        .map(|index| queue(1, &format!("job-{index:05}")))
        .collect::<Vec<_>>();
    queues.push(queue(2, "job-last"));
    model.replace_queues(queues);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(
        &runtime,
        "route_family=2&domain=queue&limit=5&q=prod/orders/job",
    )
    .await;

    // Assert
    assert_eq!(names(&body), ["2:prod/orders/job-last"]);
}

#[tokio::test]
async fn should_return_every_match_once_when_paging_with_the_cursor() {
    // Arrange
    let model = AdminReadModel::new();
    for resource in ["a", "b", "c"] {
        model.upsert_lease(lease(1, resource));
        model.upsert_lease(lease(2, resource));
    }
    let runtime = read_model_runtime(model);
    let query = "domain=lease&limit=3&q=prod/orders/";

    // Act
    let first = search(&runtime, query).await;
    let cursor = first["domains"][0]["next_cursor"].as_str().expect("cursor");
    let second = search(&runtime, &format!("{query}&cursor={cursor}")).await;
    let paged = [names(&first), names(&second)].concat();

    // Assert
    assert_eq!(
        paged,
        [
            "1:prod/orders/a",
            "2:prod/orders/a",
            "1:prod/orders/b",
            "2:prod/orders/b",
            "1:prod/orders/c",
            "2:prod/orders/c"
        ]
    );
}

#[tokio::test]
async fn should_continue_one_domain_of_a_search_of_every_domain() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_lease(lease(1, "a"));
    model.upsert_lease(lease(1, "b"));
    let runtime = read_model_runtime(model);
    let query = "route_family=1&limit=1&q=prod/orders/";
    let first = search(&runtime, query).await;
    let cursor = first["domains"]
        .as_array()
        .expect("domains")
        .iter()
        .find(|domain| domain["domain"] == "lease")
        .and_then(|domain| domain["next_cursor"].as_str())
        .expect("cursor");

    // Act
    let second = search(&runtime, &format!("{query}&domain=lease&cursor={cursor}")).await;

    // Assert
    assert_eq!(names(&second), ["1:prod/orders/b"]);
}

#[tokio::test]
async fn should_reject_a_cursor_from_another_search() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_lease(lease(1, "a"));
    model.upsert_lease(lease(1, "b"));
    let runtime = read_model_runtime(model);
    let first = search(&runtime, "domain=lease&limit=1&q=prod/orders/").await;
    let cursor = first["domains"][0]["next_cursor"].as_str().expect("cursor");

    // Act
    let query = format!("domain=lease&limit=1&q=prod/&cursor={cursor}");
    let (status, _) = send(&runtime, &query, AdminRouteFamilyAccess::wildcard()).await;

    // Assert
    assert_eq!(status, StatusCode::BAD_REQUEST.as_u16());
}

#[tokio::test]
async fn should_page_each_domain_on_its_own_without_a_domain() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_lease(lease(1, "a"));
    model.upsert_lease(lease(1, "b"));
    model.replace_queues(vec![queue(1, "c")]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "route_family=1&limit=1&q=prod/orders/").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/a", "1:prod/orders/c"]);
}

#[tokio::test]
async fn should_find_a_schedule_operation_by_prefix() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_schedule(schedule("cleanup", "run"));
    model.upsert_schedule(schedule("cleanup", "verify"));
    let runtime = read_model_runtime(model);

    // Act
    let body = search(
        &runtime,
        "route_family=1&domain=schedule&q=prod/orders/cleanup/ver",
    )
    .await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/cleanup/verify"]);
}

#[tokio::test]
async fn should_find_an_rpc_operation_by_prefix() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_workers(vec![
        worker(1, "rpc://prod/orders/billing/charge"),
        worker(1, "rpc://prod/orders/billing/refund"),
    ]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(
        &runtime,
        "route_family=1&domain=rpc&q=prod/orders/billing/ref",
    )
    .await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/billing/refund"]);
}

/// Whether a search of `domain` below `query` returns `expected`.
async fn finds(runtime: &Runtime, domain: &str, query: &str, expected: &str) -> bool {
    let query = format!("route_family=1&domain={domain}&q={query}");
    names(&search(runtime, &query).await).contains(&format!("1:{expected}"))
}

/// A runtime that holds `prod/orders/job` in `domain`, with the operation
/// `run` where the domain has operations. Returns whether it has them.
fn holding_one_name(domain: DomainKind) -> (Arc<Runtime>, bool) {
    if matches!(
        domain,
        DomainKind::Kv | DomainKind::Queue | DomainKind::Stream
    ) {
        let (runtime, store) = started_broker();
        match domain {
            DomainKind::Kv => seed_kv_resource(&store, "job"),
            DomainKind::Queue => seed_queue(&store, "job"),
            _ => seed_streams(&store, "job", 1),
        }
        return (runtime, false);
    }
    let model = AdminReadModel::new();
    match domain {
        DomainKind::Lease => model.upsert_lease(lease(1, "job")),
        DomainKind::Notice => {
            model.replace_notice_subscriptions(vec![NoticeSubscription::snapshot(
                1,
                1,
                1,
                "prod",
                "notice://prod/orders/job/run".to_string(),
                "2026-12-01T00:00:00Z",
            )]);
        }
        DomainKind::Rpc => {
            model.replace_rpc_workers(vec![worker(1, "rpc://prod/orders/job/run")]);
        }
        _ => model.upsert_schedule(schedule("job", "run")),
    }
    let has_operations = domain != DomainKind::Lease;
    (read_model_runtime(model), has_operations)
}

/// The levels that the UI has pages for: `shared/navigation/domains.ts`.
#[tokio::test]
async fn should_find_a_name_at_every_level_of_every_domain() {
    // Arrange
    let mut missing = Vec::new();

    // Act
    for domain in DomainKind::ALL {
        let (runtime, has_operations) = holding_one_name(domain);
        let stream = domain == DomainKind::Stream;
        let resource = if stream { "job-00000" } else { "job" };
        let mut levels = vec![
            ("pro".to_string(), "prod".to_string()),
            ("prod/ord".to_string(), "prod/orders".to_string()),
            (
                "prod/orders/jo".to_string(),
                format!("prod/orders/{resource}"),
            ),
        ];
        if has_operations {
            levels.push((
                "prod/orders/job/ru".to_string(),
                "prod/orders/job/run".to_string(),
            ));
        }
        for (query, expected) in levels {
            if !finds(&runtime, domain.as_str(), &query, &expected).await {
                missing.push(format!("{} {expected}", domain.as_str()));
            }
        }
    }

    // Assert
    assert_eq!(missing, Vec::<String>::new());
}

#[tokio::test]
async fn should_find_a_notice_resource_by_prefix() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_notice_subscriptions(vec![NoticeSubscription::snapshot(
        1,
        1,
        1,
        "prod",
        "notice://prod/orders/created".to_string(),
        "2026-12-01T00:00:00Z",
    )]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "route_family=1&domain=notice&q=prod/orders/cre").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/created"]);
}

#[tokio::test]
async fn should_find_a_resource_with_an_open_kv_transaction() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_kv_transactions(vec![KvTransaction::snapshot(
        1,
        41,
        10,
        "prod",
        "orders",
        "draft",
        "2026-12-01T00:00:00Z",
    )]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "route_family=1&domain=kv&q=prod/orders/dr").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/draft"]);
}

#[tokio::test]
async fn should_apply_an_exact_resource_filter() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queues(vec![queue(1, "job"), queue(1, "job-2")]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(
        &runtime,
        "route_family=1&domain=queue&realm=prod&area=orders&resource=job&q=job",
    )
    .await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/job"]);
}

#[tokio::test]
async fn should_show_only_granted_families_to_an_explicit_grant() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queues(vec![queue(1, "job"), queue(2, "job")]);
    let runtime = read_model_runtime(model);
    let access = AdminRouteFamilyAccess::Explicit(vec!["2".to_string()]);

    // Act
    let (_, body) = send(&runtime, "domain=queue&q=prod/orders/job", access).await;

    // Assert
    assert_eq!(names(&body), ["2:prod/orders/job"]);
}

#[tokio::test]
async fn should_reject_disallowed_route_family_filter() {
    // Arrange
    let runtime = read_model_runtime(AdminReadModel::new());
    let access = AdminRouteFamilyAccess::Explicit(vec!["1".to_string()]);

    // Act
    let (status, _) = send(&runtime, "route_family=2", access).await;

    // Assert
    assert_eq!(status, StatusCode::FORBIDDEN.as_u16());
}

#[tokio::test]
async fn should_report_a_failed_notice_family_as_unavailable() {
    // Arrange
    let model = AdminReadModel::new();
    let notice = crate::domains::notice::NoticeDomain::new_with_families(
        Arc::new(Router::new()),
        model.notice.clone(),
        &[crate::runtime::routing::RouteFamily::new(1)],
    );
    let runtime = read_model_runtime(model);
    notice.panic_actor_for_failpoint();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while runtime.admin_read_model().failed_notice_families(None) != [1] {
        assert!(
            std::time::Instant::now() < deadline,
            "family 1 did not fail"
        );
        std::thread::yield_now();
    }

    // Act
    let body = search(&runtime, "route_family=1&domain=notice&q=prod/orders/").await;

    // Assert
    assert!(body["domains"][0]["unavailable"].is_string(), "{body}");
}

/// `domain:kind` of each result, in order.
fn kinds(body: &Value) -> Vec<String> {
    body["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|result| {
            let field = |name: &str| result[name].as_str().expect("field");
            format!("{}:{}", field("domain"), field("kind"))
        })
        .collect()
}

fn pending(family: u64, correlation_id: &str) -> RpcPendingRequest {
    RpcPendingRequest::snapshot(
        family,
        &correlation_id,
        "rpc://prod/orders/billing/charge",
        "2026-12-01T00:00:00Z",
        3,
        None,
    )
}

fn open_identified_session(model: &AdminReadModel, session_id: u64, identity: &str) {
    let session = crate::session::Session::new(
        session_id,
        crate::session::NewSessionConfig::unauthenticated(
            crate::session::TransportKind::Tcp,
            None,
            crate::session::SessionPermissions::empty(),
            crate::session::SessionMetadata::new(),
            16,
            None,
            crate::runtime::routing::RouteFamily::new(1),
        ),
    );
    let mut info = session.info();
    info.claims = Some(Arc::new(crate::auth::Claims {
        sub: "subject".to_string(),
        identity_claim: None,
        identity_value: Some(identity.to_string()),
        permissions: Vec::new(),
        exp: u64::MAX,
    }));
    model.record_session_open(&info);
}

fn open_session(model: &AdminReadModel, session_id: u64, family: u32) {
    let session = crate::session::Session::new(
        session_id,
        crate::session::NewSessionConfig::unauthenticated(
            crate::session::TransportKind::Tcp,
            None,
            crate::session::SessionPermissions::empty(),
            crate::session::SessionMetadata::new(),
            16,
            None,
            crate::runtime::routing::RouteFamily::new(family),
        ),
    );
    model.record_session_open(&session.info());
}

#[tokio::test]
async fn should_not_count_other_families_sessions_against_the_caller() {
    // Arrange
    // More hidden sessions than are examined, of the lower family and with ids
    // that sort before the caller's in the page.
    let model = AdminReadModel::new();
    for index in 0..=super::sessions::MAX_EXAMINED_SESSIONS {
        open_session(&model, 10_000 + index as u64, 1);
    }
    for session_id in [7, 8, 9] {
        open_session(&model, session_id, 2);
    }
    let runtime = read_model_runtime(model);
    let access = AdminRouteFamilyAccess::Explicit(vec!["2".to_string()]);

    // Act
    let (_, body) = send(&runtime, "domain=sessions&limit=2", access).await;

    // Assert
    let ids: Vec<_> = body["results"]
        .as_array()
        .expect("results")
        .iter()
        .filter_map(|result| result["id"].as_str())
        .collect();
    assert_eq!(
        (ids, body["domains"][0]["unavailable"].as_str()),
        (vec!["session:2:7", "session:2:8"], None)
    );
}

#[tokio::test]
async fn should_search_by_the_route_form_that_pages_display() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_lease(lease(1, "job"));
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "q=lease://prod/orders/jo").await;

    // Assert
    assert_eq!(
        (names(&body), body["domains"].as_array().map(Vec::len)),
        (vec!["1:prod/orders/job".to_string()], Some(1))
    );
}

#[tokio::test]
async fn should_reject_a_route_scheme_that_contradicts_the_domain() {
    // Arrange
    let runtime = read_model_runtime(AdminReadModel::new());

    // Act
    let (status, _) = send(
        &runtime,
        "domain=kv&q=lease://prod",
        AdminRouteFamilyAccess::wildcard(),
    )
    .await;

    // Assert
    assert_eq!(status, StatusCode::BAD_REQUEST.as_u16());
}

#[tokio::test]
async fn should_continue_after_the_longest_legal_name() {
    // Arrange
    let model = AdminReadModel::new();
    let long = "\"".repeat(crate::utils::route_shape::MAX_ROUTE_BYTES - 32);
    model.upsert_lease(lease(1, &format!("{long}a")));
    model.upsert_lease(lease(1, &format!("{long}b")));
    let runtime = read_model_runtime(model);
    let query = "domain=lease&limit=1&q=prod/orders/";
    let first = search(&runtime, query).await;
    let cursor = first["domains"][0]["next_cursor"].as_str().expect("cursor");

    // Act
    let second = search(&runtime, &format!("{query}&cursor={cursor}")).await;

    // Assert
    assert_eq!(names(&second), [format!("1:prod/orders/{long}b")]);
}

#[tokio::test]
async fn should_find_the_leases_that_a_session_holds_by_its_id() {
    // Arrange
    let model = AdminReadModel::new();
    let mut held = lease(1, "job");
    held.owner_session_id = "4242".to_string();
    held.owner_id = "worker-a".to_string();
    model.upsert_lease(held);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=lease&id=4242").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/job"]);
}

#[tokio::test]
async fn should_match_a_session_identity_by_its_start_with_slashes() {
    // Arrange
    let model = AdminReadModel::new();
    open_identified_session(&model, 1, "spiffe://td/svc");
    open_identified_session(&model, 2, "team/alice");
    let runtime = read_model_runtime(model);

    // Act
    let scheme = search(&runtime, "q=spiffe://td/s").await;
    let slash = search(&runtime, "q=team/al").await;

    // Assert
    assert_eq!(
        (kinds(&scheme), kinds(&slash)),
        (
            vec!["sessions:session".to_string()],
            vec!["sessions:session".to_string()]
        )
    );
}

#[tokio::test]
async fn should_find_a_notice_pattern_by_the_text_that_its_page_shows() {
    // Arrange
    let model = AdminReadModel::new();
    let pattern = |id: u64, operation: &str| {
        NoticeSubscription::snapshot(
            1,
            id,
            id,
            "prod",
            format!("notice://prod/orders/job/{operation}"),
            "2026-12-01T00:00:00Z",
        )
    };
    model.replace_notice_subscriptions(vec![pattern(1, "*"), pattern(2, "a/b")]);
    let runtime = read_model_runtime(model);

    // Act
    let wildcard = search(&runtime, "domain=notice&q=prod/orders/job/*").await;
    let deep = search(&runtime, "domain=notice&q=prod/orders/job/a/b").await;

    // Assert
    assert_eq!(
        (names(&wildcard), names(&deep)),
        (
            vec!["1:prod/orders/job/*".to_string()],
            vec!["1:prod/orders/job/a/b".to_string()]
        )
    );
}

#[tokio::test]
async fn should_read_a_scheme_in_any_case_as_its_domain() {
    // Arrange
    let model = AdminReadModel::new();
    model.upsert_lease(lease(1, "job"));
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "q=LEASE://prod/orders/jo").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/job"]);
}

#[test]
fn should_link_each_name_so_that_one_decoding_gives_it_back() {
    // Arrange
    let names = [
        "a b",
        "a+b",
        "100%",
        "a%2Fb",
        "a?b",
        "a#b",
        "a\\b",
        "a/b",
        "héllo 世界",
    ];
    let domains = [
        "kv", "stream", "notice", "queue", "rpc", "lease", "schedule",
    ];

    // Act
    let wrong: Vec<_> = domains
        .iter()
        .flat_map(|domain| names.iter().map(move |name| (*domain, *name)))
        .filter(|(domain, name)| {
            let segments = [
                (*name).to_string(),
                (*name).to_string(),
                (*name).to_string(),
            ];
            let href = super::name_href(domain, &segments);
            let decoded: Vec<_> = href
                .split('/')
                .skip(2)
                .map(|segment| {
                    percent_encoding::percent_decode_str(segment)
                        .decode_utf8_lossy()
                        .into_owned()
                })
                .collect();
            decoded != segments || href.contains(['+', '?', '#', '\\', ' '])
        })
        .collect();

    // Assert
    assert_eq!(wrong, Vec::<(&str, &str)>::new());
}
