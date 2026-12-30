//! What the views of the Queue and RPC rows say while a family does not answer.

use crate::api::admin::auth::{AdminAuth, AdminPrincipal, AdminRouteFamilyAccess};
use crate::api::http::Body;
use crate::boot::domains::{BrokerDomains, DomainSetupOptions};
use crate::boot::Runtime;
use crate::runtime::routing::RouteFamily;
use crate::runtime::Router;
use bytes::Bytes;
use hyper::header::COOKIE;
use serde_json::Value;
use std::sync::Arc;

struct Broker {
    runtime: Arc<Runtime>,
    domains: Arc<BrokerDomains>,
    cookie: String,
    _store: Arc<cntryl_midge::Engine>,
}

impl Broker {
    /// A ready broker with route families 1 and 2.
    fn new() -> Self {
        let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
        let router = Arc::new(Router::new());
        let mut runtime = Runtime::new(router.clone());
        runtime.admin_auth = Arc::new(AdminAuth::protected_for_tests());
        runtime.admin_auth().set_provisioned_route_families(&[1, 2]);
        runtime.mark_storage_ready();
        runtime.mark_domains_ready();
        runtime.mark_auth_config_ready();
        runtime.mark_startup_complete();
        let options = DomainSetupOptions {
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
        let cookie = runtime
            .admin_auth()
            .issue_session_cookie(&AdminPrincipal {
                username: "root".to_string(),
                route_family_access: AdminRouteFamilyAccess::wildcard(),
            })
            .expect("session cookie");
        let cookie = cookie.split(';').next().expect("cookie pair").to_string();
        Self {
            runtime: Arc::new(runtime),
            domains,
            cookie,
            _store: store,
        }
    }

    /// Occupy the Queue thread of family 2 until the sender is dropped.
    fn stall_queue_family_two(&self) -> crossbeam_channel::Sender<()> {
        let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        self.domains
            .block_queue_family_for_tests(RouteFamily::new(2), entered_tx, release_rx);
        entered_rx.recv().expect("the family should block");
        release_tx
    }

    /// Occupy the RPC thread of family 2 until the sender is dropped.
    fn stall_rpc_family_two(&self) -> crossbeam_channel::Sender<()> {
        let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        self.domains
            .block_rpc_family_for_tests(RouteFamily::new(2), entered_tx, release_rx);
        entered_rx.recv().expect("the family should block");
        release_tx
    }

    async fn get(&self, address: &str) -> Value {
        let request = hyper::Request::builder()
            .uri(address)
            .header(COOKIE, &self.cookie)
            .body(Body::new(Bytes::new()))
            .expect("admin request");
        let response =
            crate::api::admin::handlers::handle_request(request, Arc::clone(&self.runtime))
                .await
                .expect("admin answer");
        let status = response.status();
        let body = crate::testkit::body::to_bytes(response.into_body())
            .await
            .expect("body");
        assert!(status.is_success(), "{address}: {status}");
        serde_json::from_slice(&body).expect("JSON")
    }
}

const LATE: &str = "Route families 2 did not answer in time, so recent changes may be missing";

#[tokio::test]
async fn should_mark_a_queue_list_of_a_stalled_family() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_queue_family_two();

    // Act
    let body = broker.get("/api/v1/2/queue/realms").await;
    drop(release);

    // Assert
    assert_eq!(body["unanswered"], serde_json::json!({ "queue": LATE }));
    assert!(body["realms"].is_array(), "{body}");
}

#[tokio::test]
async fn should_mark_a_queue_resource_detail_of_a_stalled_family() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_queue_family_two();

    // Act
    let body = broker
        .get("/api/v1/2/queue/realms/acme/areas/jobs/resources/orders")
        .await;
    drop(release);

    // Assert
    assert_eq!(body["unanswered"]["queue"], LATE);
}

#[tokio::test]
async fn should_mark_an_rpc_operation_list_of_a_stalled_family() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_rpc_family_two();

    // Act
    let body = broker
        .get("/api/v1/2/rpc/realms/acme/areas/jobs/resources/orders/operations")
        .await;
    drop(release);

    // Assert
    assert_eq!(body["unanswered"], serde_json::json!({ "rpc": LATE }));
}

#[tokio::test]
async fn should_mark_the_stats_of_a_broker_with_a_stalled_family() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_rpc_family_two();

    // Act
    let body = broker.get("/api/v1/stats").await;
    drop(release);

    // Assert
    assert_eq!(body["unanswered"], serde_json::json!({ "rpc": LATE }));
}

#[tokio::test]
async fn should_mark_the_topology_of_a_stalled_family() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_queue_family_two();

    // Act
    let body = broker.get("/api/v1/2/topology").await;
    drop(release);

    // Assert
    assert_eq!(body["unanswered"], serde_json::json!({ "queue": LATE }));
}

#[tokio::test]
async fn should_mark_the_guidance_of_a_stalled_family() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_queue_family_two();

    // Act
    let body = broker.get("/api/v1/2/troubleshooting").await;
    drop(release);

    // Assert
    assert_eq!(body["unanswered"], serde_json::json!({ "queue": LATE }));
}

#[tokio::test]
async fn should_not_mark_another_family_than_the_stalled_one() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_queue_family_two();

    // Act
    let body = broker.get("/api/v1/1/queue/realms").await;
    drop(release);

    // Assert
    assert_eq!(body.get("unanswered"), None, "{body}");
}

#[tokio::test]
async fn should_not_mark_the_stats_of_a_domain_for_a_silent_family_of_another() {
    // Arrange
    let broker = Broker::new();
    let release = broker.stall_rpc_family_two();

    // Act
    let body = broker.get("/api/v1/2/kv/stats").await;
    drop(release);

    // Assert
    assert_eq!(body.get("unanswered"), None, "{body}");
}

#[tokio::test]
async fn should_add_nothing_to_the_views_of_a_healthy_broker() {
    // Arrange
    let broker = Broker::new();

    // Act
    let mut marked = Vec::new();
    for address in [
        "/api/v1/stats",
        "/api/v1/2/topology",
        "/api/v1/2/queue/realms",
        "/api/v1/2/rpc/realms",
    ] {
        marked.extend(broker.get(address).await.get("unanswered").cloned());
    }

    // Assert
    assert_eq!(marked, Vec::<Value>::new());
}
