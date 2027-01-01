use super::*;
use crate::protocol::FrameContext;
use crate::runtime::routing::{Route, RouteAddress};
use crate::runtime::Envelope;
use bytes::{BufMut, Bytes};

mod admin_refresh;
mod contracts;
mod health;
mod kv_maintenance;
mod queue_attempts;
mod queue_maintenance;

fn usize_to_u32_saturating(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn domain_setup_options() -> DomainSetupOptions {
    DomainSetupOptions {
        max_message_bytes: crate::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
        route_families: vec![1, 2, 3, 4, 5, 6, 7],
        broker_write_policy: crate::domains::WritePolicy::Buffered,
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
    }
}

fn cloud_domain_setup_options() -> DomainSetupOptions {
    DomainSetupOptions {
        max_message_bytes: crate::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
        route_families: vec![1],
        broker_write_policy: crate::domains::WritePolicy::CloudBuffered,
        queue_max_attempts: None,
        queue_retention: crate::domains::queue::retention::QueueRetention::default(),

        request_sync_write_policy: crate::domains::WritePolicy::CloudStrict,
        request_buffered_write_policy: crate::domains::WritePolicy::CloudAsync,
        rpc_request_timeout: None,
        stream_storage_layout: crate::domains::stream::StreamStorageLayout::default(),
        stream_read_filter_limits: crate::domains::stream::StreamReadFilterLimits::default(),
        stream_subscription_limits: crate::domains::stream::StreamSubscriptionLimits::default(),
        kv_idle_transaction_ttl: std::time::Duration::from_secs(20),
        schedule_preload_timeout: crate::domains::schedule::DEFAULT_SCHEDULE_PRELOAD_TIMEOUT,
    }
}

/// Boot all domains on simulated cloud storage and look at them with `inspect`.
fn with_cloud_domains<T>(inspect: impl FnOnce(&Arc<Router>, &BrokerDomains) -> T) -> T {
    let tempdir = tempfile::TempDir::new().expect("create cloud simulation directory");
    let options =
        cntryl_midge::OpenOptions::cloud_simulated(tempdir.path(), "fitz-domain-bootstrap", "db")
            .build()
            .expect("build cloud-simulated options");
    let shutdown_budget = options.runtime_response_timeout();
    let store = Arc::new(cntryl_midge::Engine::open(options).expect("open cloud-simulated engine"));
    crate::api::storage_runtime::ensure_route_family(&store, RouteFamily::new(1))
        .expect("provision route family");
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();

    let domains = setup(
        &router,
        &store,
        &admin_read_model,
        &cloud_domain_setup_options(),
    )
    .unwrap_or_else(|error| panic!("cloud domain bootstrap failed: {error}"));
    let result = inspect(&router, &domains);

    domains.stop();
    router.clear();
    drop(domains);
    drop(router);
    crate::testkit::midge::shutdown_test_engine_with_timeout(store, shutdown_budget);
    result
}

fn assert_all_domains_healthy(health: &[DomainHealthSnapshot], family: RouteFamily) {
    for kind in DomainKind::ALL {
        let snapshot = health
            .iter()
            .find(|snapshot| snapshot.domain == kind.as_str())
            .expect("domain health snapshot");
        assert_eq!(snapshot.healthy_families, [family], "{}", kind.as_str());
    }
}

fn encode_kv_begin(route: &str) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u32(usize_to_u32_saturating(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(1);
    Bytes::from(payload)
}

fn encode_enqueue(route: &str, body: &[u8]) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u32(usize_to_u32_saturating(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u32(usize_to_u32_saturating(body.len()));
    payload.put_slice(body);
    Bytes::from(payload)
}

fn encode_schedule_create(route: &str, cron: &str, body: &[u8]) -> Bytes {
    let mut encoder = crate::protocol::payload_codec::PayloadEncoder::new();
    encoder.put_string(route);
    encoder.put_string(cron);
    encoder.put_u8(crate::domains::schedule::ScheduleDeliveryMode::Broadcast as u8);
    encoder.put_bytes(body);
    Bytes::from(encoder.finish())
}

fn receive_response(mailbox: &crate::runtime::Mailbox, label: &str) -> FrameContext {
    let envelope = mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(60))
        .unwrap_or_else(|_| panic!("{label}"));
    crate::benchkit::live_sink::frame_context_from_envelope(&envelope)
        .unwrap_or_else(|| panic!("{label} frame"))
}

fn wait_for_domain_failures(domains: &BrokerDomains) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if domains
            .health_snapshots()
            .iter()
            .all(|snapshot| !snapshot.has_usable_family())
        {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    let snapshots = domains.health_snapshots();
    panic!("domain actors did not fail closed: {snapshots:?}");
}

fn wait_for_named_domain_failure(domains: &BrokerDomains, domain: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if domains
            .health_snapshots()
            .iter()
            .any(|snapshot| snapshot.domain == domain && !snapshot.has_usable_family())
        {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    let snapshots = domains.health_snapshots();
    panic!("{domain} actor did not fail closed: {snapshots:?}");
}

#[test]
fn should_setup_all_seven_domains() {
    // Arrange
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2, 3, 4, 5, 6, 7]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();

    // Act
    let domains =
        setup(&router, &store, &admin_read_model, &domain_setup_options()).expect("setup domains");

    // Assert
    assert_eq!(domains.health_snapshots().len(), DomainKind::ALL.len());
}

#[test]
fn should_start_all_domains_on_cloud_storage() {
    // Arrange
    let family = RouteFamily::new(1);

    // Act
    let health = with_cloud_domains(|_, domains| domains.health_snapshots());

    // Assert
    assert_all_domains_healthy(&health, family);
}

#[test]
fn should_accept_broker_selected_writes_on_cloud_storage() {
    // Arrange
    let family = RouteFamily::new(1);
    let queue = "queue://acme/jobs/email";
    let schedule = "schedule://acme/jobs/nightly/run";
    let requests = [
        (
            queue,
            crate::protocol::queue::msg_type::ENQUEUE,
            encode_enqueue(queue, b"job"),
        ),
        (
            schedule,
            700,
            encode_schedule_create(schedule, "* * * * *", b"run"),
        ),
    ];

    // Act
    let statuses = with_cloud_domains(|router, _| {
        requests.map(|(route, message_type, payload)| {
            let inbox = RouteAddress::new(family, Route::new("inbox://session/7"));
            let mailbox = Arc::new(crate::runtime::Mailbox::new(4));
            router.register(inbox.clone(), mailbox.clone());
            router
                .route(crate::testkit::domain_request(
                    inbox,
                    RouteAddress::new(family, Route::new(route)),
                    FrameContext::new(
                        7,
                        crate::protocol::frame::ChannelId::Pub,
                        crate::protocol::message::MessageType::new(message_type),
                        payload,
                        family,
                    ),
                ))
                .expect("route request");
            receive_response(&mailbox, route).payload.first().copied()
        })
    });

    // Assert
    assert_eq!(statuses, [Some(0), Some(0)]);
}

#[test]
fn should_register_all_manifest_domains_for_session_cleanup() {
    // Arrange
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2, 3, 4, 5, 6, 7]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();

    // Act
    let _domains =
        setup(&router, &store, &admin_read_model, &domain_setup_options()).expect("setup domains");

    // Assert
    for domain in DomainKind::ALL {
        let result = router.route(Envelope::new(
            RouteAddress::new(RouteFamily::new(1), domain.cleanup_route()),
            crate::runtime::SessionCleanup { session_id: 42 },
        ));
        assert!(
            result.is_ok(),
            "expected {} cleanup route to be registered",
            domain.as_str()
        );
    }
}

#[test]
fn should_fail_closed_all_domain_actors_after_test_panic_commands() {
    // Arrange
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2, 3, 4, 5, 6, 7]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();
    let domains =
        setup(&router, &store, &admin_read_model, &domain_setup_options()).expect("setup domains");

    // Act
    domains.panic_all_domain_actors_for_failpoint();
    wait_for_domain_failures(&domains);
    let snapshots = domains.health_snapshots();

    // Assert
    assert_eq!(snapshots.len(), DomainKind::ALL.len());
    assert!(snapshots
        .iter()
        .all(|snapshot| snapshot.healthy_families.is_empty()));
    // Family-sharded domains are provisioned with 7 route families here
    // (`domain_setup_options`) and must be
    // panicked on *every* family to reach full exhaustion -- see
    // the panic failpoints on `RpcDomain`/`StreamDomain` --
    // so their panic_count legitimately lands at 7, not 1.
    for snapshot in &snapshots {
        let expected_panic_count = match snapshot.domain {
            "kv" | "queue" | "notice" | "rpc" | "lease" | "schedule" | "stream" => 7,
            _ => unreachable!("unknown domain in health inventory"),
        };
        assert_eq!(
            snapshot.panic_count, expected_panic_count,
            "unexpected panic_count for domain {}",
            snapshot.domain
        );
    }
    assert!(snapshots
        .iter()
        .all(|snapshot| snapshot.failed_families.len() == 7));
    let admins = domains.admin_ports();
    assert_eq!(admins.kv_active_transaction_count(), 0);
    assert_eq!(admins.queue_ready_message_count(), 0);
    assert_eq!(admins.stream_count(), 0);
    assert_eq!(admins.rpc_worker_count(), 0);
    assert_eq!(admins.lease_count(), 0);
    assert_eq!(admins.schedule_count(), 0);
}

#[test]
fn should_reject_new_work_after_domain_actor_panic() {
    // Arrange
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2, 3, 4, 5, 6, 7]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();
    let domains =
        setup(&router, &store, &admin_read_model, &domain_setup_options()).expect("setup domains");
    let family = RouteFamily::new(1);
    let warmup_route = "kv://acme/app/restart-regression-a";
    let recovery_route = "kv://acme/app/restart-regression-b";
    let warmup_kv_address = RouteAddress::new(family, Route::new(warmup_route));
    let recovery_kv_address = RouteAddress::new(family, Route::new(recovery_route));
    let warmup_session = 101;
    let recovery_session = 202;
    let warmup_inbox = RouteAddress::new(family, Route::new("inbox://session/a"));
    let recovery_inbox = RouteAddress::new(family, Route::new("inbox://session/b"));
    let warmup_mailbox = Arc::new(crate::runtime::Mailbox::new(16));
    let recovery_mailbox = Arc::new(crate::runtime::Mailbox::new(16));
    router.register(warmup_inbox.clone(), warmup_mailbox.clone());
    router.register(recovery_inbox.clone(), recovery_mailbox.clone());
    router
        .route(crate::testkit::domain_request(
            warmup_inbox,
            warmup_kv_address,
            FrameContext::new(
                warmup_session,
                crate::protocol::frame::ChannelId::Pub,
                crate::protocol::message::MessageType::new(crate::protocol::kv::msg_type::BEGIN),
                encode_kv_begin(warmup_route),
                family,
            ),
        ))
        .expect("route session A begin");
    let warmup_response = receive_response(&warmup_mailbox, "session A begin response");
    assert_eq!(warmup_response.payload.first(), Some(&0));

    // Act
    domains.kv.panic_actor_for_failpoint();
    wait_for_named_domain_failure(&domains, "kv");
    let result = router.route(crate::testkit::domain_request(
        recovery_inbox,
        recovery_kv_address,
        FrameContext::new(
            recovery_session,
            crate::protocol::frame::ChannelId::Pub,
            crate::protocol::message::MessageType::new(crate::protocol::kv::msg_type::BEGIN),
            encode_kv_begin(recovery_route),
            family,
        ),
    ));

    // Assert
    assert!(domains
        .health_snapshots()
        .iter()
        .any(|snapshot| snapshot.domain == "kv" && !snapshot.has_usable_family()));
    assert!(matches!(
        result,
        Err(crate::runtime::router::RouteError::DeliveryFailed(
            _,
            crate::runtime::router::DeliveryError::ActorStopped
        ))
    ));
}
