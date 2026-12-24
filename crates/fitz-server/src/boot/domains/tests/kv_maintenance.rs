use super::*;
use std::time::{Duration, Instant};

#[test]
fn should_end_an_idle_kv_transaction_when_the_broker_runs_its_maintenance() {
    // Arrange
    let options = DomainSetupOptions {
        kv_idle_transaction_ttl: Duration::from_millis(50),
        ..domain_setup_options()
    };
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2, 3, 4, 5, 6, 7]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();
    let domains = setup(&router, &store, &admin_read_model, &options).expect("setup domains");
    let route = "kv://acme/app/users";
    let family = RouteFamily::new(1);
    let inbox = RouteAddress::new(family, Route::new("inbox://session/a"));
    let mailbox = Arc::new(crate::runtime::Mailbox::new(1));
    router.register(inbox.clone(), mailbox.clone());
    router
        .route(crate::testkit::domain_request(
            inbox,
            RouteAddress::new(family, Route::new(route)),
            FrameContext::new(
                101,
                crate::protocol::frame::ChannelId::Pub,
                crate::protocol::message::MessageType::new(crate::protocol::kv::msg_type::BEGIN),
                encode_kv_begin(route),
                family,
            ),
        ))
        .expect("route BEGIN");
    receive_kv_response(&mailbox, "BEGIN reply");
    let opened = domains.kv.active_transaction_count();

    // Act
    let deadline = Instant::now() + Duration::from_secs(10);
    while domains.kv.active_transaction_count() > 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
        for job in domains.maintenance_jobs() {
            job.run();
        }
    }

    // Assert
    assert_eq!((opened, domains.kv.active_transaction_count()), (1, 0));
}
