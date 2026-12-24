use super::*;

/// A queue stays closed until this has happened.
#[test]
fn should_settle_unconfirmed_queue_writes_when_the_broker_runs_its_maintenance() {
    // Arrange
    let store = crate::testkit::midge::create_test_engine_with_cfs(vec![1, 2, 3, 4, 5, 6, 7]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::read_model::AdminReadModel::new();
    let options = domain_setup_options();
    let domains = setup(&router, &store, &admin_read_model, &options).expect("setup domains");
    domains
        .queue
        .add_unsettled_write_for_tests(RouteFamily::new(1));
    let unsettled = domains.queue.has_unsettled_writes_for_tests();

    // Act
    for job in domains.maintenance_jobs() {
        job.run();
    }

    // Assert
    assert!(unsettled);
    assert!(!domains.queue.has_unsettled_writes_for_tests());
}
