use super::*;

#[test]
fn should_classify_run_now_enqueue_failure_when_actor_is_stopped() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    sink.stop();

    // Act
    let result = sink.run_now(
        RouteFamily::new(1),
        "schedule://acme/jobs/nightly/run".to_string(),
        Duration::from_secs(1),
    );

    // Assert
    assert!(matches!(result, Err(ScheduleRunNowError::Enqueue(_))));
}

#[test]
fn should_classify_disconnected_run_now_reply_channel() {
    // Arrange
    let timeout = Duration::from_secs(1);

    // Act
    let result = ScheduleRunNowError::from_reply_wait(
        crossbeam_channel::RecvTimeoutError::Disconnected,
        timeout,
    );

    // Assert
    assert!(matches!(result, ScheduleRunNowError::ReplyDisconnected));
}

#[test]
fn should_not_report_a_schedule_as_missing_when_run_now_cannot_reload() {
    // Arrange: one create is durable, the next leaves an unknown outcome and
    // storage then refuses the reload.
    let store =
        crate::domain::ScheduleStore::new(crate::testkit::create_test_engine_with_cfs(vec![1]));
    let router = Arc::new(Router::new());
    let sink = ScheduleDomain::new(
        store.clone(),
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
    );
    let family = RouteFamily::new(1);
    let route = "schedule://acme/jobs/nightly/run";
    let client = RouteAddress::new(family, Route::new("inbox://session/7"));
    let mailbox = Arc::new(Mailbox::new(8));
    router.register(client.clone(), mailbox.clone());
    let create = |route: &str| {
        sink.deliver(Envelope::from_route(
            client.clone(),
            RouteAddress::new(family, Route::new(route)),
            FrameContext::new(
                7,
                ChannelId::Sub,
                MessageType::new(700),
                encode_schedule_create(route, "* * * * *", b""),
                family,
            ),
        ))
        .expect("deliver create");
        receive_envelope(&mailbox, "create reply");
    };
    create(route);
    store.report_unknown_after_next_applied_commit_for_tests();
    store.fail_next_load_for_tests();
    create("schedule://acme/jobs/other/run");
    store.fail_next_load_for_tests();

    // Act
    let result = sink.run_now(family, route.to_string(), Duration::from_secs(1));

    // Assert
    assert!(result.is_err(), "expected a storage error, got {result:?}");
}
