use super::super::model::ScheduleDomainCommand;
use super::*;
use fitz_core::runtime::FamilyActorLane;

#[test]
fn should_not_retain_subscription_when_subscribe_response_cannot_be_delivered() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 7;
    let route = "schedule://acme/jobs/undeliverable/run";
    let schedule_address = RouteAddress::new(family, Route::new(route));
    let subscriber_address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let router = Arc::new(Router::new());
    let subscriber_mailbox = Arc::new(Mailbox::new(1));
    router.register(subscriber_address.clone(), subscriber_mailbox.clone());
    subscriber_mailbox
        .sender()
        .try_send(Envelope::new(subscriber_address.clone(), 1_u8))
        .expect("fill subscriber mailbox");
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(crate::testkit::create_test_engine_with_cfs(vec![1])),
        router,
        crate::control::admin::AdminReadModel::new(),
    )
    .with_metrics(metrics.clone());
    let (reply, counts) = crossbeam_channel::bounded(1);

    // Act
    sink.deliver(Envelope::from_route(
        subscriber_address,
        schedule_address,
        FrameContext::new(
            session_id,
            ChannelId::Sub,
            MessageType::new(703),
            encode_schedule_subscribe(route),
            family,
        ),
    ))
    .expect("deliver schedule subscription");
    // A control request could overtake SUBSCRIBE. Read behind it on the same lane.
    sink.try_send(
        family,
        FamilyActorLane::Normal,
        ScheduleDomainCommand::ReadLiveCounts(reply),
    )
    .expect("queue count after SUBSCRIBE");
    let counts = counts
        .recv_timeout(Duration::from_secs(5))
        .expect("read counts after the failed response");

    // Assert
    assert_eq!(
        metrics.counter_get(crate::domain::metrics::METRIC_RESPONSE_DROPS_TOTAL),
        1
    );
    assert_eq!(counts.subscriptions, 0);
    assert_eq!(sink.subscription_count(), 0);
}

#[test]
fn should_enforce_schedule_registration_quotas_per_session() {
    // Arrange
    let exact_fixture = create_unsubscribe_fixture();
    for index in 0..fitz_core::domains::subscription_state::MAX_TOTAL_REGISTRATIONS_PER_SESSION {
        let route = format!("schedule://acme/jobs/resource-{index}/run");
        let address = RouteAddress::new(exact_fixture.family, Route::new(&route));
        subscribe_fixture_route(
            &exact_fixture,
            &address,
            &route,
            "subscribe exact schedule route",
        );
    }
    let wildcard_fixture = create_unsubscribe_fixture();
    for index in 0..fitz_core::domains::subscription_state::MAX_WILDCARD_REGISTRATIONS_PER_SESSION {
        let route = format!("schedule://acme/jobs/area{index}/*");
        let address = RouteAddress::new(wildcard_fixture.family, Route::new(&route));
        subscribe_fixture_route(
            &wildcard_fixture,
            &address,
            &route,
            "subscribe wildcard schedule route",
        );
    }

    // Act
    let exact_overflow = "schedule://acme/jobs/overflow/run";
    let exact_overflow_address =
        RouteAddress::new(exact_fixture.family, Route::new(exact_overflow));
    subscribe_fixture_route(
        &exact_fixture,
        &exact_overflow_address,
        exact_overflow,
        "subscribe over-limit exact schedule route",
    );
    let wildcard_overflow = "schedule://acme/jobs/overflow/*";
    let wildcard_overflow_address =
        RouteAddress::new(wildcard_fixture.family, Route::new(wildcard_overflow));
    subscribe_fixture_route(
        &wildcard_fixture,
        &wildcard_overflow_address,
        wildcard_overflow,
        "subscribe over-limit wildcard schedule route",
    );

    // Assert
    assert_eq!(
        exact_fixture.sink.subscription_count(),
        fitz_core::domains::subscription_state::MAX_TOTAL_REGISTRATIONS_PER_SESSION
    );
    assert_eq!(
        wildcard_fixture.sink.subscription_count(),
        fitz_core::domains::subscription_state::MAX_WILDCARD_REGISTRATIONS_PER_SESSION
    );
}

struct UnsubscribeFixture {
    family: RouteFamily,
    session_id: u64,
    removed_route: &'static str,
    retained_route: &'static str,
    removed_address: RouteAddress,
    retained_address: RouteAddress,
    subscriber_address: RouteAddress,
    subscriber_mailbox: Arc<Mailbox>,
    sink: ScheduleDomain,
}

fn create_unsubscribe_fixture() -> UnsubscribeFixture {
    let family = RouteFamily::new(1);
    let session_id = 7;
    let removed_route = "schedule://acme/jobs/nightly/run";
    let retained_route = "schedule://acme/jobs/weekly/report";
    let removed_address = RouteAddress::new(family, Route::new(removed_route));
    let retained_address = RouteAddress::new(family, Route::new(retained_route));
    let subscriber_address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(Router::new());
    let subscriber_mailbox = Arc::new(Mailbox::new(16));
    router.register(subscriber_address.clone(), subscriber_mailbox.clone());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        router,
        admin_read_model,
    );

    UnsubscribeFixture {
        family,
        session_id,
        removed_route,
        retained_route,
        removed_address,
        retained_address,
        subscriber_address,
        subscriber_mailbox,
        sink,
    }
}

fn subscribe_fixture_route(
    fixture: &UnsubscribeFixture,
    address: &RouteAddress,
    route: &str,
    label: &str,
) {
    fixture
        .sink
        .deliver(Envelope::from_route(
            fixture.subscriber_address.clone(),
            address.clone(),
            FrameContext::new(
                fixture.session_id,
                ChannelId::Sub,
                MessageType::new(703),
                encode_schedule_subscribe(route),
                fixture.family,
            ),
        ))
        .expect(label);
    let _subscribe_ack = receive_envelope(&fixture.subscriber_mailbox, label);
}

fn unsubscribe_fixture_route(
    fixture: &UnsubscribeFixture,
    address: &RouteAddress,
    route: &str,
) -> u8 {
    fixture
        .sink
        .deliver(Envelope::from_route(
            fixture.subscriber_address.clone(),
            address.clone(),
            FrameContext::new(
                fixture.session_id,
                ChannelId::Sub,
                MessageType::new(704),
                encode_schedule_subscribe(route),
                fixture.family,
            ),
        ))
        .expect("unsubscribe removed schedule route");
    let unsubscribe_envelope =
        receive_envelope(&fixture.subscriber_mailbox, "unsubscribe ack envelope");
    let unsubscribe_frame = unsubscribe_envelope
        .into_payload::<FrameContext>()
        .expect("unsubscribe ack frame");
    let mut unsubscribe_decoder = PayloadDecoder::new(&unsubscribe_frame.payload);
    let unsubscribe_status = unsubscribe_decoder.get_u8().expect("unsubscribe status");
    assert!(unsubscribe_decoder.is_complete());
    unsubscribe_status
}

fn publish_fixture_event(fixture: &UnsubscribeFixture, route: &str, payload: &'static [u8]) {
    fixture
        .sink
        .deliver(Envelope::new(
            RouteAddress::new(fixture.family, Route::new("schedule://events/test")),
            fitz_core::runtime::DomainPublishEvent::new(
                fixture.family,
                Route::new(route),
                Bytes::from_static(payload),
            ),
        ))
        .expect("deliver schedule event");
}

fn receive_schedule_notify_payload(mailbox: &Mailbox, label: &str) -> Bytes {
    let notify_envelope = receive_envelope(mailbox, label);
    let notify_frame = notify_envelope
        .into_payload::<FrameContext>()
        .expect("schedule notify frame");
    assert_eq!(notify_frame.msg_type.as_u16(), 705);
    let mut notify_decoder = PayloadDecoder::new(&notify_frame.payload);
    let _subscription_id = notify_decoder.get_u64().expect("notify subscription id");
    let _route = notify_decoder.get_string().expect("notify exact route");
    let notified_payload = notify_decoder.get_bytes().expect("notify payload");
    assert!(notify_decoder.is_complete());
    notified_payload
}

#[test]
fn should_publish_schedule_notify_to_subscribers_when_due() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 7;
    let schedule_route = "schedule://acme/jobs/nightly/run";
    let schedule_address = RouteAddress::new(family, Route::new(schedule_route));
    let subscriber_address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(Router::new());
    let subscriber_mailbox = Arc::new(Mailbox::new(8));
    router.register(subscriber_address.clone(), subscriber_mailbox.clone());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        router.clone(),
        admin_read_model,
    ));
    router.register_domain_pattern("schedule", sink.clone());

    let create_ctx = FrameContext::new(
        session_id,
        ChannelId::Sub,
        MessageType::new(700),
        encode_schedule_create(schedule_route, "* * * * *", b"nightly"),
        family,
    );
    let subscribe_ctx = FrameContext::new(
        session_id,
        ChannelId::Sub,
        MessageType::new(703),
        encode_schedule_subscribe(schedule_route),
        family,
    );

    sink.deliver(Envelope::from_route(
        subscriber_address.clone(),
        schedule_address.clone(),
        create_ctx,
    ))
    .expect("create schedule");
    let _create_ack = receive_envelope(&subscriber_mailbox, "create ack envelope");
    wait_for_schedule_count(&sink, 1);

    // Act
    sink.deliver(Envelope::from_route(
        subscriber_address.clone(),
        schedule_address,
        subscribe_ctx,
    ))
    .expect("subscribe schedule");
    let subscribe_envelope = receive_envelope(&subscriber_mailbox, "subscribe ack envelope");
    let subscribe_frame = subscribe_envelope
        .into_payload::<FrameContext>()
        .expect("subscribe ack frame");
    let mut subscribe_decoder = PayloadDecoder::new(&subscribe_frame.payload);
    let _subscribe_status = subscribe_decoder.get_u8().expect("subscribe status");
    let subscription_id = subscribe_decoder
        .get_optional_u64()
        .expect("subscription id")
        .expect("subscription id present");
    wait_for_subscription_count(&sink, 1);

    sink.prepare_actor_scan_for_tests(family, 1);

    sink.scan_due_schedules();

    // Assert
    let notify_envelope = receive_envelope(&subscriber_mailbox, "schedule notify envelope");
    let notify_frame = notify_envelope
        .into_payload::<FrameContext>()
        .expect("schedule notify frame");
    assert_eq!(notify_frame.msg_type.as_u16(), 705);

    let mut notify_decoder = PayloadDecoder::new(&notify_frame.payload);
    let notified_subscription_id = notify_decoder.get_u64().expect("notify subscription id");
    let notified_route = notify_decoder.get_string().expect("notify exact route");
    let notified_payload = notify_decoder.get_bytes().expect("notify payload");

    assert_eq!(notified_subscription_id, subscription_id);
    assert_eq!(notified_route, schedule_route);
    assert_eq!(notified_payload.as_ref(), b"nightly");
    assert!(notify_decoder.is_complete());
}

#[test]
fn should_remove_schedule_subscriptions_given_session_cleanup() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 7;
    let schedule_route = "schedule://acme/jobs/nightly/run";
    let schedule_address = RouteAddress::new(family, Route::new(schedule_route));
    let subscriber_address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(Router::new());
    let subscriber_mailbox = Arc::new(Mailbox::new(8));
    router.register(subscriber_address.clone(), subscriber_mailbox.clone());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        router.clone(),
        admin_read_model,
    ));
    router.register_domain_pattern("schedule", sink.clone());

    sink.deliver(Envelope::from_route(
        subscriber_address.clone(),
        schedule_address.clone(),
        FrameContext::new(
            session_id,
            ChannelId::Sub,
            MessageType::new(700),
            encode_schedule_create(schedule_route, "* * * * *", b"nightly"),
            family,
        ),
    ))
    .expect("create schedule");
    let _create_ack = receive_envelope(&subscriber_mailbox, "create ack envelope");
    wait_for_schedule_count(&sink, 1);
    sink.deliver(Envelope::from_route(
        subscriber_address.clone(),
        schedule_address,
        FrameContext::new(
            session_id,
            ChannelId::Sub,
            MessageType::new(703),
            encode_schedule_subscribe(schedule_route),
            family,
        ),
    ))
    .expect("subscribe schedule");
    let _subscribe_ack = receive_envelope(&subscriber_mailbox, "subscribe ack envelope");
    wait_for_subscription_count(&sink, 1);

    // Act
    sink.deliver(Envelope::new(
        RouteAddress::new(family, Route::new("schedule://cleanup")),
        fitz_core::runtime::SessionCleanup { session_id },
    ))
    .expect("cleanup session");
    wait_for_subscription_count(&sink, 0);
    sink.prepare_actor_scan_for_tests(family, 1);
    sink.scan_due_schedules();
    wait_for_pending_fire_count(&sink, 0);

    // Assert
    assert_eq!(sink.subscription_count(), 0);
    assert_no_envelope(&subscriber_mailbox);
    assert!(sink.subscriptions_are_empty_for_tests());
}

#[test]
fn should_retain_other_schedule_subscription_given_unsubscribe_on_same_session() {
    // Arrange
    let fixture = create_unsubscribe_fixture();
    subscribe_fixture_route(
        &fixture,
        &fixture.removed_address,
        fixture.removed_route,
        "removed subscribe ack envelope",
    );
    subscribe_fixture_route(
        &fixture,
        &fixture.retained_address,
        fixture.retained_route,
        "retained subscribe ack envelope",
    );
    wait_for_subscription_count(&fixture.sink, 2);
    drain_mailbox(&fixture.subscriber_mailbox);

    // Act
    let unsubscribe_status =
        unsubscribe_fixture_route(&fixture, &fixture.removed_address, fixture.removed_route);
    wait_for_subscription_count(&fixture.sink, 1);
    publish_fixture_event(&fixture, fixture.removed_route, b"nightly");
    let removed_notification = fixture
        .subscriber_mailbox
        .receiver()
        .recv_timeout(Duration::from_millis(50));
    publish_fixture_event(&fixture, fixture.retained_route, b"weekly");
    let retained_payload = receive_schedule_notify_payload(
        &fixture.subscriber_mailbox,
        "retained schedule notify envelope",
    );

    // Assert
    assert_eq!(unsubscribe_status, 0);
    assert_eq!(fixture.sink.subscription_count(), 1);
    assert!(removed_notification.is_err());
    assert_eq!(retained_payload.as_ref(), b"weekly");
    assert_no_envelope(&fixture.subscriber_mailbox);
}

#[test]
fn should_deliver_schedule_notify_for_overlapping_exact_plus_wildcard_registrations() {
    // Arrange
    let fixture = create_unsubscribe_fixture();
    let wildcard_route = "schedule://acme/jobs/**";
    let wildcard_address = RouteAddress::new(fixture.family, Route::new(wildcard_route));
    subscribe_fixture_route(
        &fixture,
        &fixture.removed_address,
        fixture.removed_route,
        "exact subscribe ack envelope",
    );
    subscribe_fixture_route(
        &fixture,
        &wildcard_address,
        wildcard_route,
        "wildcard subscribe ack envelope",
    );
    wait_for_subscription_count(&fixture.sink, 2);
    drain_mailbox(&fixture.subscriber_mailbox);

    // Act
    publish_fixture_event(&fixture, fixture.removed_route, b"nightly");
    let first = receive_schedule_notify_payload(
        &fixture.subscriber_mailbox,
        "first overlapping schedule notify",
    );
    let second = receive_schedule_notify_payload(
        &fixture.subscriber_mailbox,
        "second overlapping schedule notify",
    );

    // Assert
    assert_eq!(first.as_ref(), b"nightly");
    assert_eq!(second.as_ref(), b"nightly");
    assert_no_envelope(&fixture.subscriber_mailbox);
}

#[test]
fn should_isolate_wildcard_schedule_registration_by_route_family() {
    // Arrange
    let fixture = create_unsubscribe_fixture();
    let wildcard_route = "schedule://acme/jobs/**";
    let wildcard_address = RouteAddress::new(fixture.family, Route::new(wildcard_route));
    subscribe_fixture_route(
        &fixture,
        &wildcard_address,
        wildcard_route,
        "wildcard subscribe ack envelope",
    );
    wait_for_subscription_count(&fixture.sink, 1);
    drain_mailbox(&fixture.subscriber_mailbox);

    // Act
    fixture
        .sink
        .deliver(Envelope::new(
            RouteAddress::new(RouteFamily::new(2), Route::new("schedule://events/test")),
            fitz_core::runtime::DomainPublishEvent::new(
                RouteFamily::new(2),
                Route::new(fixture.removed_route),
                Bytes::from_static(b"nightly"),
            ),
        ))
        .expect("deliver other-family schedule event");
    let notification = fixture
        .subscriber_mailbox
        .receiver()
        .recv_timeout(Duration::from_millis(50));

    // Assert
    assert!(notification.is_err());
    assert_eq!(fixture.sink.subscription_count(), 1);
}

#[test]
fn should_remove_wildcard_schedule_registration_given_matching_unsubscribe_pattern() {
    // Arrange
    let fixture = create_unsubscribe_fixture();
    let wildcard_route = "schedule://acme/jobs/**";
    let wildcard_address = RouteAddress::new(fixture.family, Route::new(wildcard_route));
    subscribe_fixture_route(
        &fixture,
        &wildcard_address,
        wildcard_route,
        "wildcard subscribe ack envelope",
    );
    wait_for_subscription_count(&fixture.sink, 1);
    drain_mailbox(&fixture.subscriber_mailbox);

    // Act
    let status = unsubscribe_fixture_route(&fixture, &wildcard_address, wildcard_route);
    wait_for_subscription_count(&fixture.sink, 0);
    publish_fixture_event(&fixture, fixture.removed_route, b"nightly");
    let notification = fixture
        .subscriber_mailbox
        .receiver()
        .recv_timeout(Duration::from_millis(50));

    // Assert
    assert_eq!(status, 0);
    assert!(notification.is_err());
    assert!(fixture.sink.subscriptions_are_empty_for_tests());
}

#[test]
fn should_route_schedule_bench_publish_event_through_actor_command() {
    // Arrange
    let fixture = create_unsubscribe_fixture();
    subscribe_fixture_route(
        &fixture,
        &fixture.retained_address,
        fixture.retained_route,
        "retained subscribe ack envelope",
    );
    wait_for_subscription_count(&fixture.sink, 1);
    drain_mailbox(&fixture.subscriber_mailbox);

    // Act
    fixture.sink.stop_actor_for_tests();
    fixture
        .sink
        .bench_publish_event(&fitz_core::runtime::DomainPublishEvent::new(
            fixture.family,
            Route::new(fixture.retained_route),
            Bytes::from_static(b"weekly"),
        ));
    let notification = fixture
        .subscriber_mailbox
        .receiver()
        .recv_timeout(Duration::from_millis(50));

    // Assert
    assert!(!fixture.sink.is_actor_running());
    assert!(notification.is_err());
}

#[test]
fn should_count_live_publish_failure_given_domain_routing_error() {
    // Arrange
    let family = RouteFamily::new(1);
    let schedule_route = "schedule://acme/jobs/orphan/run";
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store.clone()),
        router.clone(),
        admin_read_model,
    ));

    let mut actor = crate::domain::ScheduleActor::new(
        family,
        crate::domain::ScheduleStore::new(store),
        fitz_storage::domains::WritePolicy::Buffered,
    );
    actor
        .create_schedule(
            schedule_route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"orphan"),
        )
        .expect("create schedule");
    actor.bench_prepare_scan(1);
    sink.insert_actor_for_tests(family, actor);
    let mut subscriptions = super::super::model::ScheduleSubscriptionSet::new();
    subscriptions.insert(
        family,
        super::super::model::ScheduleSubscription {
            pattern: fitz_core::runtime::matcher::Pattern::new(schedule_route),
            session_id: 7,
            subscription_id: 1,
            subscriber: RouteAddress::new(family, Route::new("inbox://session/unregistered")),
        },
    );
    subscriptions.insert(
        family,
        super::super::model::ScheduleSubscription {
            pattern: fitz_core::runtime::matcher::Pattern::new(schedule_route),
            session_id: 8,
            subscription_id: 2,
            subscriber: RouteAddress::new(family, Route::new("inbox://session/also-unregistered")),
        },
    );
    sink.insert_subscriptions_for_tests(family, subscriptions);

    assert_eq!(sink.notify_failure_count(), 0, "no failures before scan");

    // Act
    sink.scan_due_schedules();

    // Assert
    wait_for_notify_failure_count(&sink, 1);
    assert_eq!(
        sink.notify_failure_count(),
        1,
        "live publish handoff failure should be counted when domain routing returns an error"
    );
    assert_eq!(
        sink.ack_failure_count(),
        0,
        "ack failure counter must remain zero when the publish itself failed"
    );
}

#[test]
fn should_not_count_rejected_single_candidate_when_a_later_candidate_accepts() {
    // Arrange
    let family = RouteFamily::new(1);
    let schedule_route = "schedule://acme/jobs/nightly/run";
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(Router::new());
    let live_address = RouteAddress::new(family, Route::new("inbox://session/live"));
    let live_mailbox = Arc::new(Mailbox::new(8));
    router.register(live_address.clone(), live_mailbox.clone());
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store.clone()),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let mut actor = crate::domain::ScheduleActor::new(
        family,
        crate::domain::ScheduleStore::new(store),
        fitz_storage::domains::WritePolicy::Buffered,
    );
    actor
        .create_schedule_with_mode(
            schedule_route.to_string(),
            "* * * * *".to_string(),
            crate::domain::ScheduleDeliveryMode::Single,
            Bytes::from_static(b"nightly"),
        )
        .expect("create single-delivery schedule");
    actor.bench_prepare_scan(1);
    sink.insert_actor_for_tests(family, actor);
    let mut subscriptions = super::super::model::ScheduleSubscriptionSet::new();
    for (subscription_id, session_id, subscriber) in [
        (
            1,
            7,
            RouteAddress::new(family, Route::new("inbox://session/stale")),
        ),
        (2, 8, live_address),
    ] {
        subscriptions.insert(
            family,
            super::super::model::ScheduleSubscription {
                pattern: fitz_core::runtime::matcher::Pattern::new(schedule_route),
                session_id,
                subscription_id,
                subscriber,
            },
        );
    }
    sink.insert_subscriptions_for_tests(family, subscriptions);
    sink.reset_round_robin_cursor_for_tests(family, schedule_route);

    // Act
    sink.scan_due_schedules();
    let notification = receive_envelope(&live_mailbox, "accepted single-delivery handoff");
    sink.settle_for_tests();

    // Assert
    assert!(notification.payload::<FrameContext>().is_some());
    assert_eq!(sink.notify_failure_count(), 0);
}

#[test]
fn should_count_failed_domain_publish_once_when_no_matching_handoff_accepts() {
    // Arrange
    let family = RouteFamily::new(1);
    let schedule_route = "schedule://acme/jobs/orphan/run";
    let router = Arc::new(Router::new());
    let sink = ScheduleDomain::new(
        crate::domain::ScheduleStore::new(crate::testkit::create_test_engine_with_cfs(vec![1])),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let mut subscriptions = super::super::model::ScheduleSubscriptionSet::new();
    subscriptions.insert(
        family,
        super::super::model::ScheduleSubscription {
            pattern: fitz_core::runtime::matcher::Pattern::new(schedule_route),
            session_id: 7,
            subscription_id: 1,
            subscriber: RouteAddress::new(family, Route::new("inbox://session/stale")),
        },
    );
    sink.insert_subscriptions_for_tests(family, subscriptions);

    // Act
    sink.bench_publish_event(&fitz_core::runtime::DomainPublishEvent::new(
        family,
        Route::new(schedule_route),
        Bytes::from_static(b"orphan"),
    ));

    // Assert
    assert_eq!(sink.notify_failure_count(), 1);
}
