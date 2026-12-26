use super::*;

#[tokio::test]
async fn should_cleanup_real_rpc_pending_request_on_close() {
    // Arrange
    let family = RouteFamily::new(93);
    let caller_session_id = 1;
    let worker_session_id = 42;
    let rpc_route = "rpc://acme/system/resource/operation";
    let rpc_address = RouteAddress::new(family, Route::new(rpc_route));
    let caller_address = RouteAddress::new(family, Route::new("inbox://session/1"));
    let worker_address = RouteAddress::new(family, Route::new("inbox://session/42"));

    let router = Arc::new(crate::runtime::Router::new());
    let admin_read_model = AdminReadModel::new();
    let rpc_sink = Arc::new(RpcDomain::new_with_families(
        router.clone(),
        admin_read_model.rpc.clone(),
        &[family],
    ));
    let caller_mailbox = Arc::new(Mailbox::new(8));
    let worker_mailbox = Arc::new(Mailbox::new(8));

    router.register(caller_address.clone(), caller_mailbox.clone());
    router.register(worker_address.clone(), worker_mailbox.clone());
    router.register_domain_pattern("rpc", rpc_sink.clone());
    register_fallback_cleanup_domains(&router, DispatchDomain::Rpc);

    let ingress = make_cleanup_ingress(router, admin_read_model);
    let mut worker_session = make_session_info(worker_session_id, TransportKind::WebSocket);
    worker_session.route_family = family;
    ingress.on_open(worker_session).await.unwrap();

    let register_frame = crate::benchkit::build_rpc_subscribe(rpc_route);
    let (register_msg_type, register_payload) =
        crate::benchkit::extract_single_tlv_field(&register_frame);
    rpc_sink
        .deliver(crate::testkit::domain_request(
            worker_address,
            rpc_address.clone(),
            FrameContext::new(
                worker_session_id,
                ChannelId::Rpc,
                MessageType::new(register_msg_type),
                register_payload,
                family,
            ),
        ))
        .expect("register rpc worker");
    let _register_ack = worker_mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("rpc worker register response");

    let request_frame = crate::benchkit::build_rpc_request(rpc_route, b"ping");
    let (request_msg_type, request_payload) =
        crate::benchkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        caller_session_id,
        ChannelId::Rpc,
        MessageType::new(request_msg_type),
        request_payload.clone(),
        family,
    );
    let request = parse_rpc_request(
        caller_session_id,
        family,
        &request_payload,
        request_msg_type,
    );

    rpc_sink
        .deliver(crate::testkit::domain_request(
            caller_address,
            rpc_address,
            request_ctx,
        ))
        .expect("deliver rpc request");

    assert_eq!(rpc_sink.worker_count(), 1);
    assert_eq!(rpc_sink.pending_request_count(), 1);
    let _worker_request = worker_mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("worker request delivery");

    // Act
    ingress
        .on_close(worker_session_id, CloseReason::ClientClose)
        .await;

    // Assert
    assert_eq!(rpc_sink.worker_count(), 0);
    assert_eq!(rpc_sink.pending_request_count(), 0);

    assert_rpc_disconnect_response(&caller_mailbox, request.correlation_id);
}

#[tokio::test]
async fn should_cleanup_real_lease_state_on_close() {
    // Arrange
    let family = RouteFamily::new(94);
    let session_id = 94;
    let lease_route = "lease://acme/locks/resource";
    let lease_address = RouteAddress::new(family, Route::new(lease_route));
    let subscriber_address = RouteAddress::new(family, Route::new("inbox://session/94"));

    let router = Arc::new(crate::runtime::Router::new());
    let admin_read_model = AdminReadModel::new();
    let lease_sink = Arc::new(LeaseDomain::new_with_families(
        router.clone(),
        admin_read_model.lease.clone(),
        &[family],
    ));
    let subscriber_mailbox = Arc::new(Mailbox::new(8));

    router.register(subscriber_address.clone(), subscriber_mailbox.clone());
    router.register_domain_pattern("lease", lease_sink.clone());
    register_fallback_cleanup_domains(&router, DispatchDomain::Lease);

    let ingress = make_cleanup_ingress(router, admin_read_model.clone());
    let mut session = make_session_info(session_id, TransportKind::WebSocket);
    session.route_family = family;
    ingress.on_open(session).await.unwrap();

    lease_sink
        .deliver(crate::testkit::domain_request(
            subscriber_address.clone(),
            lease_address.clone(),
            FrameContext::new(
                session_id,
                ChannelId::Sub,
                MessageType::new(400),
                encode_lease_acquire(lease_route, "", 30),
                family,
            ),
        ))
        .expect("acquire lease");
    lease_sink
        .deliver(crate::testkit::domain_request(
            subscriber_address,
            lease_address,
            FrameContext::new(
                session_id,
                ChannelId::Sub,
                MessageType::new(407),
                encode_lease_subscribe(lease_route),
                family,
            ),
        ))
        .expect("subscribe lease route");

    wait_for_lease_count(&lease_sink, 1);
    wait_for_lease_subscription_count(&lease_sink, 1);
    wait_for_admin_lease_count(&admin_read_model, 1);
    assert_eq!(lease_sink.lease_count(), 1);
    assert_eq!(lease_sink.subscription_count(), 1);
    assert_eq!(admin_read_model.leases(None).len(), 1);
    drain_mailbox(&subscriber_mailbox);

    // Act
    ingress.on_close(session_id, CloseReason::ClientClose).await;
    lease_sink
        .deliver(Envelope::new(
            RouteAddress::new(family, Route::new("lease://events")),
            crate::runtime::DomainPublishEvent::new(
                family,
                Route::new(lease_route),
                Bytes::from_static(b"expired"),
            ),
        ))
        .expect("publish lease event after cleanup");

    // Assert
    wait_for_lease_count(&lease_sink, 0);
    wait_for_lease_subscription_count(&lease_sink, 0);
    wait_for_admin_lease_count(&admin_read_model, 0);
    assert_eq!(lease_sink.lease_count(), 0);
    assert_eq!(lease_sink.subscription_count(), 0);
    assert!(admin_read_model.leases(None).is_empty());
    assert!(subscriber_mailbox.receiver().try_recv().is_err());
}

#[tokio::test]
async fn should_cleanup_real_schedule_subscription_on_close() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 95;
    let schedule_route = "schedule://acme/jobs/nightly/run";
    let schedule_address = RouteAddress::new(family, Route::new(schedule_route));
    let subscriber_address = RouteAddress::new(family, Route::new("inbox://session/95"));

    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(crate::runtime::Router::new());
    let admin_read_model = AdminReadModel::new();
    let schedule_sink = Arc::new(ScheduleDomain::new(
        crate::testkit::domain_internals::schedule::ScheduleStore::new(store),
        router.clone(),
        admin_read_model.schedule.clone(),
    ));
    let subscriber_mailbox = Arc::new(Mailbox::new(8));

    router.register(subscriber_address.clone(), subscriber_mailbox.clone());
    router.register_domain_pattern("schedule", schedule_sink.clone());
    register_fallback_cleanup_domains(&router, DispatchDomain::Schedule);

    let ingress = make_cleanup_ingress(router, admin_read_model);
    let mut session = make_session_info(session_id, TransportKind::WebSocket);
    session.route_family = family;
    ingress.on_open(session).await.unwrap();

    schedule_sink
        .deliver(crate::testkit::domain_request(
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
    let _create_ack = receive_frame(&subscriber_mailbox, "schedule create ack");
    wait_for_schedule_count(&schedule_sink, 1);

    schedule_sink
        .deliver(crate::testkit::domain_request(
            subscriber_address,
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
    let _subscribe_ack = receive_frame(&subscriber_mailbox, "schedule subscribe ack");
    wait_for_schedule_subscription_count(&schedule_sink, 1);

    // Act
    ingress.on_close(session_id, CloseReason::ClientClose).await;

    // Assert
    wait_for_schedule_count(&schedule_sink, 1);
    wait_for_schedule_subscription_count(&schedule_sink, 0);
    assert!(subscriber_mailbox.receiver().try_recv().is_err());
}

#[tokio::test]
async fn should_remove_real_stream_session_lifecycle_state_on_close() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 96;
    let stream_route = "stream://acme/logs/events";
    let stream_pattern = "stream://acme/logs/*";
    let source_address = RouteAddress::new(family, Route::new("inbox://session/96"));
    let stream_address = RouteAddress::new(family, Route::new(stream_route));

    let store = crate::benchkit::create_bench_store();
    let router = Arc::new(crate::runtime::Router::new());
    let admin_read_model = AdminReadModel::new();
    let stream_sink = Arc::new(
        StreamDomain::try_new(
            store,
            router.clone(),
            admin_read_model.stream.clone(),
            crate::domains::stream::StreamStorageWriteOptions::local(),
        )
        .expect("create Stream cleanup test sink"),
    );
    let source_mailbox = Arc::new(Mailbox::new(8));

    router.register(source_address.clone(), source_mailbox.clone());
    router.register_domain_pattern("stream", stream_sink.clone());
    register_fallback_cleanup_domains(&router, DispatchDomain::Stream);

    let ingress = make_cleanup_ingress(router, admin_read_model);
    let mut session = make_session_info(session_id, TransportKind::WebSocket);
    session.route_family = family;
    ingress.on_open(session).await.unwrap();

    let begin_frame = crate::benchkit::build_stream_begin(stream_route);
    let (begin_msg_type, begin_payload) = crate::benchkit::extract_single_tlv_field(&begin_frame);
    stream_sink
        .deliver(crate::testkit::domain_request(
            source_address.clone(),
            stream_address.clone(),
            FrameContext::new(
                session_id,
                ChannelId::Pub,
                MessageType::new(begin_msg_type),
                begin_payload,
                family,
            ),
        ))
        .expect("begin stream session");

    let envelope = source_mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("stream begin response");
    let begin_response = crate::benchkit::live_sink::frame_context_from_envelope(&envelope)
        .expect("stream begin response frame");
    let _stream_session_id =
        crate::benchkit::parse_stream_session_id(begin_response.payload.as_ref())
            .expect("stream session id");

    let subscribe_frame = crate::benchkit::build_stream_subscribe(stream_pattern);
    let (subscribe_msg_type, subscribe_payload) =
        crate::benchkit::extract_single_tlv_field(&subscribe_frame);
    stream_sink
        .deliver(crate::testkit::domain_request(
            source_address,
            stream_address,
            FrameContext::new(
                session_id,
                ChannelId::Pub,
                MessageType::new(subscribe_msg_type),
                subscribe_payload,
                family,
            ),
        ))
        .expect("subscribe stream pattern");
    let _subscribe_response = source_mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("stream subscribe response");

    assert_eq!(stream_sink.append_session_count(), 1);
    assert_eq!(stream_sink.subscription_count(), 1);

    // Act
    ingress.on_close(session_id, CloseReason::ClientClose).await;

    // Assert
    assert_eq!(stream_sink.append_session_count(), 0);
    assert_eq!(stream_sink.subscription_count(), 0);
    assert!(source_mailbox.receiver().try_recv().is_err());
}

#[tokio::test]
async fn should_cleanup_real_kv_transaction_on_close() {
    // Arrange
    let family = RouteFamily::new(1);
    let first_session_id = 97;
    let second_session_id = 98;
    let kv_route = "kv://acme/app/users";
    let kv_address = RouteAddress::new(family, Route::new(kv_route));
    let first_address = RouteAddress::new(family, Route::new("inbox://session/97"));
    let second_address = RouteAddress::new(family, Route::new("inbox://session/98"));

    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let router = Arc::new(crate::runtime::Router::new());
    let admin_read_model = AdminReadModel::new();
    let kv_sink = Arc::new(KvDomain::new(
        store,
        router.clone(),
        admin_read_model.kv.clone(),
    ));
    let first_mailbox = Arc::new(Mailbox::new(8));
    let second_mailbox = Arc::new(Mailbox::new(8));

    router.register(first_address.clone(), first_mailbox.clone());
    router.register(second_address.clone(), second_mailbox.clone());
    router.register_domain_pattern("kv", kv_sink.clone());
    register_fallback_cleanup_domains(&router, DispatchDomain::Kv);

    let ingress = make_cleanup_ingress(router, admin_read_model);
    let mut first_session = make_session_info(first_session_id, TransportKind::WebSocket);
    first_session.route_family = family;
    ingress.on_open(first_session).await.unwrap();

    let first_begin = crate::benchkit::build_kv_begin(kv_route, 1);
    let (first_begin_msg_type, first_begin_payload) =
        crate::benchkit::extract_single_tlv_field(&first_begin);
    kv_sink
        .deliver(crate::testkit::domain_request(
            first_address,
            kv_address.clone(),
            FrameContext::new(
                first_session_id,
                ChannelId::Pub,
                MessageType::new(first_begin_msg_type),
                first_begin_payload,
                family,
            ),
        ))
        .expect("begin first KV transaction");

    let first_begin_response = receive_frame(&first_mailbox, "first begin response");
    let first_tx_id = crate::benchkit::parse_kv_tx_id(first_begin_response.payload.as_ref())
        .expect("first tx id");

    assert_eq!(first_begin_response.payload[0], 0);
    assert!(first_tx_id > 0);
    wait_for_kv_active_transaction_count(&kv_sink, 1);

    // Act
    ingress
        .on_close(first_session_id, CloseReason::ClientClose)
        .await;

    // Assert
    wait_for_kv_active_transaction_count(&kv_sink, 0);

    let second_begin = crate::benchkit::build_kv_begin(kv_route, 1);
    let (second_begin_msg_type, second_begin_payload) =
        crate::benchkit::extract_single_tlv_field(&second_begin);
    kv_sink
        .deliver(crate::testkit::domain_request(
            second_address,
            kv_address,
            FrameContext::new(
                second_session_id,
                ChannelId::Pub,
                MessageType::new(second_begin_msg_type),
                second_begin_payload,
                family,
            ),
        ))
        .expect("begin second KV transaction");

    let second_begin_response = receive_frame(&second_mailbox, "second begin response");
    let second_tx_id = crate::benchkit::parse_kv_tx_id(second_begin_response.payload.as_ref())
        .expect("second tx id");

    assert_eq!(second_begin_response.payload[0], 0);
    assert!(second_tx_id > 0);
    wait_for_kv_active_transaction_count(&kv_sink, 1);
    assert!(first_mailbox.receiver().try_recv().is_err());
}
