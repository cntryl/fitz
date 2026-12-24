use super::*;

#[test]
fn should_confirm_rpc_family_cleanup_before_reporting_delivery() {
    // Arrange
    let family = RouteFamily::new(1);
    let sink = RpcDomain::new_with_families(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
        &[family],
    );
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_family_actor_for_tests(family, entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("RPC family actor should block");
    let (result_tx, result_rx) = crossbeam_channel::bounded(1);

    // Act
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let result = sink.deliver_high_priority(Envelope::new(
                RouteAddress::new(family, Route::new("rpc://cleanup")),
                fitz_core::runtime::SessionCleanup { session_id: 7 },
            ));
            let _ = result_tx.send(result);
        });
        let early_result = result_rx.recv_timeout(Duration::from_millis(50));
        let returned_early = early_result.is_ok();
        release_tx.send(()).expect("release RPC family actor");
        let final_result = early_result.unwrap_or_else(|_| {
            result_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("RPC cleanup result")
        });

        // Assert
        assert!(!returned_early, "cleanup returned before it executed");
        assert_eq!(final_result, Ok(()));
    });
}

#[test]
fn should_remove_only_matching_pending_given_worker_unsubscribe() {
    // Arrange
    let family = RouteFamily::new(1);
    let mut state = RpcState::new();
    let removed_route = Route::new("rpc://bench/system/resource/operation");
    let retained_route = Route::new("rpc://bench/system/resource/other");
    let removed_worker_addr = RouteAddress::new(family, removed_route.clone());
    let retained_worker_addr = RouteAddress::new(family, retained_route.clone());
    let removed_correlation_id = uuid::Uuid::new_v4();
    let retained_correlation_id = uuid::Uuid::new_v4();

    state.register_registration(test_rpc_worker(family, &removed_route, 42));
    state.register_registration(test_rpc_worker(family, &retained_route, 42));
    let removed_registration_id = state
        .registration_id_for(&removed_worker_addr, 42)
        .expect("removed registration id");
    let retained_registration_id = state
        .registration_id_for(&retained_worker_addr, 42)
        .expect("retained registration id");
    state.pending.track_pending(
        removed_correlation_id,
        test_pending_request_with_registration(
            family,
            &removed_route,
            99,
            42,
            removed_registration_id,
            Instant::now() + Duration::from_secs(30),
        ),
    );
    state.pending.track_pending(
        retained_correlation_id,
        test_pending_request_with_registration(
            family,
            &retained_route,
            100,
            42,
            retained_registration_id,
            Instant::now() + Duration::from_secs(30),
        ),
    );

    // Act
    let cleanup = state.unregister_registration(&removed_worker_addr, 42);

    // Assert
    assert_eq!(cleanup.removed_registrations, 1);
    assert_eq!(cleanup.removed_pending, 1);
    assert_eq!(cleanup.pending_len, 1);
    assert_eq!(cleanup.disconnect_deliveries.len(), 1);
    assert_eq!(
        cleanup.disconnect_deliveries[0].correlation_id,
        removed_correlation_id
    );
    assert!(
        state
            .pending
            .get_pending(&RpcCorrelationKey {
                family,
                correlation_id: removed_correlation_id,
            })
            .is_none(),
        "removed worker pending should no longer be tracked"
    );
    let retained_pending = state
        .pending
        .get_pending(&RpcCorrelationKey {
            family,
            correlation_id: retained_correlation_id,
        })
        .expect("retained worker pending should remain tracked");
    assert_eq!(retained_pending.worker_addr, retained_worker_addr);
    assert_eq!(state.pending.len(), 1);
    assert_eq!(state.route_count(), 0);
}

#[test]
fn should_forward_worker_disconnect_error_given_rpc_unsubscribe() {
    // Arrange
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(RpcDomain::new(router.clone(), admin_read_model));
    let family = RouteFamily::new(1);
    let request_route = Route::new("rpc://bench/system/resource/operation");
    let request_addr = RouteAddress::new(family, request_route.clone());
    let request_source = session_inbox_address(family, 1);
    let worker_source = session_inbox_address(family, 42);
    let reply_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let reply_sink = Arc::new(CaptureRpcFrameSink {
        frames: reply_frames.clone(),
    });
    let worker_sink = Arc::new(CaptureRpcFrameSink {
        frames: worker_frames.clone(),
    });
    router.register(request_source.clone(), reply_sink as Arc<dyn MailboxSink>);
    router.register(worker_source.clone(), worker_sink as Arc<dyn MailboxSink>);
    sink.register_registration_for_tests(RpcWorker::with_stats(
        request_addr.clone(),
        worker_source.clone(),
        42,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    let request_frame = crate::testkit::build_rpc_request(request_route.as_str(), b"ping");
    let (request_msg_type, request_payload) =
        crate::testkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        1,
        crate::wire::frame::ChannelId::Rpc,
        crate::wire::message::MessageType::new(request_msg_type),
        request_payload.clone(),
        family,
    );
    let request =
        match crate::wire::rpc_codec::parse_request(&request_ctx, &request_payload, family)
            .expect("parse rpc request")
        {
            crate::domain::protocol::RpcMessage::Request(request) => request,
            other => panic!("expected rpc request, found {other:?}"),
        };
    let unsubscribe_payload = {
        let mut encoder = crate::wire::payload_codec::PayloadEncoder::new();
        encoder.put_string(request_route.as_str());
        encoder.finish()
    };

    // Act
    sink.deliver(Envelope::from_route(
        request_source,
        request_addr.clone(),
        request_ctx,
    ))
    .expect("deliver request");
    sink.deliver(Envelope::from_route(
        worker_source,
        request_addr,
        FrameContext::new(
            42,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(301),
            bytes::Bytes::from(unsubscribe_payload),
            family,
        ),
    ))
    .expect("unsubscribe worker");

    // Assert
    assert_eq!(sink.pending_request_count(), 0);
    assert_eq!(sink.worker_count(), 0);
    let reply_frames = reply_frames.lock();
    assert_eq!(reply_frames.len(), 1);
    assert_eq!(reply_frames[0].msg_type.as_u16(), 303);
    let error_response = parse_forwarded_rpc_response(&reply_frames[0]);
    assert_eq!(error_response.correlation_id, request.correlation_id);
    assert_eq!(error_response.seq, 0);
    assert!(error_response.stream_end);
    assert_rpc_code_error(
        error_response.body.as_ref(),
        crate::wire::error_codes::rpc::ERR_WORKER_NOT_FOUND,
        RPC_WORKER_NOT_FOUND_ERROR,
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn should_retain_other_worker_route_given_rpc_unsubscribe_on_same_session() {
    // Arrange
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(RpcDomain::new(router.clone(), admin_read_model));
    let family = RouteFamily::new(1);
    let removed_route = Route::new("rpc://bench/system/resource/operation");
    let retained_route = Route::new("rpc://bench/system/resource/other");
    let removed_addr = RouteAddress::new(family, removed_route.clone());
    let retained_addr = RouteAddress::new(family, retained_route.clone());
    let request_source = session_inbox_address(family, 1);
    let worker_source = session_inbox_address(family, 42);
    let reply_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let reply_sink = Arc::new(CaptureRpcFrameSink {
        frames: reply_frames.clone(),
    });
    let worker_sink = Arc::new(CaptureRpcFrameSink {
        frames: worker_frames.clone(),
    });
    router.register(request_source.clone(), reply_sink as Arc<dyn MailboxSink>);
    router.register(worker_source.clone(), worker_sink as Arc<dyn MailboxSink>);
    sink.register_registration_for_tests(RpcWorker::with_stats(
        removed_addr.clone(),
        worker_source.clone(),
        42,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    sink.register_registration_for_tests(RpcWorker::with_stats(
        retained_addr.clone(),
        worker_source.clone(),
        42,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    let unsubscribe_payload = {
        let mut encoder = crate::wire::payload_codec::PayloadEncoder::new();
        encoder.put_string(removed_route.as_str());
        encoder.finish()
    };
    let request_frame = crate::testkit::build_rpc_request(retained_route.as_str(), b"ping");
    let (request_msg_type, request_payload) =
        crate::testkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        1,
        crate::wire::frame::ChannelId::Rpc,
        crate::wire::message::MessageType::new(request_msg_type),
        request_payload.clone(),
        family,
    );
    let request =
        match crate::wire::rpc_codec::parse_request(&request_ctx, &request_payload, family)
            .expect("parse rpc request")
        {
            crate::domain::protocol::RpcMessage::Request(request) => request,
            other => panic!("expected rpc request, found {other:?}"),
        };
    let response_payload = crate::wire::rpc_codec::encode_response_message(
        &crate::domain::protocol::RpcResponse::single(
            request.correlation_id,
            bytes::Bytes::from_static(b"ok"),
        ),
    );

    // Act
    sink.deliver(Envelope::from_route(
        worker_source.clone(),
        removed_addr,
        FrameContext::new(
            42,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(301),
            bytes::Bytes::from(unsubscribe_payload),
            family,
        ),
    ))
    .expect("unsubscribe removed worker route");
    sink.deliver(Envelope::from_route(
        request_source,
        retained_addr.clone(),
        request_ctx,
    ))
    .expect("dispatch request to retained route");
    sink.deliver(Envelope::from_route(
        worker_source,
        retained_addr,
        FrameContext::new(
            42,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(303),
            bytes::Bytes::from(response_payload),
            family,
        ),
    ))
    .expect("deliver retained worker response");

    // Assert
    assert_eq!(sink.worker_count(), 1);
    assert_eq!(sink.pending_request_count(), 0);

    let reply_frames = reply_frames.lock();
    assert_eq!(reply_frames.len(), 1);
    assert_eq!(reply_frames[0].msg_type.as_u16(), 303);
    let forwarded_response = parse_forwarded_rpc_response(&reply_frames[0]);
    assert_eq!(forwarded_response.correlation_id, request.correlation_id);
    assert_eq!(forwarded_response.seq, 0);
    assert!(forwarded_response.stream_end);
    assert_eq!(forwarded_response.body.as_ref(), b"ok");

    let worker_frames = worker_frames.lock();
    assert_eq!(worker_frames.len(), 2);
    assert_eq!(worker_frames[0].msg_type.as_u16(), 301);
    assert_eq!(worker_frames[0].payload[0], 0);
    assert_eq!(worker_frames[1].msg_type.as_u16(), 302);
}

#[test]
fn should_forward_worker_disconnect_error_given_rpc_session_cleanup() {
    // Arrange
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(RpcDomain::new(router.clone(), admin_read_model));
    let family = RouteFamily::new(1);
    let request_route = Route::new("rpc://bench/system/resource/operation");
    let request_addr = RouteAddress::new(family, request_route.clone());
    let request_source = session_inbox_address(family, 1);
    let worker_source = session_inbox_address(family, 42);
    let reply_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let reply_sink = Arc::new(CaptureRpcFrameSink {
        frames: reply_frames.clone(),
    });
    let worker_sink = Arc::new(CaptureRpcFrameSink {
        frames: worker_frames.clone(),
    });
    router.register(request_source.clone(), reply_sink as Arc<dyn MailboxSink>);
    router.register(worker_source.clone(), worker_sink as Arc<dyn MailboxSink>);
    sink.register_registration_for_tests(test_rpc_worker(family, &request_route, 42));
    let request_frame = crate::testkit::build_rpc_request(request_route.as_str(), b"ping");
    let (request_msg_type, request_payload) =
        crate::testkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        1,
        crate::wire::frame::ChannelId::Rpc,
        crate::wire::message::MessageType::new(request_msg_type),
        request_payload.clone(),
        family,
    );
    let request =
        match crate::wire::rpc_codec::parse_request(&request_ctx, &request_payload, family)
            .expect("parse rpc request")
        {
            crate::domain::protocol::RpcMessage::Request(request) => request,
            other => panic!("expected rpc request, found {other:?}"),
        };

    // Act
    sink.deliver(Envelope::from_route(
        request_source,
        request_addr,
        request_ctx,
    ))
    .expect("deliver request");
    sink.deliver(Envelope::new(
        RouteAddress::new(family, Route::new("rpc://cleanup")),
        fitz_core::runtime::SessionCleanup { session_id: 42 },
    ))
    .expect("cleanup worker session");

    // Assert
    assert_eq!(sink.pending_request_count(), 0);
    assert_eq!(sink.worker_count(), 0);
    let reply_frames = reply_frames.lock();
    assert_eq!(reply_frames.len(), 1);
    assert_eq!(reply_frames[0].msg_type.as_u16(), 303);
    let error_response = parse_forwarded_rpc_response(&reply_frames[0]);
    assert_eq!(error_response.correlation_id, request.correlation_id);
    assert_eq!(error_response.seq, 0);
    assert!(error_response.stream_end);
    assert_rpc_code_error(
        error_response.body.as_ref(),
        crate::wire::error_codes::rpc::ERR_WORKER_NOT_FOUND,
        RPC_WORKER_NOT_FOUND_ERROR,
    );
}

#[test]
fn should_reject_worker_response_when_correlation_missing_given_rpc_sink() {
    // Arrange
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(
        RpcDomain::new(router.clone(), admin_read_model)
            .with_request_timeout(Duration::from_millis(250)),
    );
    let family = RouteFamily::new(1);
    let request_route = Route::new("rpc://bench/system/resource/operation");
    let request_addr = RouteAddress::new(family, request_route.clone());
    let request_source = session_inbox_address(family, 1);
    let worker_source = session_inbox_address(family, 42);
    let reply_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let reply_sink = Arc::new(CaptureRpcFrameSink {
        frames: reply_frames.clone(),
    });
    let worker_sink = Arc::new(CaptureRpcFrameSink {
        frames: worker_frames.clone(),
    });
    router.register(request_source.clone(), reply_sink as Arc<dyn MailboxSink>);
    router.register(worker_source.clone(), worker_sink as Arc<dyn MailboxSink>);
    sink.register_registration_for_tests(RpcWorker::with_stats(
        request_addr.clone(),
        worker_source.clone(),
        42,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    let request_frame = crate::testkit::build_rpc_request(request_route.as_str(), b"ping");
    let (request_msg_type, request_payload) =
        crate::testkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        1,
        crate::wire::frame::ChannelId::Rpc,
        crate::wire::message::MessageType::new(request_msg_type),
        request_payload,
        family,
    );
    let orphan_correlation_id = uuid::Uuid::new_v4();
    let orphan_response_payload = crate::wire::rpc_codec::encode_response_message(
        &crate::domain::protocol::RpcResponse::single(
            orphan_correlation_id,
            bytes::Bytes::from_static(b"wrong"),
        ),
    );

    // Act
    sink.deliver(Envelope::from_route(
        request_source,
        request_addr.clone(),
        request_ctx,
    ))
    .expect("deliver request");
    sink.deliver(Envelope::from_route(
        worker_source,
        request_addr,
        FrameContext::new(
            42,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(303),
            bytes::Bytes::from(orphan_response_payload),
            family,
        ),
    ))
    .expect("deliver orphan response");

    // Assert
    assert_eq!(sink.pending_request_count(), 1);
    let reply_frames = reply_frames.lock();
    assert_eq!(reply_frames.len(), 0);
    let worker_frames = worker_frames.lock();
    assert_eq!(worker_frames.len(), 2);
    assert_eq!(worker_frames[0].msg_type.as_u16(), 302);
    assert_eq!(worker_frames[1].msg_type.as_u16(), 303);
    let error_response = parse_forwarded_rpc_response(&worker_frames[1]);
    assert_eq!(error_response.correlation_id, orphan_correlation_id);
    assert_eq!(error_response.seq, 0);
    assert!(error_response.stream_end);
    assert_rpc_code_error(
        error_response.body.as_ref(),
        crate::wire::error_codes::rpc::ERR_CORRELATION_NOT_FOUND,
        RPC_CORRELATION_NOT_FOUND_ERROR,
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn should_reject_worker_response_from_non_owner_session_given_rpc_sink() {
    // Arrange
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(RpcDomain::new(router.clone(), admin_read_model));
    let family = RouteFamily::new(1);
    let request_route = Route::new("rpc://bench/system/resource/operation");
    let request_addr = RouteAddress::new(family, request_route.clone());
    let request_source = session_inbox_address(family, 1);
    let owner_worker_source = session_inbox_address(family, 42);
    let non_owner_worker_source = session_inbox_address(family, 43);
    let reply_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let owner_worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let non_owner_worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    router.register(
        request_source.clone(),
        Arc::new(CaptureRpcFrameSink {
            frames: reply_frames.clone(),
        }) as Arc<dyn MailboxSink>,
    );
    router.register(
        owner_worker_source.clone(),
        Arc::new(CaptureRpcFrameSink {
            frames: owner_worker_frames.clone(),
        }) as Arc<dyn MailboxSink>,
    );
    router.register(
        non_owner_worker_source.clone(),
        Arc::new(CaptureRpcFrameSink {
            frames: non_owner_worker_frames.clone(),
        }) as Arc<dyn MailboxSink>,
    );
    sink.register_registration_for_tests(RpcWorker::with_stats(
        request_addr.clone(),
        owner_worker_source.clone(),
        42,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    sink.register_registration_for_tests(RpcWorker::with_stats(
        request_addr.clone(),
        non_owner_worker_source.clone(),
        43,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    let request_frame = crate::testkit::build_rpc_request(request_route.as_str(), b"ping");
    let (request_msg_type, request_payload) =
        crate::testkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        1,
        crate::wire::frame::ChannelId::Rpc,
        crate::wire::message::MessageType::new(request_msg_type),
        request_payload,
        family,
    );

    // Act
    sink.deliver(Envelope::from_route(
        request_source,
        request_addr.clone(),
        request_ctx,
    ))
    .expect("deliver request");
    let owner_request = owner_worker_frames
        .lock()
        .first()
        .cloned()
        .expect("owner worker request delivery");
    let owner_request =
        match crate::wire::rpc_codec::parse_request(&owner_request, &owner_request.payload, family)
            .expect("parse owner worker request")
        {
            crate::domain::protocol::RpcMessage::Request(request) => request,
            other => panic!("expected rpc request, found {other:?}"),
        };
    let wrong_response_payload = crate::wire::rpc_codec::encode_response_message(
        &crate::domain::protocol::RpcResponse::single(
            owner_request.correlation_id,
            bytes::Bytes::from_static(b"wrong"),
        ),
    );
    sink.deliver(Envelope::from_route(
        non_owner_worker_source,
        request_addr,
        FrameContext::new(
            43,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(303),
            bytes::Bytes::from(wrong_response_payload),
            family,
        ),
    ))
    .expect("deliver non-owner response");

    // Assert
    assert_eq!(sink.pending_request_count(), 1);

    let reply_frames = reply_frames.lock();
    assert_eq!(reply_frames.len(), 0);

    let owner_worker_frames = owner_worker_frames.lock();
    assert_eq!(owner_worker_frames.len(), 1);
    assert_eq!(owner_worker_frames[0].msg_type.as_u16(), 302);

    let non_owner_worker_frames = non_owner_worker_frames.lock();
    assert_eq!(non_owner_worker_frames.len(), 1);
    assert_eq!(non_owner_worker_frames[0].msg_type.as_u16(), 303);
    let error_response = parse_forwarded_rpc_response(&non_owner_worker_frames[0]);
    assert_eq!(error_response.correlation_id, owner_request.correlation_id);
    assert!(error_response.stream_end);
    assert_rpc_code_error(
        error_response.body.as_ref(),
        crate::wire::error_codes::rpc::ERR_RPC_WRONG_WORKER,
        RPC_WRONG_WORKER_ERROR,
    );
}

#[test]
fn should_drop_late_worker_response_after_requester_cleanup_without_forward_error() {
    // Arrange
    let router = Arc::new(Router::new());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = Arc::new(RpcDomain::new(router.clone(), admin_read_model));
    let family = RouteFamily::new(1);
    let request_route = Route::new("rpc://bench/system/resource/operation");
    let request_addr = RouteAddress::new(family, request_route.clone());
    let request_source = session_inbox_address(family, 1);
    let worker_source = session_inbox_address(family, 42);
    let reply_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let worker_frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
    let reply_sink = Arc::new(CaptureRpcFrameSink {
        frames: reply_frames.clone(),
    });
    let worker_sink = Arc::new(CaptureRpcFrameSink {
        frames: worker_frames.clone(),
    });
    router.register(request_source.clone(), reply_sink as Arc<dyn MailboxSink>);
    router.register(worker_source.clone(), worker_sink as Arc<dyn MailboxSink>);
    sink.register_registration_for_tests(RpcWorker::with_stats(
        request_addr.clone(),
        worker_source.clone(),
        42,
        "2026-03-14T12:00:00Z",
        0,
        0,
    ));
    let request_frame = crate::testkit::build_rpc_request(request_route.as_str(), b"ping");
    let (request_msg_type, request_payload) =
        crate::testkit::extract_single_tlv_field(&request_frame);
    let request_ctx = FrameContext::new(
        1,
        crate::wire::frame::ChannelId::Rpc,
        crate::wire::message::MessageType::new(request_msg_type),
        request_payload.clone(),
        family,
    );
    let request =
        match crate::wire::rpc_codec::parse_request(&request_ctx, &request_payload, family)
            .expect("parse rpc request")
        {
            crate::domain::protocol::RpcMessage::Request(request) => request,
            other => panic!("expected rpc request, found {other:?}"),
        };
    let response_payload = crate::wire::rpc_codec::encode_response_message(
        &crate::domain::protocol::RpcResponse::single(
            request.correlation_id,
            bytes::Bytes::from_static(b"ok"),
        ),
    );

    // Act
    sink.deliver(Envelope::from_route(
        request_source.clone(),
        request_addr.clone(),
        request_ctx,
    ))
    .expect("deliver request");
    sink.deliver(Envelope::new(
        RouteAddress::new(family, Route::new("rpc://cleanup")),
        fitz_core::runtime::SessionCleanup { session_id: 1 },
    ))
    .expect("cleanup requester session");
    router.unregister(&request_source);
    sink.deliver(Envelope::from_route(
        worker_source,
        request_addr,
        FrameContext::new(
            42,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(303),
            bytes::Bytes::from(response_payload),
            family,
        ),
    ))
    .expect("deliver response");

    // Assert
    let reply_frames = reply_frames.lock();
    assert_eq!(reply_frames.len(), 0);
    let worker_frames = worker_frames.lock();
    assert!(
        worker_frames
            .iter()
            .all(|frame| frame.msg_type.as_u16() != 304),
        "worker ACK frames must not be emitted"
    );
}

#[test]
fn should_remove_pending_request_on_stream_end_given_rpc_pending_table() {
    // Arrange
    let correlation_id = uuid::Uuid::new_v4();
    let caller_inbox_addr = session_inbox_address(RouteFamily::new(7), 42);
    let worker_addr = RouteAddress::new(
        RouteFamily::new(7),
        Route::new("rpc://bench/system/resource/operation"),
    );
    let mut pending = RpcPendingTable::new();
    let pending_len = pending.track_pending(
        correlation_id,
        RpcPendingRequest::new(RpcPendingRequestInit {
            route: worker_addr.route().clone(),
            caller_session_id: 42,
            caller_inbox_addr: caller_inbox_addr.clone(),
            registration_addr: worker_addr.clone(),
            registration_session_id: 77,
            registration_id: 0,
            submitted_at: test_rpc_timestamp(),
            submitted_at_instant: Instant::now(),
            expires_at: Instant::now() + Duration::from_secs(30),
        }),
    );

    // Act
    let result = pending.pending_for_response(&correlation_id, 77, 0, true);

    // Assert
    assert_eq!(pending_len, 1);
    match result {
        RpcPendingResponseDisposition::Forward {
            pending: tracked,
            stream_end,
        } => {
            assert_eq!(tracked.caller_session_id, 42);
            assert_eq!(tracked.caller_inbox_addr, Some(caller_inbox_addr));
            assert_eq!(&tracked.route, worker_addr.route());
            assert_eq!(tracked.registration_id, 0);
            assert!(stream_end);
            // The request is only dropped once the terminal chunk has
            // actually reached the caller.
            assert_eq!(pending.len(), 1);
            assert!(pending.commit_response_delivery(RouteFamily::new(1), &correlation_id, true));
            assert_eq!(pending.len(), 0);
        }
        other => panic!("expected terminal response handling, found {other:?}"),
    }
}

#[test]
fn should_forget_a_route_whose_worker_unsubscribed_before_it_disconnected() {
    // Arrange
    let sink = RpcDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    let family = RouteFamily::new(1);
    let route = Route::new("rpc://acme/work/other/run");
    let worker = 44;
    let grace = Instant::now() + Duration::from_secs(600);
    sink.register_registration_for_tests(
        test_rpc_worker(family, &route, worker).with_cancellation_support(true),
    );
    let ended = test_pending_request(family, &route, 7, worker, grace);
    let routes = sink.inspect_primary_state_for_tests(move |state| {
        state.ensure_route_state_for_family(family, &route);
        let key = RpcCorrelationKey {
            family,
            correlation_id: uuid::Uuid::new_v4(),
        };
        state
            .pending
            .track_pending_for_family(family, key.correlation_id, ended);
        state.pending.begin_cancellation(key, grace);
        state.unregister_registration(&RouteAddress::new(family, route), worker);
        let before = state.routes.len();

        // Act
        state.cleanup_session(worker);
        (before, state.routes.len())
    });

    // Assert
    assert_eq!(routes, (1, 0));
}

/// Dashboards keep asking while the family hangs.
#[test]
fn should_accept_cleanup_when_a_thousand_admin_requests_ask_a_stalled_family() {
    // Arrange
    let family = RouteFamily::new(1);
    let admin = crate::control::admin::AdminReadModel::new();
    let sink = RpcDomain::new(Arc::new(Router::new()), admin.clone());
    let route = Route::new("rpc://acme/work/jobs/run");
    for session_id in [7, 8] {
        sink.register_registration_for_tests(test_rpc_worker(family, &route, session_id));
    }
    sink.sync_admin_snapshot();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_family_actor_for_tests(family, entered_tx, release_rx);
    entered_rx.recv().expect("family hangs");

    // Act
    for _ in 0..1_000 {
        let _ = sink.request_admin_snapshot_refresh(None);
    }
    let queued = || sink.family_runtime.ingress().queued_len(family);
    let waiting = queued();
    let cleanup = std::thread::scope(|scope| {
        let cleanup = scope.spawn(|| {
            sink.deliver_high_priority(Envelope::new(
                RouteAddress::new(family, Route::new("rpc://cleanup")),
                fitz_core::runtime::SessionCleanup { session_id: 7 },
            ))
        });
        while queued() == waiting && !cleanup.is_finished() {
            std::thread::yield_now();
        }
        release_tx.send(()).expect("release the family");
        cleanup.join().expect("cleanup")
    });
    sink.refresh_admin_snapshot_if_dirty();

    // Assert
    let workers = admin.rpc_workers(None);
    let sessions: Vec<_> = workers
        .iter()
        .map(|worker| worker.session_id.as_str())
        .collect();
    assert_eq!(waiting, 1, "one refresh should wait");
    assert_eq!(cleanup, Ok(()));
    assert_eq!(sessions, ["8"]);
}
