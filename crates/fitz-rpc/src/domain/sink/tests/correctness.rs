use super::*;
use bytes::Bytes;
use fitz_core::runtime::Mailbox;

fn new_correctness_rpc_sink(router: Arc<Router>) -> RpcDomain {
    RpcDomain::new(router, crate::control::admin::AdminReadModel::new())
}

fn receive_rpc_error(mailbox: &Mailbox, label: &str) -> (u16, String) {
    let frame = mailbox
        .receiver()
        .recv_timeout(Duration::from_secs(1))
        .unwrap_or_else(|_| panic!("{label}"))
        .into_payload::<FrameContext>()
        .expect("RPC response frame");
    crate::wire::rpc_codec::decode_error_body(&frame.payload).expect("RPC error body")
}

#[test]
fn should_reject_rpc_request_when_decoded_family_differs_from_request() {
    // Arrange
    let family = RouteFamily::new(1);
    let other_family = RouteFamily::new(2);
    let source = session_inbox_address(family, 7);
    let destination = RouteAddress::new(family, Route::new("rpc://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_rpc_sink(router);
    let correlation_id = uuid::Uuid::new_v4();
    let request = crate::domain::RpcClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            7,
            fitz_core::runtime::ClientChannel::Rpc,
            302,
            family,
        ),
        Ok(crate::domain::RpcMessage::Request(
            crate::domain::RpcRequest::new(
                other_family,
                correlation_id,
                Route::new("rpc://acme/system/resource/operation"),
                Bytes::from_static(b"request"),
            ),
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver decoded-family mismatch");
    let (code, message) = receive_rpc_error(&mailbox, "RPC family mismatch response");

    // Assert
    assert_eq!(code, crate::wire::error_codes::rpc::ERR_BACKEND_ERROR);
    assert_eq!(message, "route family mismatch");
    assert_eq!(sink.pending_request_count(), 0);
}

#[test]
fn should_reject_rpc_worker_registration_when_worker_family_differs_from_request() {
    // Arrange
    let family = RouteFamily::new(1);
    let other_family = RouteFamily::new(2);
    let source = session_inbox_address(family, 42);
    let destination = RouteAddress::new(family, Route::new("rpc://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_rpc_sink(router);
    let request = crate::domain::RpcClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            42,
            fitz_core::runtime::ClientChannel::Rpc,
            300,
            family,
        ),
        Ok(crate::domain::RpcMessage::RegisterWorker {
            worker_addr: RouteAddress::new(
                other_family,
                Route::new("rpc://acme/system/resource/operation"),
            ),
            max_concurrent: 1,
        }),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver mismatched worker registration");
    let (code, message) = receive_rpc_error(&mailbox, "RPC worker family mismatch response");

    // Assert
    assert_eq!(code, crate::wire::error_codes::rpc::ERR_BACKEND_ERROR);
    assert_eq!(message, "route family mismatch");
    assert_eq!(sink.worker_count(), 0);
}

#[test]
fn should_not_retain_worker_when_registration_response_cannot_be_delivered() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 42;
    let source = session_inbox_address(family, session_id);
    let destination = RouteAddress::new(family, Route::new("rpc://inbound"));
    let mailbox = Arc::new(Mailbox::new(1));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    mailbox
        .sender()
        .try_send(Envelope::new(source.clone(), 1_u8))
        .expect("fill worker mailbox");
    let sink = new_correctness_rpc_sink(router);
    let request = crate::domain::RpcClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            session_id,
            fitz_core::runtime::ClientChannel::Rpc,
            300,
            family,
        ),
        Ok(crate::domain::RpcMessage::RegisterWorker {
            worker_addr: RouteAddress::new(
                family,
                Route::new("rpc://acme/system/resource/undeliverable"),
            ),
            max_concurrent: 1,
        }),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver worker registration");

    // Assert
    assert_eq!(sink.worker_count(), 0);
}

#[test]
fn should_retain_existing_worker_when_duplicate_registration_response_cannot_be_delivered() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 42;
    let source = session_inbox_address(family, session_id);
    let destination = RouteAddress::new(family, Route::new("rpc://inbound"));
    let worker_addr = RouteAddress::new(family, Route::new("rpc://acme/system/resource/existing"));
    let mailbox = Arc::new(Mailbox::new(1));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_rpc_sink(router);
    sink.register_registration_for_tests(RpcWorker::new(
        worker_addr.clone(),
        source.clone(),
        session_id,
        1,
    ));
    mailbox
        .sender()
        .try_send(Envelope::new(source.clone(), 1_u8))
        .expect("fill worker mailbox");
    let request = crate::domain::RpcClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            session_id,
            fitz_core::runtime::ClientChannel::Rpc,
            300,
            family,
        ),
        Ok(crate::domain::RpcMessage::RegisterWorker {
            worker_addr,
            max_concurrent: 1,
        }),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver duplicate registration");

    // Assert
    assert_eq!(sink.worker_count(), 1);
}

#[test]
fn should_reject_stale_worker_registration_after_disconnect_cleanup_marks_session() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 9;
    let source = session_inbox_address(family, session_id);
    let destination = RouteAddress::new(family, Route::new("rpc://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_rpc_sink(router);
    let worker_addr = RouteAddress::new(family, Route::new("rpc://acme/system/resource/operation"));
    let register_request = crate::domain::RpcClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            session_id,
            fitz_core::runtime::ClientChannel::Rpc,
            300,
            family,
        ),
        Ok(crate::domain::RpcMessage::RegisterWorker {
            worker_addr: worker_addr.clone(),
            max_concurrent: 1,
        }),
    );

    // Act: run disconnect cleanup for this session before the stale
    // RegisterWorker below is processed, equivalent to what the
    // high-priority mailbox lane guarantees a real disconnect races against
    // a queued normal-lane request.
    sink.deliver(Envelope::new(
        RouteAddress::new(family, Route::new("rpc://cleanup")),
        fitz_core::runtime::SessionCleanup { session_id },
    ))
    .expect("deliver session cleanup");
    assert_eq!(sink.worker_count(), 0);

    sink.deliver(Envelope::from_route(source, destination, register_request))
        .expect("deliver stale worker registration");

    // Assert: the stale registration from the now-cleaned-up session is
    // rejected instead of resurrecting a worker registration for it.
    let (code, message) = receive_rpc_error(&mailbox, "stale registration rejection response");
    assert_eq!(code, crate::wire::error_codes::rpc::ERR_BACKEND_ERROR);
    assert_eq!(message, "session already closed");
    assert_eq!(sink.worker_count(), 0);
}

fn silent_inbox(router: &Router, family: RouteFamily, session_id: u64) -> RouteAddress {
    let address = session_inbox_address(family, session_id);
    router.register(
        address.clone(),
        Arc::new(CaptureRpcFrameSink {
            frames: Arc::new(parking_lot::Mutex::new(Vec::new())),
        }) as Arc<dyn MailboxSink>,
    );
    address
}

fn deliver_message(
    sink: &RpcDomain,
    family: RouteFamily,
    source: RouteAddress,
    session_id: u64,
    message_type: u16,
    payload: Vec<u8>,
) {
    sink.deliver(Envelope::from_route(
        source,
        RouteAddress::new(family, Route::new("rpc://inbound")),
        FrameContext::new(
            session_id,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(message_type),
            Bytes::from(payload),
            family,
        ),
    ))
    .expect("deliver RPC message");
}

#[test]
fn should_count_one_call_as_one_rpc_request() {
    // Arrange
    let router = Arc::new(Router::new());
    let family = RouteFamily::new(1);
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = RpcDomain::new(router.clone(), crate::control::admin::AdminReadModel::new())
        .with_metrics(metrics.clone());
    let route = "rpc://bench/system/resource/counted";
    let caller = silent_inbox(&router, family, 1);
    let worker = silent_inbox(&router, family, 42);
    let mut subscribe = u32::try_from(route.len()).unwrap().to_be_bytes().to_vec();
    subscribe.extend_from_slice(route.as_bytes());
    subscribe.extend_from_slice(&[0, 0, 0, 1, 0]);
    let request = crate::testkit::build_rpc_request(route, b"ping");
    let (_, request) = crate::testkit::extract_single_tlv_field(&request);
    let id = uuid::Uuid::from_slice(&request[..16]).unwrap();

    // Act
    deliver_message(&sink, family, worker.clone(), 42, 300, subscribe);
    deliver_message(&sink, family, caller, 1, 302, request.to_vec());
    for (seq, stream_end) in [(0, false), (1, false), (2, true)] {
        let chunk = crate::domain::protocol::RpcResponse::chunk(
            id,
            seq,
            Bytes::from_static(b"chunk"),
            stream_end,
        );
        let chunk = crate::wire::rpc_codec::encode_response_message(&chunk);
        deliver_message(&sink, family, worker.clone(), 42, 303, chunk);
    }

    // Assert
    assert_eq!(sink.pending_request_count(), 0);
    assert_eq!(metrics.counter_get("fitz_rpc_requests_total"), 1);
    assert_eq!(metrics.counter_get("fitz_rpc_success_total"), 1);
    assert_eq!(metrics.counter_get("fitz_rpc_failure_total"), 0);
}
