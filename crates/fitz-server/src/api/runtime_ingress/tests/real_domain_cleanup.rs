use super::*;

fn parse_rpc_request(
    session_id: u64,
    family: RouteFamily,
    request_payload: &Bytes,
    request_msg_type: u16,
) -> crate::domains::rpc::protocol::RpcRequest {
    let request_ctx = FrameContext::new(
        session_id,
        ChannelId::Rpc,
        MessageType::new(request_msg_type),
        request_payload.clone(),
        family,
    );

    match crate::protocol::rpc_codec::parse_request(&request_ctx, request_payload, family)
        .expect("parse rpc request")
    {
        crate::domains::rpc::protocol::RpcMessage::Request(request) => request,
        other => panic!("expected rpc request, found {other:?}"),
    }
}

fn assert_rpc_disconnect_response(caller_mailbox: &Mailbox, correlation_id: uuid::Uuid) {
    let envelope = caller_mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("rpc disconnect error");
    let disconnect_error = crate::benchkit::live_sink::frame_context_from_envelope(&envelope)
        .expect("rpc disconnect error frame");
    assert_eq!(disconnect_error.msg_type.as_u16(), 303);

    let error_response = parse_rpc_response_frame(&disconnect_error);
    assert_eq!(error_response.correlation_id, correlation_id);
    assert_eq!(error_response.seq, 0);
    assert!(error_response.stream_end);

    let (error_code, _) =
        crate::protocol::rpc_codec::decode_error_body(error_response.body.as_ref())
            .expect("decode rpc disconnect error body");
    assert_eq!(
        error_code,
        crate::protocol::error_codes::rpc::ERR_WORKER_NOT_FOUND
    );
}

fn receive_frame(mailbox: &Mailbox, label: &str) -> FrameContext {
    let envelope = mailbox
        .receiver()
        .recv_timeout(std::time::Duration::from_secs(1))
        .unwrap_or_else(|_| panic!("{label}"));
    crate::benchkit::live_sink::frame_context_from_envelope(&envelope)
        .unwrap_or_else(|| panic!("{label} frame"))
}

fn wait_for_kv_active_transaction_count(kv_sink: &KvDomain, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if kv_sink.active_transaction_count() == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(kv_sink.active_transaction_count(), expected);
}

fn wait_for_lease_count(lease_sink: &LeaseDomain, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if lease_sink.lease_count() == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(lease_sink.lease_count(), expected);
}

fn wait_for_lease_subscription_count(lease_sink: &LeaseDomain, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if lease_sink.subscription_count() == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(lease_sink.subscription_count(), expected);
}

fn wait_for_schedule_count(schedule_sink: &ScheduleDomain, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if schedule_sink.schedule_count() == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(schedule_sink.schedule_count(), expected);
}

fn wait_for_schedule_subscription_count(schedule_sink: &ScheduleDomain, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if schedule_sink.subscription_count() == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(schedule_sink.subscription_count(), expected);
}

fn wait_for_admin_lease_count(
    admin_read_model: &crate::control::admin::read_model::AdminReadModel,
    expected: usize,
) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while std::time::Instant::now() < deadline {
        if admin_read_model.leases(None).len() == expected {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(admin_read_model.leases(None).len(), expected);
}

mod authentication_claims;
mod domain_lifecycle;
