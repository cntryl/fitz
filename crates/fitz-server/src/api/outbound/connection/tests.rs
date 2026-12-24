use super::*;
use crate::domains::lease::LeaseResponse;
use crate::protocol::frame::ChannelId;
use crate::protocol::message::MessageType;
use crate::protocol::wire2::header::{encode_message, HeaderFlags};
use crate::protocol::wire3::extensions::{encode_payload, ExtensionField};
use bytes::Bytes;

#[test]
fn should_require_connect_before_a_domain_request() {
    // Arrange
    let state = ConnectionState::default();
    // Act
    let result = state.validate_request(&request(400, 1, &[]));
    // Assert
    assert_eq!(result, Err("CONNECT must be the first message"));
}

#[test]
fn should_require_nonzero_correlation_for_a_response_bearing_request() {
    // Arrange
    let state = ConnectionState::default();
    state.validate_request(&request(1, 0, &[])).unwrap();
    // Act
    let result = state.validate_request(&request(400, 0, &[]));
    // Assert
    assert_eq!(result, Err("request correlation must be non-zero"));
}

#[test]
fn should_allow_zero_correlation_for_unacknowledged_notice_publish() {
    // Arrange
    let state = ConnectionState::default();
    state.validate_request(&request(1, 0, &[])).unwrap();
    // Act
    let result = state.validate_request(&request(500, 0, &[]));
    // Assert
    assert_eq!(result, Ok(()));
}

#[test]
fn should_require_correlation_when_notice_publish_requests_an_acknowledgement() {
    // Arrange
    let state = ConnectionState::default();
    state.validate_request(&request(1, 0, &[])).unwrap();
    let message = request(500, 0, &[]).with_flags(HeaderFlags::ack_requested());
    // Act
    let result = state.validate_request(&message);
    // Assert
    assert!(result.is_err());
}

#[test]
fn should_allow_zero_correlation_for_uuid_addressed_rpc_worker_acknowledgements() {
    // Arrange
    let state = ConnectionState::default();
    state.validate_request(&request(1, 0, &[])).unwrap();
    // Act
    let result = state.validate_request(&request(304, 0, &[3]));
    // Assert
    assert_eq!(result, Ok(()));
}

#[test]
fn should_reject_nonzero_correlation_for_manifest_no_response_message() {
    // Arrange
    let state = ConnectionState::default();
    state.validate_request(&request(1, 0, &[])).unwrap();
    // Act
    let result = state.validate_request(&request(303, 7, &[]));
    // Assert
    assert_eq!(result, Err("message must use zero correlation"));
}

#[test]
fn should_require_correlation_for_rpc_cancel_request() {
    // Arrange
    let state = ConnectionState::default();
    state.validate_request(&request(1, 0, &[])).unwrap();
    // Act
    let result = state.validate_request(&request(304, 0, &[1]));
    // Assert
    assert_eq!(result, Err("request correlation must be non-zero"));
}

fn request(kind: u16, id: u64, payload: &[u8]) -> ChannelMessage {
    ChannelMessage::new(
        ChannelId::Lease,
        MessageType::new(kind),
        Bytes::copy_from_slice(payload),
    )
    .with_correlation(NonZeroU64::new(id))
}

fn fill_leases(state: &ConnectionState, count: usize) {
    for id in 1..=count {
        assert!(state.admit(&request(400, u64::try_from(id).unwrap(), &[])));
    }
}

fn lease_answer(state: &ConnectionState, id: u64, response: &LeaseResponse) {
    state.sent(&encode_message(
        400,
        HeaderFlags::none(),
        NonZeroU64::new(id),
        &crate::protocol::lease_codec::encode_domain_response(response),
    ));
}

#[test]
fn should_hold_a_queued_acquire_slot_until_its_grant() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    // Act
    lease_answer(&state, 1, &LeaseResponse::Queued { fencing_token: 7 });
    let while_queued = state.admit(&request(400, 65, &[]));
    lease_answer(&state, 1, &LeaseResponse::Acquired { fencing_token: 7 });
    let after_grant = state.admit(&request(400, 65, &[]));
    // Assert
    assert!(!while_queued);
    assert!(after_grant);
}

#[test]
fn should_not_release_capacity_for_an_unmatched_response() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    // Act
    lease_answer(&state, 99, &LeaseResponse::Acquired { fencing_token: 7 });
    let admitted = state.admit(&request(400, 65, &[]));
    // Assert
    assert!(!admitted);
}

#[test]
fn should_release_a_slot_when_a_deferred_acquire_times_out() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    // Act
    lease_answer(&state, 1, &LeaseResponse::Timeout);
    let admitted = state.admit(&request(400, 65, &[]));
    // Assert
    assert!(admitted);
}

#[test]
fn should_hold_an_rpc_slot_until_the_terminal_chunk() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT - 1);
    let id = uuid::Uuid::new_v4();
    assert!(state.admit(&request(302, 64, id.as_bytes())));
    let mut response = crate::domains::rpc::protocol::RpcResponse::single(id, Bytes::new());
    response.stream_end = false;
    // Act
    state.sent(&encode_message(
        303,
        HeaderFlags::none(),
        None,
        &crate::protocol::rpc_codec::encode_response_message_payload(&response),
    ));
    let while_streaming = state.admit(&request(400, 65, &[]));
    response.stream_end = true;
    state.sent(&encode_message(
        303,
        HeaderFlags::none(),
        None,
        &crate::protocol::rpc_codec::encode_response_message_payload(&response),
    ));
    let after_terminal = state.admit(&request(400, 65, &[]));
    // Assert
    assert!(!while_streaming);
    assert!(after_terminal);
}

#[test]
fn should_admit_worker_responses_at_the_request_limit() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    let message = request(303, 1, &[]);
    // Act
    let admitted = state.admit(&message);
    // Assert
    assert!(admitted);
}

#[test]
fn should_admit_worker_cleanup_at_the_request_limit() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    let message = request(304, 1, &[3]);
    // Act
    let admitted = state.admit(&message);
    // Assert
    assert!(admitted);
}

#[test]
fn should_admit_unacknowledged_publish_at_the_request_limit() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    let message = request(500, 1, &[]);
    // Act
    let admitted = state.admit(&message);
    // Assert
    assert!(admitted);
}

#[test]
fn should_refuse_acknowledged_publish_at_the_request_limit() {
    // Arrange
    let state = ConnectionState::default();
    fill_leases(&state, MAX_IN_FLIGHT);
    let message = request(500, 1, &[]).with_flags(HeaderFlags::ack_requested());
    // Act
    let admitted = state.admit(&message);
    // Assert
    assert!(!admitted);
}

/// A caller's cancellation of `call`.
fn cancel(correlation: u64, call: uuid::Uuid) -> ChannelMessage {
    let mut payload = vec![1];
    payload.extend_from_slice(call.as_bytes());
    payload.push(1);
    request(304, correlation, &payload)
}

/// How many slots are free once `answers` were sent to a connection that holds
/// nothing but one running call and `cancels` cancellations of it.
fn free_slots_after(cancels: u64, answers: impl Fn(uuid::Uuid) -> Vec<Bytes>) -> usize {
    let state = ConnectionState::default();
    let call = uuid::Uuid::new_v4();
    assert!(state.admit(&request(302, 100, call.as_bytes())));
    for correlation in 1..=cancels {
        assert!(state.admit(&cancel(correlation, call)));
    }
    for answer in answers(call) {
        state.sent(&answer);
    }
    (0..=MAX_IN_FLIGHT as u64)
        .take_while(|id| state.admit(&request(400, 200 + id, &[])))
        .count()
}

fn cancel_refusal(correlation: u64) -> Bytes {
    let busy = crate::protocol::error_codes::encode_error_body(6_005, "busy");
    Bytes::from(encode_message(
        304,
        HeaderFlags::response_final(),
        NonZeroU64::new(correlation),
        &busy,
    ))
}

#[test]
fn should_free_a_cancelled_call_only_when_no_response_to_it_can_follow() {
    // Arrange
    use crate::protocol::rpc_codec::{encode_cancel_result_frame, RpcCancellationResult};
    let results = [
        (RpcCancellationResult::QueuedRemoved, 64),
        (RpcCancellationResult::Forwarded, 64),
        (RpcCancellationResult::WorkerUnsupported, 63),
        (RpcCancellationResult::AlreadyTerminal, 63),
        (RpcCancellationResult::UnauthorizedOrUnknown, 63),
        (RpcCancellationResult::ForwardingFailed, 64),
    ];

    // Act
    let free = results.map(|(result, _)| {
        free_slots_after(1, |call| vec![encode_cancel_result_frame(&call, result)])
    });

    // Assert
    assert_eq!(free, results.map(|(_, expected)| expected));
}

#[test]
fn should_free_the_cancel_slot_when_the_cancellation_is_refused() {
    // Arrange
    let refusal = |_| vec![cancel_refusal(1)];

    // Act
    let free = free_slots_after(1, refusal);

    // Assert
    assert_eq!(free, 63, "only the running call keeps its slot");
}

#[test]
fn should_free_every_slot_when_one_of_several_cancellations_of_a_call_is_refused() {
    // Arrange
    use crate::protocol::rpc_codec::{encode_cancel_result_frame, RpcCancellationResult};
    let answers = |call| {
        vec![
            encode_cancel_result_frame(&call, RpcCancellationResult::Forwarded),
            encode_cancel_result_frame(&call, RpcCancellationResult::AlreadyTerminal),
            cancel_refusal(3),
        ]
    };

    // Act
    let free = free_slots_after(3, answers);

    // Assert
    assert_eq!(free, MAX_IN_FLIGHT);
}

/// Sends `frame` on `client` and returns the message type and body answered.
async fn exchange(
    client: &mut crate::testkit::transport::TestClient,
    message: u16,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let answer = client
        .request(&frame(message, body), 5_000)
        .await
        .expect("answer");
    crate::testkit::transport::FrameParser::new(&answer)
        .next_field()
        .expect("field")
}

fn frame(message: u16, body: &[u8]) -> Vec<u8> {
    let mut builder = crate::testkit::transport::FrameBuilder::new();
    builder.encode_field(message, body);
    builder.build()
}

/// One connection cancels more running calls than it has slots, then has as
/// many cancellations refused. Neither may cost it capacity.
#[tokio::test(flavor = "multi_thread")]
async fn should_keep_full_connection_capacity_after_many_cancellations() {
    // Arrange
    use crate::protocol::payload_codec::PayloadEncoder;
    use crate::testkit::transport::{TestClient, TestServer};
    let rounds = MAX_IN_FLIGHT + 1;
    let server = TestServer::start().await.expect("start server");
    let mut caller = TestClient::new(server.tcp_addr).await.expect("caller");
    let mut worker = TestClient::new(server.tcp_addr).await.expect("worker");
    let mut subscribe = PayloadEncoder::new();
    subscribe.put_string("rpc://slots/service/run");
    subscribe.put_u32(u32::try_from(rounds).unwrap());
    subscribe.put_u8(1);
    let (_, subscribed) = exchange(&mut worker, 300, &subscribe.finish()).await;
    assert_eq!(subscribed[0], 0);
    let cancel_body = |call: uuid::Uuid| cancel(1, call).payload.to_vec();
    let lease = |owner: usize, wait_seconds: u32| {
        let mut acquire = PayloadEncoder::new();
        acquire.put_string("lease://slots/locks/held");
        acquire.put_string(&format!("owner-{owner}"));
        acquire.put_u64(60);
        acquire.put_u32(wait_seconds);
        acquire.finish()
    };
    let (_, held) = exchange(&mut worker, 400, &lease(0, 0)).await;
    assert_eq!(held[0], 0);

    // Act
    let mut results = Vec::new();
    for _ in 0..rounds {
        let call = uuid::Uuid::new_v4();
        let mut body = PayloadEncoder::new();
        body.put_raw(call.as_bytes());
        body.put_string("rpc://slots/service/run");
        body.put_bytes(b"");
        body.put_u8(0);
        caller
            .send_frame(&frame(302, &body.finish()))
            .await
            .expect("call");
        worker.recv_frame(5_000).await.expect("delivered call");
        let (kind, result) = exchange(&mut caller, 304, &cancel_body(call)).await;
        worker.recv_frame(5_000).await.expect("cancel signal");
        results.push((kind, result.last().copied()));
    }
    server.runtime.panic_rpc_actor_for_failpoint();
    let mut refusals = Vec::new();
    for _ in 0..rounds {
        let answer = exchange(&mut caller, 304, &cancel_body(uuid::Uuid::new_v4())).await;
        refusals.push((answer.0, answer.1[0]));
    }
    // Waiting for a held lease keeps a slot, so exactly one of these is over
    // the connection's limit.
    for owner in 1..=rounds {
        caller
            .send_frame(&frame(400, &lease(owner, 30)))
            .await
            .expect("acquire");
    }
    let mut over_limit = 0;
    for _ in 0..rounds {
        let answer = caller.recv_frame(5_000).await.expect("acquire answer");
        let body = decode_message(&answer, u32::MAX).expect("answer").1;
        over_limit += usize::from(body[0] == 1);
    }

    // Assert
    assert_eq!(results, vec![(305, Some(2)); rounds], "cancelled calls");
    assert_eq!(refusals, vec![(304, 1); rounds], "refused cancellations");
    assert_eq!(over_limit, 1, "acquires refused for lack of a slot");
}

#[test]
fn should_keep_connection_admission_independent() {
    // Arrange
    let full = ConnectionState::default();
    let other = ConnectionState::default();
    fill_leases(&full, MAX_IN_FLIGHT);
    // Act
    let admitted = other.admit(&request(400, 1, &[]));
    // Assert
    assert!(admitted);
}

#[test]
fn should_not_reserve_capacity_for_malformed_caller_cancellations() {
    // Arrange
    let id = uuid::Uuid::new_v4();
    let mut prefix = vec![1];
    prefix.extend_from_slice(id.as_bytes());
    let malformed = [
        prefix.clone(),
        [prefix.clone(), vec![3]].concat(),
        [prefix, vec![1, 0]].concat(),
    ];

    // Act
    let available = malformed.map(|payload| {
        let state = ConnectionState::default();
        fill_leases(&state, MAX_IN_FLIGHT - 1);
        assert!(state.admit(&request(304, 64, &payload)));
        state.admit(&request(400, 65, &[]))
    });

    // Assert
    assert_eq!(available, [true; 3]);
}

#[tokio::test]
async fn should_keep_admission_capacity_when_a_refusal_reuses_a_pending_correlation() {
    // Arrange
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    let sink = crate::api::outbound::SessionOutboundSink::new(tx);
    fill_leases(&sink.connection, MAX_IN_FLIGHT);
    let body = crate::protocol::error_codes::encode_error_body(5, "connection busy");
    // Act
    sink.send_unadmitted_response(1, 400, NonZeroU64::new(1), &body)
        .unwrap();
    let response = rx.recv().await.unwrap();
    let admitted = sink.connection.admit(&request(400, 65, &[]));
    // Assert
    assert_eq!(decode_message(&response, u32::MAX).unwrap().1, body);
    assert!(!admitted);
}

/// A response payload that reports `code` after `prefix` bytes.
fn failure(prefix: usize, code: u16) -> Vec<u8> {
    let mut payload = vec![0; prefix];
    payload.extend_from_slice(&crate::protocol::error_codes::encode_error_body(
        code, "failed",
    ));
    payload
}

#[test]
fn should_classify_a_response_by_its_fitz_error_code() {
    // Arrange
    let responses = [(400, failure(0, 5)), (303, failure(29, 6_001))];

    // Act
    let outcomes = responses.map(|(kind, payload)| response_outcome(kind, &payload));

    // Assert
    assert_eq!(outcomes, [Outcome::Error(5), Outcome::Error(6_001)]);
}

#[test]
fn should_not_read_an_error_from_an_opaque_rpc_response_body() {
    // Arrange
    let responses = [(303, failure(29, 5)), (303, vec![1; 8])];

    // Act
    let outcomes = responses.map(|(kind, payload)| response_outcome(kind, &payload));

    // Assert
    assert_eq!(outcomes, [Outcome::Ok; 2]);
}

#[test]
fn should_classify_an_answer_with_extension_fields_by_its_core() {
    // Arrange
    let field = ExtensionField {
        field_id: 1,
        value: b"trace",
    };
    let payload = encode_payload(
        &failure(0, 5),
        202,
        ExtensionDirection::BrokerToClient,
        &[field],
    )
    .unwrap()
    .value
    .into_owned();
    let flags = HeaderFlags::response_final().with_extensions_present();
    let frame = encode_message(202, flags, NonZeroU64::new(1), &payload);
    let (header, payload) = decode_message(&frame, u32::MAX).unwrap();

    // Act
    let outcome = response_outcome(202, answer_core(&header, payload));

    // Assert
    assert_eq!(outcome, Outcome::Error(5));
}

#[test]
fn should_free_all_slots_when_a_family_fails_with_queued_acquires() {
    // Arrange
    use crate::api::outbound::SessionOutboundSink;
    use crate::domains::lease::protocol::{
        LeaseKey, PreparedLeaseClientRequest, PreparedLeaseOperation,
    };
    use crate::domains::lease::LeaseDomain;
    use crate::runtime::routing::{session_inbox_address, RouteAddress, RouteFamily};
    use crate::runtime::{ClientChannel, ClientFrameMeta, Envelope, MailboxSink, Router};
    use fitz_lease::control::admin::AdminReadModel;
    use std::sync::Arc;
    use std::time::Duration;

    let family = RouteFamily::new(1);
    let key = LeaseKey::from_route_str(family, "lease://slots/locks/held").unwrap();
    let router = Arc::new(Router::new());
    let domain = LeaseDomain::new(router.clone(), AdminReadModel::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(MAX_IN_FLIGHT + 1);
    let sink = Arc::new(SessionOutboundSink::new(tx));
    let inbox = session_inbox_address(family, 7);
    router.register(inbox.clone(), sink.clone());
    let acquire = |id| {
        let meta = ClientFrameMeta::new(7, ClientChannel::Lease, 400, family)
            .with_correlation(NonZeroU64::new(id));
        let frame = Ok(PreparedLeaseOperation::Acquire {
            key: key.clone(),
            owner_id: format!("session:7:owner-{id}"),
            ttl_secs: 60,
            wait_seconds: 30,
        });
        domain
            .deliver(Envelope::from_route(
                inbox.clone(),
                RouteAddress::new(family, key.to_route()),
                PreparedLeaseClientRequest { meta, frame },
            ))
            .unwrap();
    };
    acquire(1000);
    fill_leases(&sink.connection, MAX_IN_FLIGHT);
    let ids = 1..=u64::try_from(MAX_IN_FLIGHT).unwrap();
    for id in ids.clone() {
        acquire(id);
    }
    let receive = |rx: &mut tokio::sync::mpsc::Receiver<Bytes>| {
        let frame = rx.try_recv().expect("ACQUIRE response");
        let (header, body) = decode_message(&frame, u32::MAX).unwrap();
        (header, body.to_vec())
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while rx.len() < MAX_IN_FLIGHT + 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "missing ACQUIRE reply"
        );
        std::thread::yield_now();
    }
    assert!(receive(&mut rx).0.flags.is_response_final());
    for id in ids.clone() {
        let (header, _) = receive(&mut rx);
        assert_eq!(header.correlation, NonZeroU64::new(id));
        assert!(!header.flags.is_response_final());
    }
    assert!(!sink.connection.admit(&request(400, 1001, &[])));

    // Act
    domain.panic_family_actor_for_failpoint(family);
    while !domain.failed_families().contains(&family) {
        assert!(
            std::time::Instant::now() < deadline,
            "Lease family did not fail"
        );
        std::thread::yield_now();
    }

    // Assert
    assert_eq!(rx.len(), MAX_IN_FLIGHT);
    let mut answered = std::collections::BTreeSet::new();
    for _ in ids.clone() {
        let (header, body) = receive(&mut rx);
        assert!(header.flags.is_response_final());
        assert_eq!(response_outcome(400, &body), Outcome::Error(5006));
        answered.insert(header.correlation.unwrap().get());
    }
    assert!(answered.into_iter().eq(ids));
    fill_leases(&sink.connection, MAX_IN_FLIGHT);
}
