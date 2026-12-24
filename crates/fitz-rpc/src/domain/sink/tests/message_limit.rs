//! A call whose delivery does not fit the message limit fails alone.

use super::*;
use crate::domain::protocol::{RpcRequest, RpcResponse};
use bytes::Bytes;

const UNENCODABLE: &[u8] = b"unencodable";
const LIMIT: usize = 4096;

/// Worker inbox that cannot encode a request whose body is [`UNENCODABLE`].
#[derive(Default)]
struct LimitedWorkerSink {
    requests: parking_lot::Mutex<Vec<FrameContext>>,
}

impl MailboxSink for LimitedWorkerSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let frame = envelope
            .payload::<FrameContext>()
            .expect("worker frame")
            .clone();
        if frame
            .payload
            .windows(UNENCODABLE.len())
            .any(|window| window == UNENCODABLE)
        {
            return Err(DeliveryError::InvalidPayload {
                len: frame.payload.len(),
                max: frame.payload.len() - 1,
            });
        }
        self.requests.lock().push(frame);
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

struct Calls {
    sink: RpcDomain,
    family: RouteFamily,
    route: Route,
    worker: Arc<LimitedWorkerSink>,
    answers: Arc<parking_lot::Mutex<Vec<FrameContext>>>,
}

impl Calls {
    fn new(max_concurrent: usize) -> Self {
        let router = Arc::new(Router::new());
        let family = RouteFamily::new(1);
        let route = Route::new("rpc://bench/system/resource/limited");
        let worker = Arc::new(LimitedWorkerSink::default());
        let answers = Arc::new(parking_lot::Mutex::new(Vec::new()));
        router.register(session_inbox_address(family, 42), worker.clone());
        router.register(
            session_inbox_address(family, 1),
            Arc::new(CaptureRpcFrameSink {
                frames: answers.clone(),
            }) as Arc<dyn MailboxSink>,
        );
        let sink = RpcDomain::new(router, crate::control::admin::AdminReadModel::new())
            .with_max_message_bytes(LIMIT);
        sink.register_registration_for_tests(RpcWorker::new(
            RouteAddress::new(family, route.clone()),
            session_inbox_address(family, 42),
            42,
            max_concurrent,
        ));
        Self {
            sink,
            family,
            route,
            worker,
            answers,
        }
    }

    fn deliver(&self, session_id: u64, message_type: u16, payload: Vec<u8>) {
        self.sink
            .deliver(Envelope::from_route(
                session_inbox_address(self.family, session_id),
                RouteAddress::new(self.family, self.route.clone()),
                FrameContext::new(
                    session_id,
                    crate::wire::frame::ChannelId::Rpc,
                    crate::wire::message::MessageType::new(message_type),
                    Bytes::from(payload),
                    self.family,
                ),
            ))
            .expect("deliver RPC message");
    }

    fn call(&self, body: &[u8]) -> uuid::Uuid {
        let id = uuid::Uuid::new_v4();
        let request = RpcRequest::new(
            self.family,
            id,
            self.route.clone(),
            Bytes::copy_from_slice(body),
        );
        let mut encoder = crate::wire::payload_codec::PayloadEncoder::new();
        let payload = crate::wire::rpc_codec::encode_request_into(&request, &mut encoder);
        self.deliver(1, 302, payload.clone());
        id
    }

    fn complete(&self, id: uuid::Uuid) {
        let response = RpcResponse::single(id, Bytes::from_static(b"done"));
        self.deliver(
            42,
            303,
            crate::wire::rpc_codec::encode_response_message(&response),
        );
    }

    /// Answers the caller received: the correlation and its error code, if any.
    fn answers(&self) -> Vec<(uuid::Uuid, Option<u16>)> {
        self.answers
            .lock()
            .iter()
            .map(|frame| {
                let response = parse_forwarded_rpc_response(frame);
                let code = crate::wire::rpc_codec::decode_error_body(&response.body)
                    .ok()
                    .map(|(code, _)| code);
                (response.correlation_id, code)
            })
            .collect()
    }

    fn received_calls(&self) -> usize {
        self.worker.requests.lock().len()
    }

    /// Largest body whose delivered request still fits [`LIMIT`].
    fn largest_body(&self) -> usize {
        let empty = RpcRequest::new(
            self.family,
            uuid::Uuid::nil(),
            self.route.clone(),
            Bytes::new(),
        );
        LIMIT
            - crate::wire::wire2::header::HEADER_LEN
            - crate::wire::rpc_codec::encode_worker_request_payload(&empty, 0).len()
    }
}

#[test]
fn should_fail_only_the_call_whose_delivery_cannot_be_encoded() {
    // Arrange
    let calls = Calls::new(2);
    let running = calls.call(b"running");

    // Act
    let refused = calls.call(UNENCODABLE);
    let workers = calls.sink.worker_count();
    let pending = calls.sink.pending_request_count();
    calls.call(b"uses the freed slot");
    calls.complete(running);

    // Assert
    assert_eq!((workers, pending), (1, 1));
    assert_eq!(calls.received_calls(), 2);
    assert_eq!(
        calls.answers(),
        [
            (
                refused,
                Some(crate::wire::error_codes::rpc::ERR_BAD_REQUEST)
            ),
            (running, None),
        ]
    );
}

#[test]
fn should_continue_with_the_next_queued_call_when_a_delivery_cannot_be_encoded() {
    // Arrange
    let calls = Calls::new(1);
    let running = calls.call(b"running");
    let refused = calls.call(UNENCODABLE);
    let next = calls.call(b"next");

    // Act
    calls.complete(running);
    calls.complete(next);

    // Assert
    assert_eq!(calls.sink.worker_count(), 1);
    assert_eq!(calls.sink.pending_request_count(), 0);
    assert_eq!(
        calls.answers(),
        [
            (running, None),
            (
                refused,
                Some(crate::wire::error_codes::rpc::ERR_BAD_REQUEST)
            ),
            (next, None),
        ]
    );
}

#[test]
fn should_refuse_a_call_on_arrival_when_its_delivery_exceeds_the_message_limit() {
    // Arrange
    let calls = Calls::new(4);
    let largest_body = calls.largest_body();

    // Act
    let refused = calls.call(&vec![7; largest_body + 1]);
    calls.call(&vec![7; largest_body]);

    // Assert
    assert_eq!(
        calls.answers(),
        [(
            refused,
            Some(crate::wire::error_codes::rpc::ERR_BAD_REQUEST)
        )]
    );
    let requests = calls.worker.requests.lock();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].payload.len() + crate::wire::wire2::header::HEADER_LEN,
        LIMIT
    );
    assert_eq!(calls.sink.pending_request_count(), 1);
}
