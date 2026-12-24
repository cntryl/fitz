//! A worker that subscribes to a route again changes its registration in place.

use super::*;
use bytes::Bytes;

const ROUTE: &str = "rpc://bench/system/resource/credit";

struct Worker {
    sink: RpcDomain,
    family: RouteFamily,
    frames: Arc<parking_lot::Mutex<Vec<FrameContext>>>,
}

impl Worker {
    fn subscribed(max_concurrent: u8) -> Self {
        let router = Arc::new(Router::new());
        let family = RouteFamily::new(1);
        let frames = Arc::new(parking_lot::Mutex::new(Vec::<FrameContext>::new()));
        for (session_id, frames) in [(1, Arc::default()), (42, frames.clone())] {
            router.register(
                session_inbox_address(family, session_id),
                Arc::new(CaptureRpcFrameSink { frames }) as Arc<dyn MailboxSink>,
            );
        }
        let worker = Self {
            sink: RpcDomain::new(router, crate::control::admin::AdminReadModel::new()),
            family,
            frames,
        };
        worker.subscribe(max_concurrent, false);
        worker
    }

    fn deliver(&self, session_id: u64, message_type: u16, payload: Vec<u8>) {
        self.sink
            .deliver(Envelope::from_route(
                session_inbox_address(self.family, session_id),
                RouteAddress::new(self.family, Route::new("rpc://inbound")),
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

    fn subscribe(&self, max_concurrent: u8, supports_cancellation: bool) {
        let mut payload = u32::try_from(ROUTE.len()).unwrap().to_be_bytes().to_vec();
        payload.extend_from_slice(ROUTE.as_bytes());
        payload.extend_from_slice(&[0, 0, 0, max_concurrent, u8::from(supports_cancellation)]);
        self.deliver(42, 300, payload);
    }

    fn call(&self) {
        let request = crate::testkit::build_rpc_request(ROUTE, b"work");
        let (_, request) = crate::testkit::extract_single_tlv_field(&request);
        self.deliver(1, 302, request.to_vec());
    }

    /// Correlation UUIDs of the calls handed to the worker, oldest first.
    fn received_calls(&self) -> Vec<uuid::Uuid> {
        self.frames
            .lock()
            .iter()
            .filter(|frame| frame.msg_type.as_u16() == 302)
            .map(|frame| uuid::Uuid::from_slice(&frame.payload[..16]).unwrap())
            .collect()
    }

    fn acknowledged_subscriptions(&self) -> usize {
        self.frames
            .lock()
            .iter()
            .filter(|frame| frame.msg_type.as_u16() == 300)
            .count()
    }

    fn complete(&self, id: uuid::Uuid) {
        let response =
            crate::domain::protocol::RpcResponse::single(id, Bytes::from_static(b"done"));
        self.deliver(
            42,
            303,
            crate::wire::rpc_codec::encode_response_message(&response),
        );
    }
}

#[test]
fn should_apply_new_credit_when_a_worker_subscribes_again() {
    // Arrange
    let worker = Worker::subscribed(1);

    // Act
    worker.subscribe(2, false);
    worker.call();
    worker.call();

    // Assert
    assert_eq!(worker.acknowledged_subscriptions(), 2);
    assert_eq!(worker.sink.worker_count(), 1);
    assert_eq!(worker.received_calls().len(), 2);
}

#[test]
fn should_dispatch_waiting_calls_when_a_worker_raises_its_credit() {
    // Arrange
    let worker = Worker::subscribed(1);
    for _ in 0..4 {
        worker.call();
    }
    let received_before = worker.received_calls().len();

    // Act
    worker.subscribe(3, false);

    // Assert
    assert_eq!(received_before, 1);
    assert_eq!(worker.received_calls().len(), 3);
}

#[test]
fn should_finish_running_calls_before_sending_more_when_a_worker_lowers_its_credit() {
    // Arrange
    let worker = Worker::subscribed(3);
    for _ in 0..4 {
        worker.call();
    }
    let running = worker.received_calls();

    // Act
    worker.subscribe(1, false);
    worker.complete(running[0]);
    worker.complete(running[1]);
    let received_at_new_limit = worker.received_calls().len();
    worker.complete(running[2]);

    // Assert
    assert_eq!(running.len(), 3);
    assert_eq!(received_at_new_limit, 3);
    assert_eq!(worker.received_calls().len(), 4);
    assert_eq!(worker.sink.pending_request_count(), 1);
}

#[test]
fn should_apply_new_cancellation_support_to_later_calls_only() {
    // Arrange
    let worker = Worker::subscribed(2);
    worker.call();

    // Act
    worker.subscribe(2, true);
    worker.call();
    let supports_cancellation = worker.sink.inspect_primary_state_for_tests(|state| {
        let mut calls: Vec<_> = state
            .pending
            .iter_pending()
            .map(|(_, call)| {
                (
                    call.dispatch_info.submitted_at_instant,
                    call.supports_cancellation,
                )
            })
            .collect();
        calls.sort_by_key(|(submitted_at, _)| *submitted_at);
        calls
            .into_iter()
            .map(|(_, supports)| supports)
            .collect::<Vec<_>>()
    });

    // Assert
    assert_eq!(supports_cancellation, [false, true]);
}

#[test]
fn should_keep_running_calls_when_a_worker_repeats_an_identical_subscription() {
    // Arrange
    let worker = Worker::subscribed(1);
    worker.call();
    worker.call();

    // Act
    worker.subscribe(1, false);
    let received_after_repeat = worker.received_calls();
    worker.complete(received_after_repeat[0]);

    // Assert
    assert_eq!(worker.acknowledged_subscriptions(), 2);
    assert_eq!(received_after_repeat.len(), 1);
    assert_eq!(worker.received_calls().len(), 2);
}
