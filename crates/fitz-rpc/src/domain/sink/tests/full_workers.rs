//! A worker whose outgoing queue is full costs no call. The call goes to another
//! worker, or waits.

use super::*;
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const CALLER: u64 = 1;
/// This worker registers first, so it is offered the first call.
const FIRST: u64 = 42;
const SECOND: u64 = 43;
const ROUTE: &str = "rpc://acme/work/jobs/run";
const LONG: Duration = Duration::from_secs(600);

/// A session that records what it receives and has no room for calls while full.
#[derive(Default)]
struct Session {
    full: AtomicBool,
    offered: AtomicUsize,
    calls: parking_lot::Mutex<Vec<uuid::Uuid>>,
    /// The code of each answer, 0 for success.
    answers: parking_lot::Mutex<Vec<u16>>,
}

impl MailboxSink for Session {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let frame = envelope.payload::<FrameContext>().expect("frame");
        match frame.msg_type.as_u16() {
            RPC_MSG_TYPE_REQUEST => {
                self.offered.fetch_add(1, Ordering::SeqCst);
                if self.full.load(Ordering::SeqCst) {
                    return Err(DeliveryError::MailboxFull {
                        capacity: 1,
                        current_len: 1,
                    });
                }
                let call = uuid::Uuid::from_slice(&frame.payload[..16]).expect("call id");
                self.calls.lock().push(call);
            }
            RPC_MSG_TYPE_RESPONSE => {
                let answer = parse_forwarded_rpc_response(frame);
                let error = crate::wire::rpc_codec::decode_error_body(&answer.body);
                self.answers.lock().push(error.map_or(0, |(code, _)| code));
            }
            _ => {}
        }
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

impl Session {
    fn set_full(&self, full: bool) {
        self.full.store(full, Ordering::SeqCst);
    }

    fn offered(&self) -> usize {
        self.offered.load(Ordering::SeqCst)
    }
}

struct Broker {
    router: Arc<Router>,
    sink: RpcDomain,
    caller: Arc<Session>,
    first: Arc<Session>,
    second: Arc<Session>,
}

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

impl Broker {
    /// Both workers serve one route with one slot each.
    fn new(configure: impl FnOnce(RpcDomain) -> RpcDomain) -> Self {
        let router = Arc::new(Router::new());
        let admin = crate::control::admin::AdminReadModel::new();
        let sink = configure(RpcDomain::new(router.clone(), admin).with_request_timeout(LONG));
        let [caller, first, second] = [CALLER, FIRST, SECOND].map(|id| {
            let session = Arc::new(Session::default());
            router.register(session_inbox_address(family(), id), session.clone());
            session
        });
        let broker = Self {
            router,
            sink,
            caller,
            first,
            second,
        };
        broker.register(FIRST, ROUTE);
        broker.register(SECOND, ROUTE);
        // Sweeps run when a test asks for one, not when enough time has passed.
        broker.sink.inspect_family_for_tests(family(), |core| {
            core.last_inline_timeout_elapsed_us
                .store(u64::MAX, Ordering::SeqCst);
        });
        broker
    }

    fn register(&self, session: u64, route: &str) {
        self.register_with(session, route, 1);
    }

    fn register_with(&self, session: u64, route: &str, max_concurrent: usize) {
        self.sink.register_registration_for_tests(RpcWorker::new(
            RouteAddress::new(family(), Route::new(route)),
            session_inbox_address(family(), session),
            session,
            max_concurrent,
        ));
    }

    fn send(&self, session: u64, message: u16, payload: Vec<u8>) {
        let frame = FrameContext::new(
            session,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(message),
            Bytes::from(payload),
            family(),
        );
        let from = session_inbox_address(family(), session);
        let to = RouteAddress::new(family(), Route::new("rpc://inbound"));
        self.sink
            .deliver(Envelope::from_route(from, to, frame))
            .expect("deliver frame");
    }

    fn call_route(&self, route: &str) -> uuid::Uuid {
        let request = crate::testkit::build_rpc_request(route, b"ping");
        let (_, request) = crate::testkit::extract_single_tlv_field(&request);
        self.send(CALLER, RPC_MSG_TYPE_REQUEST, request.to_vec());
        uuid::Uuid::from_slice(&request[..16]).expect("call id")
    }

    fn call(&self) -> uuid::Uuid {
        self.call_route(ROUTE)
    }

    fn answer(&self, worker: u64, call: uuid::Uuid) {
        let done =
            crate::domain::protocol::RpcResponse::chunk(call, 0, Bytes::from_static(b"ok"), true);
        let done = crate::wire::rpc_codec::encode_response_message(&done);
        self.send(worker, RPC_MSG_TYPE_RESPONSE, done);
    }

    fn sweep(&self) {
        self.sink.expire_timed_out_requests_at(Instant::now());
    }
}

#[test]
fn should_give_calls_to_the_next_worker_while_the_queue_of_the_first_is_full() {
    // Arrange
    let broker = Broker::new(|sink| sink);
    broker.first.set_full(true);

    // Act
    for _ in 0..10 {
        let call = broker.call();
        broker.answer(SECOND, call);
    }

    // Assert
    assert_eq!(*broker.caller.answers.lock(), [0; 10]);
    assert_eq!(broker.first.offered(), 1);
}

#[test]
fn should_pass_over_every_registration_of_a_full_worker() {
    // Arrange
    let other = "rpc://acme/work/other/run";
    let broker = Broker::new(|sink| sink);
    broker.register(FIRST, other);
    broker.register(SECOND, other);
    broker.first.set_full(true);
    let first_call = broker.call();

    // Act
    let second_call = broker.call_route(other);

    // Assert
    assert_eq!(broker.first.offered(), 1);
    assert_eq!(*broker.second.calls.lock(), [first_call, second_call]);
}

#[test]
fn should_hold_calls_in_order_until_a_full_worker_is_tried_again() {
    // Arrange
    let broker = Broker::new(|sink| sink);
    broker.first.set_full(true);
    broker.second.set_full(true);
    let calls = [broker.call(), broker.call(), broker.call()];
    let answered_meanwhile = broker.caller.answers.lock().len();
    broker.second.set_full(false);

    // Act
    broker.sweep();
    for call in calls {
        broker.answer(SECOND, call);
    }

    // Assert
    assert_eq!(answered_meanwhile, 0);
    assert_eq!(*broker.second.calls.lock(), calls);
    assert_eq!(*broker.caller.answers.lock(), [0; 3]);
}

#[test]
fn should_offer_a_held_call_to_a_full_worker_that_finishes_another() {
    // Arrange
    let broker = Broker::new(|sink| sink);
    broker.register(FIRST, "rpc://acme/work/other/run");
    let running = broker.call_route("rpc://acme/work/other/run");
    broker.first.set_full(true);
    broker.second.set_full(true);
    let held = broker.call();
    broker.first.set_full(false);

    // Act
    broker.answer(FIRST, running);

    // Assert
    assert_eq!(*broker.first.calls.lock(), [running, held]);
}

/// The worker has lowered its limit for the route of the call that it finishes, so
/// that route takes no call yet. The other one does.
#[test]
fn should_offer_a_held_call_when_a_full_worker_finishes_one_of_a_route_over_its_limit() {
    // Arrange
    let [busy, other] = ["rpc://acme/work/busy/run", "rpc://acme/work/other/run"];
    let broker = Broker::new(|sink| sink);
    broker.register_with(FIRST, busy, 3);
    broker.register(FIRST, other);
    let running = [busy; 3].map(|route| broker.call_route(route));
    broker.register_with(FIRST, busy, 1);
    broker.first.set_full(true);
    let held = broker.call_route(other);
    broker.first.set_full(false);

    // Act
    broker.answer(FIRST, running[0]);

    // Assert
    let [first, second, third] = running;
    assert_eq!(*broker.first.calls.lock(), [first, second, third, held]);
}

#[test]
fn should_offer_a_held_call_to_a_worker_that_registers() {
    // Arrange
    let broker = Broker::new(|sink| sink);
    broker.first.set_full(true);
    broker.second.set_full(true);
    let held = broker.call();
    let worker = Arc::new(Session::default());
    let inbox = session_inbox_address(family(), 44);
    broker.router.register(inbox, worker.clone());
    let mut subscribe = crate::wire::payload_codec::PayloadEncoder::new();
    subscribe.put_string(ROUTE);
    subscribe.put_u32(1);
    subscribe.put_u8(0);

    // Act
    broker.send(44, 300, subscribe.finish());

    // Assert
    assert_eq!(*worker.calls.lock(), [held]);
}

#[test]
fn should_time_out_a_held_call_at_its_deadline() {
    // Arrange
    let broker = Broker::new(|sink| sink);
    broker.first.set_full(true);
    broker.second.set_full(true);
    broker.call();

    // Act
    broker
        .sink
        .expire_timed_out_requests_at(Instant::now() + LONG);

    // Assert
    let timeout = crate::wire::error_codes::rpc::ERR_TIMEOUT;
    assert_eq!(*broker.caller.answers.lock(), [timeout]);
    assert_eq!(broker.sink.pending_request_count(), 0);
}

#[test]
fn should_answer_busy_when_no_more_calls_may_wait_for_full_workers() {
    // Arrange
    let broker = Broker::new(|sink| sink.with_route_pending_capacity(2));
    broker.first.set_full(true);
    broker.second.set_full(true);

    // Act
    for _ in 0..3 {
        broker.call();
    }

    // Assert
    let busy = crate::wire::error_codes::rpc::ERR_BUSY;
    assert_eq!(*broker.caller.answers.lock(), [busy]);
    assert_eq!(broker.sink.pending_request_count(), 2);
}

#[test]
fn should_keep_what_belongs_to_a_call_that_a_full_worker_refuses() {
    // Arrange
    let mut state = RpcState::new();
    let address = RouteAddress::new(family(), Route::new(ROUTE));
    let worker = RpcWorker::new(address, session_inbox_address(family(), FIRST), FIRST, 1);
    state.register_registration(worker);
    let id = uuid::Uuid::new_v4();
    let request = crate::domain::protocol::RpcRequest::new(
        family(),
        id,
        Route::new(ROUTE),
        Bytes::from_static(b"body"),
    );
    let received_at = Instant::now();
    let deadline = received_at + Duration::from_secs(9);
    state.dispatch_or_queue_request_with_deadline(
        request.clone(),
        received_at,
        Some(deadline),
        CALLER,
        session_inbox_address(family(), CALLER),
        LONG,
        10,
        10,
        None,
        Some(&"trace".into()),
    );
    let key = RpcCorrelationKey {
        family: family(),
        correlation_id: id,
    };
    state.pending.mark_answered_by_ingress(&key);

    // Act
    let held = state.hold_refused_call(&request, FIRST);

    // Assert
    let (_, call) = state.pending.iter_queued().next().expect("held call");
    assert!(held && call.answered_by_ingress);
    assert_eq!(
        (call.submitted_at_instant, call.expires_at),
        (received_at, deadline)
    );
    assert_eq!(call.trace_context.as_deref(), Some(&b"trace"[..]));
    assert_eq!(call.request.body, request.body);
}

/// Leave room for exactly one waiting call with a "ping" body.
fn one_waiting_call() -> Broker {
    let broker = Broker::new(|sink| sink.with_global_pending_capacity_for_tests(3));
    broker.sink.inspect_primary_state_for_tests(|state| {
        state
            .pending
            .set_queue_byte_limit(ROUTE.len() + b"ping".len());
    });
    broker.first.set_full(true);
    broker.second.set_full(true);
    broker.call();
    broker
}

#[test]
fn should_answer_busy_when_waiting_calls_on_another_route_fill_the_family() {
    // Arrange
    let broker = one_waiting_call();
    let other = "rpc://acme/work/else/run";
    broker.register(FIRST, other);

    // Act
    broker.call_route(other);

    // Assert
    assert_eq!(*broker.caller.answers.lock(), [6005]);
    assert_eq!(broker.sink.queued_request_count_for_tests(), 1);
    assert_eq!(
        broker
            .sink
            .config
            .global_pending_count
            .load(Ordering::Acquire),
        1
    );
}

#[test]
fn should_deliver_a_call_that_needs_no_waiting_space() {
    // Arrange
    let broker = Broker::new(|sink| sink);
    let other = "rpc://acme/work/else/run";
    broker.register(SECOND, other);
    broker.sink.inspect_primary_state_for_tests(|state| {
        state
            .pending
            .set_queue_byte_limit(ROUTE.len() + b"ping".len());
    });
    broker.call();
    broker.call();
    broker.call();

    // Act
    let next = broker.call_route(other);

    // Assert
    assert_eq!(broker.second.calls.lock().last(), Some(&next));
    assert_eq!(broker.sink.queued_request_count_for_tests(), 1);
    assert!(broker.caller.answers.lock().is_empty());
}

#[test]
fn should_return_waiting_bytes_on_dispatch() {
    // Arrange
    let broker = one_waiting_call();
    broker.second.set_full(false);

    // Act
    broker.sweep();
    broker.call();

    // Assert
    assert_eq!(broker.second.calls.lock().len(), 1);
    assert_eq!(broker.sink.queued_request_count_for_tests(), 1);
    assert!(broker.caller.answers.lock().is_empty());
}

#[test]
fn should_return_waiting_bytes_at_the_deadline() {
    // Arrange
    let broker = one_waiting_call();

    // Act
    broker
        .sink
        .expire_timed_out_requests_at(Instant::now() + LONG);
    broker.call();

    // Assert
    assert_eq!(
        *broker.caller.answers.lock(),
        [crate::wire::error_codes::rpc::ERR_TIMEOUT]
    );
    assert_eq!(broker.sink.queued_request_count_for_tests(), 1);
}

#[test]
fn should_return_waiting_bytes_on_cancellation() {
    // Arrange
    let broker = one_waiting_call();
    let id = broker.sink.inspect_primary_state_for_tests(|state| {
        state.pending.iter_queued().next().unwrap().0.correlation_id
    });
    let mut payload = vec![1];
    payload.extend_from_slice(id.as_bytes());
    payload.push(1);

    // Act
    broker.send(CALLER, 304, payload);
    broker.call();

    // Assert
    assert!(broker.caller.answers.lock().is_empty());
    assert_eq!(broker.sink.queued_request_count_for_tests(), 1);
}

#[test]
fn should_return_waiting_bytes_on_disconnect() {
    // Arrange
    let broker = one_waiting_call();
    let request = crate::testkit::build_rpc_request(ROUTE, b"ping");
    let (_, body) = crate::testkit::extract_single_tlv_field(&request);

    // Act
    broker.sink.apply_session_cleanup(CALLER);
    broker.send(7, RPC_MSG_TYPE_REQUEST, body.to_vec());

    // Assert
    assert_eq!(broker.sink.queued_request_count_for_tests(), 1);
    assert_eq!(
        broker
            .sink
            .config
            .global_pending_count
            .load(Ordering::Acquire),
        1
    );
}

#[test]
fn should_release_worker_credit_when_a_refused_call_cannot_fit() {
    // Arrange
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let broker = Broker::new(|sink| {
        sink.with_global_pending_capacity_for_tests(1)
            .with_metrics(metrics.clone())
    });
    broker.sink.inspect_primary_state_for_tests(|state| {
        state
            .pending
            .set_queue_byte_limit(ROUTE.len() + b"ping".len() - 1);
    });
    broker.first.set_full(true);

    // Act
    broker.call();
    let next = broker.call();

    // Assert
    assert_eq!(*broker.caller.answers.lock(), [6005]);
    assert_eq!(metrics.counter_get("fitz_rpc_worker_queue_full_total"), 1);
    assert_eq!(broker.first.offered(), 1);
    assert_eq!(*broker.second.calls.lock(), [next]);
    assert_eq!(broker.sink.pending_request_count(), 1);
}
