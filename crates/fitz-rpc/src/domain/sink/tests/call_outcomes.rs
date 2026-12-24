//! Every call counts once when it ends for its caller, however it ends.

use super::*;
use crate::domain::metrics::{
    METRIC_CANCELLED_TOTAL, METRIC_FAILURE_TOTAL, METRIC_LATENCY_MS, METRIC_REQUESTS_TOTAL,
    METRIC_SUCCESS_TOTAL,
};
use crate::domain::protocol::{RpcClientRequestIngress, RpcDecodeError};
use crate::domain::{RpcClientRequest, RpcMessage, RpcRequest, RpcResponse};
use bytes::Bytes;
use fitz_core::observability::metrics::MetricsCollector;
use uuid::Uuid;

const CALLER: u64 = 7;
const WORKER: u64 = 42;
/// More than the request timeout of the broker under test.
const TOO_LONG: Duration = Duration::from_secs(60);

const FULL: DeliveryError = DeliveryError::MailboxFull {
    capacity: 1,
    current_len: 1,
};
const DOES_NOT_FIT: DeliveryError = DeliveryError::InvalidPayload { len: 2, max: 1 };

const FIRST: Uuid = Uuid::from_u128(1);
const SECOND: Uuid = Uuid::from_u128(2);
const THIRD: Uuid = Uuid::from_u128(3);

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

/// Takes what it is given until it is told which error to return instead.
#[derive(Default)]
struct Inbox {
    error: parking_lot::Mutex<Option<DeliveryError>>,
}

impl MailboxSink for Inbox {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        self.error.lock().clone().map_or(Ok(()), Err)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Totals {
    requests: u64,
    successes: u64,
    failures: u64,
    cancelled: u64,
    open: u64,
}

/// One route with at most one worker, and one caller.
struct Broker {
    sink: RpcDomain,
    metrics: MetricsCollector,
    route: Route,
    caller: Arc<Inbox>,
    worker: Arc<Inbox>,
}

impl Broker {
    /// Start a broker whose route has room for one waiting call.
    fn start() -> Self {
        Self::with_queue(1)
    }

    fn with_queue(waiting_calls: usize) -> Self {
        let router = Arc::new(Router::new());
        let metrics = MetricsCollector::new();
        // The other family keeps the broker running when this one fails.
        let families = [family(), RouteFamily::new(2)];
        let admin = crate::control::admin::AdminReadModel::new();
        let sink = RpcDomain::new_with_families(router.clone(), admin, &families)
            .with_route_pending_capacity(waiting_calls)
            .with_metrics(metrics.clone());
        let caller = Arc::new(Inbox::default());
        let worker = Arc::new(Inbox::default());
        router.register(session_inbox_address(family(), CALLER), caller.clone());
        router.register(session_inbox_address(family(), WORKER), worker.clone());
        Self {
            sink,
            metrics,
            route: Route::new("rpc://acme/work/jobs/run"),
            caller,
            worker,
        }
    }

    /// Register a worker that takes one call at a time.
    fn worker(&self, supports_cancellation: bool) {
        self.sink.register_registration_for_tests(
            test_rpc_worker(family(), &self.route, WORKER)
                .with_cancellation_support(supports_cancellation),
        );
    }

    fn envelope(
        session_id: u64,
        message_type: u16,
        message: Result<RpcMessage, RpcDecodeError>,
        payload: Vec<u8>,
        received_at: Instant,
    ) -> Envelope {
        let meta = fitz_core::runtime::ClientFrameMeta::new(
            session_id,
            fitz_core::runtime::ClientChannel::Rpc,
            message_type,
            family(),
        );
        Envelope::from_route(
            session_inbox_address(family(), session_id),
            RouteAddress::new(family(), Route::new("rpc://inbound")),
            RpcClientRequestIngress {
                request: RpcClientRequest::new_with_payload(meta, message, payload.into()),
                received_at,
            },
        )
    }

    fn deliver(&self, session_id: u64, message_type: u16, message: RpcMessage) {
        let envelope = Self::envelope(
            session_id,
            message_type,
            Ok(message),
            Vec::new(),
            Instant::now(),
        );
        // A family that failed or stopped returns an error.
        let _ = self.sink.deliver(envelope);
    }

    fn request(&self, id: Uuid) -> RpcMessage {
        let body = Bytes::from_static(b"run");
        RpcMessage::Request(RpcRequest::new(family(), id, self.route.clone(), body))
    }

    fn call(&self, id: Uuid) {
        self.deliver(CALLER, 302, self.request(id));
    }

    fn call_received_at(&self, id: Uuid, received_at: Instant) {
        let envelope = Self::envelope(CALLER, 302, Ok(self.request(id)), Vec::new(), received_at);
        self.sink.deliver(envelope).expect("deliver call");
    }

    fn respond(&self, id: Uuid, seq: u64, body: Vec<u8>, stream_end: bool) {
        let id = self.sink.worker_correlation_for_tests(family(), id);
        let response = RpcResponse::chunk(id, seq, body.into(), stream_end);
        self.deliver(WORKER, 303, RpcMessage::Response(response));
    }

    fn answer(&self, id: Uuid) {
        self.respond(id, 0, b"done".to_vec(), true);
    }

    fn control(&self, session_id: u64, payload: Vec<u8>) {
        let message = Err(RpcDecodeError::StructurallyUndecodable(String::new()));
        let envelope = Self::envelope(session_id, 304, message, payload, Instant::now());
        self.sink.deliver(envelope).expect("deliver control");
    }

    fn cancel(&self, id: Uuid) {
        self.control(CALLER, [[1].as_slice(), id.as_bytes(), &[1]].concat());
    }

    fn confirm_cleanup(&self, id: Uuid) {
        let id = self.sink.worker_correlation_for_tests(family(), id);
        self.control(WORKER, [[3].as_slice(), id.as_bytes()].concat());
    }

    fn disconnect(&self, session_id: u64) {
        self.sink
            .deliver_high_priority(Envelope::new(
                RouteAddress::new(family(), Route::new("rpc://cleanup")),
                fitz_core::runtime::SessionCleanup { session_id },
            ))
            .expect("clean up session");
    }

    fn unregister(&self) {
        let worker_addr = RouteAddress::new(family(), self.route.clone());
        self.deliver(WORKER, 301, RpcMessage::UnregisterWorker { worker_addr });
    }

    fn expire_calls(&self) {
        self.sink
            .expire_timed_out_requests_at(Instant::now() + TOO_LONG);
    }

    /// Call a worker that cannot take the call.
    fn call_refused_by(&self, error: DeliveryError) {
        self.worker(true);
        *self.worker.error.lock() = Some(error);
        self.call(FIRST);
    }

    /// Let a waiting call reach a worker that cannot take it.
    fn queued_call_refused_by(&self, error: DeliveryError) {
        self.worker(true);
        self.call(FIRST);
        self.call(SECOND);
        *self.worker.error.lock() = Some(error);
        self.answer(FIRST);
    }

    fn fail_family(&self) {
        self.sink.panic_family_actor_for_failpoint(family());
        self.wait_until_failed();
    }

    /// Fail the family while a call waits in its mailbox.
    fn fail_family_before_it_handles_a_call(&self) {
        let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        self.sink
            .block_family_actor_for_tests(family(), entered_tx, release_rx);
        entered_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("blocked actor");
        self.sink.panic_family_actor_for_failpoint(family());
        std::thread::scope(|scope| {
            scope.spawn(|| self.call(FIRST));
            let mailbox = self.sink.family_runtime.ingress();
            self.wait_until(|_| mailbox.queued_len(family()) == 2);
            release_tx.send(()).expect("release actor");
        });
        self.wait_until_failed();
    }

    fn wait_until_failed(&self) {
        self.wait_until(Self::has_failed);
    }

    fn wait_until(&self, reached: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !reached(self) {
            assert!(Instant::now() < deadline, "the family did not get there");
            std::thread::yield_now();
        }
    }

    fn has_failed(&self) -> bool {
        !self
            .sink
            .family_health_snapshot()
            .failed_families
            .is_empty()
    }

    fn totals(&self) -> Totals {
        let open = if self.has_failed() || !self.sink.is_actor_running() {
            0
        } else {
            self.sink
                .inspect_primary_state_for_tests(|state| state.waiting_callers().len())
        };
        Totals {
            requests: self.metrics.counter_get(METRIC_REQUESTS_TOTAL),
            successes: self.metrics.counter_get(METRIC_SUCCESS_TOTAL),
            failures: self.metrics.counter_get(METRIC_FAILURE_TOTAL),
            cancelled: self.metrics.counter_get(METRIC_CANCELLED_TOTAL),
            open: open as u64,
        }
    }
}

/// What happens, and how many calls then are successes, failures, cancelled and
/// still open.
type Ending = (&'static str, fn(&Broker), [u64; 4]);

const ANSWERED: &[Ending] = &[
    (
        "the last chunk of a stream",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.respond(FIRST, 0, b"chunk".to_vec(), false);
            broker.respond(FIRST, 1, b"chunk".to_vec(), true);
        },
        [1, 0, 0, 0],
    ),
    (
        "a stream that goes on",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.respond(FIRST, 0, b"chunk".to_vec(), false);
        },
        [0, 0, 0, 1],
    ),
    (
        "an answer in which the worker reports its own error",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            let code = crate::wire::error_codes::rpc::ERR_BACKEND_ERROR;
            let error = crate::wire::rpc_codec::encode_error_body(code, "out of stock");
            broker.respond(FIRST, 0, error, true);
        },
        [1, 0, 0, 0],
    ),
    (
        "an answer after a cancellation that the worker cannot follow",
        |broker| {
            broker.worker(false);
            broker.call(FIRST);
            broker.cancel(FIRST);
            broker.answer(FIRST);
        },
        [1, 0, 0, 0],
    ),
    (
        "an answer to a call that waited",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(SECOND);
            broker.answer(FIRST);
            broker.answer(SECOND);
        },
        [2, 0, 0, 0],
    ),
];

const REFUSED: &[Ending] = &[
    ("no worker", |broker| broker.call(FIRST), [0, 1, 0, 0]),
    (
        "a UUID that is in use",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(FIRST);
        },
        [0, 1, 0, 1],
    ),
    (
        "a full queue",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(SECOND);
            broker.call(THIRD);
        },
        [0, 1, 0, 2],
    ),
    (
        "a body that is too large",
        |broker| {
            broker.worker(true);
            let limit = fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize;
            let body = Bytes::from(vec![0; limit]);
            let request = RpcRequest::new(family(), FIRST, broker.route.clone(), body);
            broker.deliver(CALLER, 302, RpcMessage::Request(request));
        },
        [0, 1, 0, 0],
    ),
    (
        "a deadline that passed before the call was handled",
        |broker| {
            broker.worker(true);
            let long_ago = Instant::now().checked_sub(TOO_LONG).expect("uptime");
            broker.call_received_at(FIRST, long_ago);
        },
        [0, 1, 0, 0],
    ),
    (
        "a payload that cannot be decoded",
        |broker| {
            let message = Err(RpcDecodeError::StructurallyUndecodable(String::new()));
            let payload = FIRST.as_bytes().to_vec();
            let envelope = Broker::envelope(CALLER, 302, message, payload, Instant::now());
            broker.sink.deliver(envelope).expect("deliver call");
        },
        [0, 1, 0, 0],
    ),
    (
        "another route family",
        |broker| {
            let body = Bytes::from_static(b"run");
            let family = RouteFamily::new(2);
            let request = RpcRequest::new(family, FIRST, broker.route.clone(), body);
            broker.deliver(CALLER, 302, RpcMessage::Request(request));
        },
        [0, 1, 0, 0],
    ),
    (
        "a worker whose queue is full",
        |broker| broker.call_refused_by(FULL),
        [0, 1, 0, 0],
    ),
    (
        "a worker whose session cannot carry the call",
        |broker| broker.call_refused_by(DOES_NOT_FIT),
        [0, 1, 0, 0],
    ),
    (
        "a worker whose session cannot encode the call",
        |broker| broker.call_refused_by(DeliveryError::UnsupportedPayload),
        [0, 1, 0, 0],
    ),
    (
        "a worker whose queue is full when the call has waited",
        |broker| broker.queued_call_refused_by(FULL),
        [1, 1, 0, 0],
    ),
    (
        "a worker whose session cannot carry the call that waited",
        |broker| broker.queued_call_refused_by(DOES_NOT_FIT),
        [1, 1, 0, 0],
    ),
    (
        "a worker whose session cannot encode the call that waited",
        |broker| broker.queued_call_refused_by(DeliveryError::UnsupportedPayload),
        [1, 1, 0, 0],
    ),
];

const BROKEN_OFF: &[Ending] = &[
    (
        "a worker that is found dead",
        |broker| broker.call_refused_by(DeliveryError::ActorStopped),
        [0, 1, 0, 0],
    ),
    (
        "a worker that is found dead when the call has waited",
        |broker| broker.queued_call_refused_by(DeliveryError::ActorStopped),
        [1, 1, 0, 0],
    ),
    (
        "a dead worker that called itself",
        |broker| {
            broker.worker(true);
            *broker.worker.error.lock() = Some(DeliveryError::ActorStopped);
            broker.deliver(WORKER, 302, broker.request(FIRST));
        },
        [0, 1, 0, 0],
    ),
    (
        "a worker that disconnects",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.disconnect(WORKER);
        },
        [0, 1, 0, 0],
    ),
    (
        "a worker that unregisters the route",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.unregister();
        },
        [0, 1, 0, 0],
    ),
    (
        "a timeout on a worker that is told to stop",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.expire_calls();
            broker.answer(FIRST);
            broker.disconnect(WORKER);
        },
        [0, 1, 0, 0],
    ),
    (
        "a timeout on a worker that cannot be told",
        |broker| {
            broker.worker(false);
            broker.call(FIRST);
            broker.expire_calls();
            broker.answer(FIRST);
        },
        [0, 1, 0, 0],
    ),
    (
        "a timeout while the call waits",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(SECOND);
            broker.expire_calls();
        },
        [0, 2, 0, 0],
    ),
    (
        "a chunk that does not reach the caller",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            *broker.caller.error.lock() = Some(FULL);
            broker.respond(FIRST, 0, b"chunk".to_vec(), false);
            broker.respond(FIRST, 1, b"chunk".to_vec(), true);
            broker.disconnect(WORKER);
        },
        [0, 1, 0, 0],
    ),
    (
        "a last chunk that does not reach the caller",
        |broker| {
            broker.worker(false);
            broker.call(FIRST);
            *broker.caller.error.lock() = Some(FULL);
            broker.answer(FIRST);
        },
        [0, 1, 0, 0],
    ),
    (
        "a chunk out of sequence",
        |broker| {
            broker.worker(false);
            broker.call(FIRST);
            broker.respond(FIRST, 5, b"chunk".to_vec(), true);
        },
        [0, 1, 0, 0],
    ),
    (
        "a family that fails",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(SECOND);
            broker.fail_family();
        },
        [0, 2, 0, 0],
    ),
    (
        "a family that fails before it handles the call",
        Broker::fail_family_before_it_handles_a_call,
        [0, 1, 0, 0],
    ),
    (
        "a family that has failed before",
        |broker| {
            broker.fail_family();
            broker.call(FIRST);
        },
        [0, 1, 0, 0],
    ),
];

const CANCELLED: &[Ending] = &[
    (
        "a cancellation while the call waits",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(SECOND);
            broker.cancel(SECOND);
        },
        [0, 0, 1, 1],
    ),
    (
        "a cancellation of a running call",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.cancel(FIRST);
            broker.cancel(FIRST);
            broker.answer(FIRST);
            broker.confirm_cleanup(FIRST);
        },
        [0, 0, 1, 0],
    ),
    (
        "a cancellation whose worker never confirms",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.cancel(FIRST);
            broker.expire_calls();
            broker.disconnect(WORKER);
        },
        [0, 0, 1, 0],
    ),
    (
        "a cancellation after the worker cleaned up",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.confirm_cleanup(FIRST);
            broker.cancel(FIRST);
        },
        [0, 0, 1, 0],
    ),
    (
        "a caller that disconnects",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call(SECOND);
            broker.disconnect(CALLER);
            broker.disconnect(WORKER);
        },
        [0, 0, 2, 0],
    ),
    (
        "an answer for a caller that is gone",
        |broker| {
            broker.worker(false);
            broker.call(FIRST);
            broker.disconnect(CALLER);
            broker.answer(FIRST);
        },
        [0, 0, 1, 0],
    ),
    (
        "a timeout for a caller that is gone",
        |broker| {
            broker.worker(false);
            broker.call(FIRST);
            broker.disconnect(CALLER);
            broker.expire_calls();
        },
        [0, 0, 1, 0],
    ),
    (
        "a session that called itself and disconnects",
        |broker| {
            broker.worker(true);
            broker.deliver(WORKER, 302, broker.request(FIRST));
            broker.disconnect(WORKER);
        },
        [0, 0, 1, 0],
    ),
    (
        "a call that is handled after its caller disconnected",
        |broker| {
            broker.worker(true);
            broker.disconnect(CALLER);
            broker.call(FIRST);
        },
        [0, 0, 1, 0],
    ),
    (
        "a broker that shuts down",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.disconnect(CALLER);
            broker.disconnect(WORKER);
            broker.sink.stop();
            broker.call(SECOND);
        },
        [0, 1, 1, 0],
    ),
];

#[test]
fn should_count_every_call_once_however_it_ends() {
    for (name, end_calls, [successes, failures, cancelled, open]) in
        [ANSWERED, REFUSED, BROKEN_OFF, CANCELLED].concat()
    {
        // Arrange
        let broker = Broker::start();
        let expected = Totals {
            requests: successes + failures + cancelled + open,
            successes,
            failures,
            cancelled,
            open,
        };

        // Act
        end_calls(&broker);

        // Assert
        assert_eq!(broker.totals(), expected, "{name}");
    }
}

#[test]
fn should_count_a_call_once_when_its_handler_panics() {
    for answered_by_ingress in [false, true] {
        // Arrange
        let broker = Broker::with_queue(2);
        broker.worker(true);
        // A queue entry without its call makes the handler panic once the new
        // call waits behind it.
        let route = broker.route.clone();
        broker.sink.inspect_primary_state_for_tests(move |state| {
            state
                .ensure_route_state_for_family(family(), &route)
                .enqueue_request(THIRD);
        });
        let call = Broker::envelope(
            CALLER,
            302,
            Ok(broker.request(FIRST)),
            Vec::new(),
            Instant::now(),
        );
        assert!(!answered_by_ingress || call.try_claim_reply());

        // Act
        let handled = broker.sink.deliver(call);
        broker.wait_until_failed();

        // Assert
        assert!(handled.is_err(), "the handler must panic");
        let totals = broker.totals();
        assert_eq!((totals.requests, totals.failures), (1, 1));
        assert_eq!((totals.successes, totals.cancelled), (0, 0));
    }
}

#[test]
fn should_measure_latency_from_the_request_to_its_final_answer() {
    // Arrange
    let broker = Broker::start();
    broker.worker(true);
    let received_at = Instant::now()
        .checked_sub(Duration::from_secs(2))
        .expect("uptime");
    broker.call_received_at(FIRST, received_at);
    broker.call_received_at(SECOND, received_at);
    broker.respond(FIRST, 0, b"chunk".to_vec(), false);
    let before_final_answers = broker.metrics.histogram_get_buckets(METRIC_LATENCY_MS);

    // Act
    broker.respond(FIRST, 1, b"chunk".to_vec(), true);
    broker.answer(SECOND);
    let latencies = broker.metrics.histogram_get_buckets(METRIC_LATENCY_MS);

    // Assert
    assert_eq!(before_final_answers, None);
    // Both took more than one and at most five seconds.
    assert_eq!(latencies, Some([0, 0, 0, 0, 0, 0, 0, 2, 0]));
}
