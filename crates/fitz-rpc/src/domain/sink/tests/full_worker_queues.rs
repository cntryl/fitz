//! A worker whose outbound queue is full costs no call that another can take.

use super::*;
use bytes::Bytes;
use fitz_core::runtime::WriteStall;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const STUCK: u64 = 42;
const HEALTHY: u64 = 43;

/// A session that records what it receives and refuses calls while it is full.
#[derive(Default)]
struct Session {
    full: AtomicBool,
    offered: AtomicUsize,
    calls: parking_lot::Mutex<Vec<uuid::Uuid>>,
    answers: parking_lot::Mutex<Vec<u16>>,
    closes: AtomicUsize,
    /// What the session's connection says about its writes.
    stall: parking_lot::Mutex<Option<WriteStall>>,
}

impl MailboxSink for Session {
    fn write_stall(&self) -> Option<WriteStall> {
        *self.stall.lock()
    }

    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        if envelope
            .payload::<fitz_core::runtime::SessionCloseRequest>()
            .is_some()
        {
            self.closes.fetch_add(1, Ordering::SeqCst);
            return Ok(());
        }
        let Some(frame) = envelope.payload::<FrameContext>() else {
            return Ok(());
        };
        if frame.msg_type.as_u16() == RPC_MSG_TYPE_REQUEST {
            self.offered.fetch_add(1, Ordering::SeqCst);
            if self.full.load(Ordering::SeqCst) {
                return Err(DeliveryError::MailboxFull {
                    capacity: 1,
                    current_len: 1,
                });
            }
            let call = uuid::Uuid::from_slice(&frame.payload[..16]).expect("call id");
            self.calls.lock().push(call);
        } else if frame.msg_type.as_u16() == RPC_MSG_TYPE_RESPONSE {
            let answer = parse_forwarded_rpc_response(frame);
            let code =
                crate::wire::rpc_codec::decode_error_body(&answer.body).map_or(0, |(code, _)| code);
            self.answers.lock().push(code);
        }
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

struct Broker {
    sink: RpcDomain,
    admin: Arc<crate::control::admin::AdminReadModel>,
    caller: Arc<Session>,
    stuck: Arc<Session>,
    healthy: Arc<Session>,
}

const CALLER: u64 = 1;
const ROUTE: &str = "rpc://acme/work/jobs/run";

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

impl Broker {
    /// Both workers serve one route with one slot each; `STUCK` comes first.
    fn with_two_workers(request_timeout: Duration) -> Self {
        let router = Arc::new(Router::new());
        let admin = crate::control::admin::AdminReadModel::new();
        let sink =
            RpcDomain::new(router.clone(), admin.clone()).with_request_timeout(request_timeout);
        let [caller, stuck, healthy] = [CALLER, STUCK, HEALTHY].map(|id| {
            let session = Arc::new(Session::default());
            router.register(session_inbox_address(family(), id), session.clone());
            session
        });
        let broker = Self {
            sink,
            admin,
            caller,
            stuck,
            healthy,
        };
        broker.register(STUCK, 1);
        broker.register(HEALTHY, 1);
        // Sweeps run when a test asks for one, not when enough time has passed.
        broker.sink.inspect_family_for_tests(family(), |core| {
            core.last_inline_timeout_elapsed_us
                .store(u64::MAX, Ordering::SeqCst);
        });
        broker
    }

    fn register(&self, session: u64, slots: usize) {
        self.sink.register_registration_for_tests(RpcWorker::new(
            RouteAddress::new(family(), Route::new(ROUTE)),
            session_inbox_address(family(), session),
            session,
            slots,
        ));
    }

    fn send(&self, session: u64, message: u16, payload: Vec<u8>) {
        self.sink
            .deliver(Envelope::from_route(
                session_inbox_address(family(), session),
                RouteAddress::new(family(), Route::new("rpc://inbound")),
                FrameContext::new(
                    session,
                    crate::wire::frame::ChannelId::Rpc,
                    crate::wire::message::MessageType::new(message),
                    Bytes::from(payload),
                    family(),
                ),
            ))
            .expect("deliver frame");
    }

    fn call(&self) -> uuid::Uuid {
        let request = crate::testkit::build_rpc_request(ROUTE, b"ping");
        let (_, request) = crate::testkit::extract_single_tlv_field(&request);
        self.send(CALLER, RPC_MSG_TYPE_REQUEST, request.to_vec());
        uuid::Uuid::from_slice(&request[..16]).expect("call id")
    }

    fn complete(&self, worker: u64, call: uuid::Uuid) {
        let done =
            crate::domain::protocol::RpcResponse::chunk(call, 0, Bytes::from_static(b"ok"), true);
        let done = crate::wire::rpc_codec::encode_response_message(&done);
        self.send(worker, RPC_MSG_TYPE_RESPONSE, done);
    }

    fn sweep(&self) {
        self.sink.expire_timed_out_requests_at(Instant::now());
    }
}

const LONG: Duration = Duration::from_secs(600);

#[test]
fn should_give_calls_to_the_next_worker_when_the_first_has_a_full_queue() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    broker.stuck.full.store(true, Ordering::SeqCst);

    // Act
    for _ in 0..10 {
        let call = broker.call();
        broker.complete(HEALTHY, call);
    }

    // Assert
    assert_eq!(*broker.caller.answers.lock(), [0; 10]);
    assert_eq!(
        broker.stuck.offered.load(Ordering::SeqCst),
        1,
        "a worker that just refused a call must be passed over"
    );
}

#[test]
fn should_keep_waiting_calls_in_order_when_a_freed_worker_has_a_full_queue() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let on_stuck = broker.call();
    let mut on_healthy = broker.call();
    let waiting: Vec<_> = (0..5).map(|_| broker.call()).collect();
    broker.stuck.full.store(true, Ordering::SeqCst);

    // Act
    broker.complete(STUCK, on_stuck);
    for call in &waiting {
        broker.complete(HEALTHY, on_healthy);
        on_healthy = *call;
    }
    broker.complete(HEALTHY, on_healthy);

    // Assert
    assert_eq!(*broker.caller.answers.lock(), [0; 7]);
    assert_eq!(broker.healthy.calls.lock()[1..], waiting);
}

#[test]
fn should_refuse_one_waiting_call_when_every_worker_queue_is_full() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let on_stuck = broker.call();
    let on_healthy = broker.call();
    let waiting: Vec<_> = (0..4).map(|_| broker.call()).collect();
    broker.stuck.full.store(true, Ordering::SeqCst);
    broker.healthy.full.store(true, Ordering::SeqCst);

    // Act
    broker.complete(STUCK, on_stuck);
    broker.complete(HEALTHY, on_healthy);
    let refused = broker.caller.answers.lock().clone();
    broker.healthy.full.store(false, Ordering::SeqCst);
    broker.sweep();

    // Assert
    assert_eq!(refused, [0, 0, crate::wire::error_codes::rpc::ERR_BUSY]);
    assert_eq!(broker.healthy.calls.lock()[1..], waiting[1..2]);
    assert_eq!(broker.sink.pending_request_count(), 3);
}

#[test]
fn should_offer_calls_again_to_a_worker_that_answers() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let on_stuck = broker.call();
    let on_healthy = broker.call();
    broker.stuck.full.store(true, Ordering::SeqCst);
    broker.complete(STUCK, on_stuck);
    let waiting = broker.call();
    let passed_over = broker.stuck.calls.lock().clone();
    broker.stuck.full.store(false, Ordering::SeqCst);

    // Act
    broker.complete(STUCK, on_stuck);

    // Assert
    assert_eq!(passed_over, [on_stuck]);
    assert_eq!(*broker.stuck.calls.lock(), [on_stuck, waiting]);
    assert_eq!(*broker.healthy.calls.lock(), [on_healthy]);
}

/// How long a connection may take no data.
const LIMIT: Duration = Duration::from_secs(5);
const ALMOST_LIMIT: Duration = Duration::from_millis(4_999);
/// The same while the memory that all connections share is short.
const SHORT_LIMIT: Duration = Duration::from_secs(1);
const ALMOST_SHORT_LIMIT: Duration = Duration::from_millis(999);
const MOMENT: Duration = Duration::from_millis(1);

impl Session {
    /// The connection takes no data from `since` on.
    fn stall(&self, since: Instant, held_bytes: usize, memory_shortfall: usize) {
        *self.stall.lock() = Some(WriteStall {
            since,
            held_bytes,
            memory_shortfall,
        });
    }
}

impl Broker {
    /// Runs a sweep at `now`. Returns which workers were asked to close by then.
    fn closed_at(&self, now: Instant) -> [bool; 2] {
        self.sink.expire_timed_out_requests_at(now);
        [&self.stuck, &self.healthy].map(|worker| worker.closes.load(Ordering::SeqCst) > 0)
    }
}

#[test]
fn should_close_a_worker_that_stopped_reading_although_it_takes_small_calls() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    broker.register(STUCK, 20);
    broker.register(HEALTHY, 20);
    let start = Instant::now();
    broker.stuck.stall(start, 1, 0);
    let mut closed = Vec::new();

    // Act
    for second in 1..=5 {
        broker.stuck.full.store(false, Ordering::SeqCst);
        let [_small, _other_small] = [broker.call(), broker.call()];
        broker.stuck.full.store(true, Ordering::SeqCst);
        let [_large, _other_large] = [broker.call(), broker.call()];
        closed.push(broker.closed_at(start + Duration::from_secs(second)));
    }

    // Assert
    let taken = broker.stuck.calls.lock().len();
    let refused = broker.stuck.offered.load(Ordering::SeqCst) - taken;
    assert_eq!([taken, refused], [5, 5]);
    assert_eq!(closed[..4], [[false, false]; 4]);
    assert_eq!(closed[4], [true, false]);
}

#[test]
fn should_close_a_worker_that_stopped_reading_when_no_call_comes() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let start = Instant::now();
    broker.stuck.stall(start, 1, 0);

    // Act
    let before = broker.closed_at(start + ALMOST_LIMIT);
    let after = broker.closed_at(start + LIMIT);

    // Assert
    assert_eq!([before, after], [[false, false], [true, false]]);
}

#[test]
fn should_keep_a_slow_worker_whose_connection_takes_some_data() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    broker.stuck.full.store(true, Ordering::SeqCst);
    let start = Instant::now();

    // Act
    let closed: Vec<_> = (1..20)
        .map(|round| {
            let call = broker.call();
            broker.complete(HEALTHY, call);
            let took_data = start + LIMIT * round;
            broker.stuck.stall(took_data, usize::MAX, 0);
            broker.closed_at(took_data + ALMOST_LIMIT)
        })
        .collect();

    // Assert
    assert_eq!(closed, [[false, false]; 19]);
}

#[test]
fn should_count_an_answer_as_a_sign_that_the_worker_reads() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let start = Instant::now();
    broker.stuck.stall(start, 1, 0);
    let call = broker.call();
    std::thread::sleep(MOMENT);
    broker.complete(STUCK, call);

    // Act
    let after_the_stall = broker.closed_at(start + LIMIT);
    let after_the_answer = broker.closed_at(Instant::now() + LIMIT);

    // Assert
    assert_eq!(
        [after_the_stall, after_the_answer],
        [[false, false], [true, false]]
    );
}

#[test]
fn should_free_short_memory_sooner_by_closing_the_worker_that_holds_the_most() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let start = Instant::now();
    broker.stuck.stall(start, 5, 4);
    broker.healthy.stall(start, 3, 4);

    // Act
    let before = broker.closed_at(start + ALMOST_SHORT_LIMIT);
    let after = broker.closed_at(start + SHORT_LIMIT);

    // Assert
    assert_eq!([before, after], [[false, false], [true, false]]);
}

#[test]
fn should_not_free_short_memory_by_closing_a_worker_that_reads() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let start = Instant::now();
    broker.stuck.stall(start, 3, 4);
    broker.healthy.stall(start + MOMENT, 5, 4);

    // Act
    let closed = broker.closed_at(start + SHORT_LIMIT);

    // Assert
    assert_eq!(closed, [true, false]);
}

#[test]
fn should_drop_a_refused_call_from_the_admin_view() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    broker.stuck.full.store(true, Ordering::SeqCst);
    broker.healthy.full.store(true, Ordering::SeqCst);
    // The view is due for a refresh, so the call is copied before it is offered.
    std::thread::sleep(Duration::from_micros(RPC_ADMIN_SNAPSHOT_INTERVAL_US * 2));

    // Act
    broker.call();
    broker.sink.refresh_admin_snapshot_if_dirty();

    // Assert
    assert_eq!(broker.caller.answers.lock().len(), 1);
    assert_eq!(broker.admin.rpc_pending(None).len(), 0);
}

#[test]
fn should_forget_a_route_whose_worker_unsubscribed_before_it_disconnected() {
    // Arrange
    let broker = Broker::with_two_workers(LONG);
    let worker = 44;
    let route = "rpc://acme/work/other/run";
    let addr = RouteAddress::new(family(), Route::new(route));
    broker.sink.register_registration_for_tests(
        RpcWorker::new(
            addr.clone(),
            session_inbox_address(family(), worker),
            worker,
            1,
        )
        .with_cancellation_support(true),
    );
    let ended = test_pending_request(
        family(),
        &Route::new(route),
        CALLER,
        worker,
        Instant::now() + LONG,
    );
    let routes = broker.sink.inspect_primary_state_for_tests(move |state| {
        state.ensure_route_state_for_family(family(), addr.route());
        let call = uuid::Uuid::new_v4();
        state
            .pending
            .track_pending_for_family(family(), call, ended);
        let key = RpcCorrelationKey {
            family: family(),
            correlation_id: call,
        };
        state.pending.begin_cancellation(key, Instant::now() + LONG);
        state.unregister_registration(&addr, worker);
        let before = state.routes.len();

        // Act
        state.cleanup_session(worker);
        (before, state.routes.len())
    });

    // Assert
    assert_eq!(routes, (1, 0));
}
