//! Every call counts once when it ends for its caller, however it ends.

use super::*;
use crate::domain::metrics::METRIC_LATENCY_MS;
use crate::domain::protocol::RpcDecodeError;
use crate::domain::{RpcMessage, RpcRequest};
use bytes::Bytes;
use uuid::Uuid;

mod broker;
use broker::{family, Broker, Totals};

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

#[test]
fn should_count_only_accepted_calls_with_terminal_responses_in_family_activity() {
    // Arrange
    let broker = Broker::start();
    broker.worker(true);
    broker.call(FIRST);
    broker.call(SECOND);
    broker.call(THIRD);
    broker.respond(FIRST, 0, b"partial".to_vec(), false);

    // Act
    broker.respond(FIRST, 1, b"last".to_vec(), true);

    // Assert
    assert_eq!(
        fitz_core::testkit::observed_activity(&broker.admin.activity, family()),
        Some([2, 1])
    );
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
    (
        "a cancellation after the answer",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.answer(FIRST);
            broker.cancel(FIRST);
        },
        [1, 0, 0, 0],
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
        [0, 0, 0, 1],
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
        [1, 0, 0, 1],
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
        "a budget that ends before a worker is free",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            let ends_at = Instant::now() + Duration::from_millis(50);
            let received_at = ends_at.checked_sub(RPC_DEFAULT_REQUEST_TIMEOUT);
            broker.call_received_at(SECOND, received_at.expect("uptime"));
            broker.wait_until(|_| Instant::now() > ends_at);
            broker.answer(FIRST);
        },
        [1, 1, 0, 0],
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
        },
        [0, 0, 1, 0],
    ),
    (
        "a cancelled call whose family fails before its worker confirms",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.cancel(FIRST);
            broker.fail_family();
        },
        [0, 0, 1, 0],
    ),
];

/// Ingress counts the calls that it answered, however they go on.
const ANSWERED_BY_INGRESS: &[Ending] = &[
    (
        "an answer after ingress answered",
        |broker| {
            broker.worker(true);
            broker.call_answered_by_ingress(FIRST);
            broker.answer(FIRST);
        },
        [0, 0, 0, 0],
    ),
    (
        "an answer to a call that waited after ingress answered",
        |broker| {
            broker.worker(true);
            broker.call(FIRST);
            broker.call_answered_by_ingress(SECOND);
            broker.answer(FIRST);
            broker.answer(SECOND);
        },
        [1, 0, 0, 0],
    ),
    (
        "a refusal after ingress answered",
        |broker| broker.call_answered_by_ingress(FIRST),
        [0, 0, 0, 0],
    ),
    (
        "a deadline that passed before the call was handled, after ingress answered",
        |broker| {
            broker.worker(true);
            let long_ago = Instant::now().checked_sub(TOO_LONG).expect("uptime");
            broker.late_call_answered_by_ingress(FIRST, long_ago);
        },
        [0, 0, 0, 0],
    ),
    (
        "timeouts after ingress answered",
        |broker| {
            broker.worker(false);
            broker.call_answered_by_ingress(FIRST);
            broker.call_answered_by_ingress(SECOND);
            broker.expire_calls();
        },
        [0, 0, 0, 0],
    ),
    (
        "a lost worker after ingress answered",
        |broker| {
            broker.worker(true);
            broker.call_answered_by_ingress(FIRST);
            broker.disconnect(WORKER);
        },
        [0, 0, 0, 0],
    ),
    (
        "a broken stream after ingress answered",
        |broker| {
            broker.worker(false);
            broker.call_answered_by_ingress(FIRST);
            broker.respond(FIRST, 5, b"chunk".to_vec(), true);
        },
        [0, 0, 0, 0],
    ),
    (
        "cancellations after ingress answered",
        |broker| {
            broker.worker(true);
            broker.call_answered_by_ingress(FIRST);
            broker.call_answered_by_ingress(SECOND);
            broker.cancel(SECOND);
            broker.cancel(FIRST);
        },
        [0, 0, 0, 0],
    ),
    (
        "a caller that disconnects after ingress answered",
        |broker| {
            broker.worker(true);
            broker.call_answered_by_ingress(FIRST);
            broker.call_answered_by_ingress(SECOND);
            broker.disconnect(CALLER);
        },
        [0, 0, 0, 0],
    ),
    (
        "a family that fails after ingress answered",
        |broker| {
            broker.worker(true);
            broker.call_answered_by_ingress(FIRST);
            broker.call_answered_by_ingress(SECOND);
            broker.fail_family();
        },
        [0, 0, 0, 0],
    ),
];

#[test]
fn should_count_every_call_once_however_it_ends() {
    for (name, end_calls, [successes, failures, cancelled, open]) in [
        ANSWERED,
        REFUSED,
        BROKEN_OFF,
        CANCELLED,
        ANSWERED_BY_INGRESS,
    ]
    .concat()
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
        let call = broker.call_envelope(FIRST, Instant::now());
        assert!(!answered_by_ingress || call.try_claim_reply());

        // Act
        let handled = broker.sink.deliver(call);
        broker.wait_until_failed();

        // Assert
        assert!(handled.is_err(), "the handler must panic");
        let totals = broker.totals();
        let counted = u64::from(!answered_by_ingress);
        assert_eq!((totals.requests, totals.failures), (counted, counted));
        assert_eq!((totals.successes, totals.cancelled), (0, 0));
    }
}

/// Ingress answers and counts a call only if it can still claim the reply.
#[test]
fn should_claim_the_reply_to_every_call_that_it_handles() {
    // Arrange
    let broker = Broker::start();
    let no_worker = broker.call_envelope(FIRST, Instant::now());
    let runs = broker.call_envelope(FIRST, Instant::now());
    let waits = broker.call_envelope(SECOND, Instant::now());
    let queue_is_full = broker.call_envelope(THIRD, Instant::now());
    let replies = [&no_worker, &runs, &waits, &queue_is_full].map(Envelope::reply_claim);

    // Act
    broker.sink.deliver(no_worker).expect("refuse call");
    broker.worker(true);
    for call in [runs, waits, queue_is_full] {
        broker.sink.deliver(call).expect("deliver call");
    }

    // Assert
    assert_eq!(replies.map(|reply| reply.try_claim()), [false; 4]);
    assert_eq!(broker.totals().requests, 4);
}

#[test]
fn should_leave_a_call_to_ingress_when_its_family_never_handles_it() {
    let no_longer_running: [fn(&Broker); 2] = [Broker::fail_family, |broker| broker.sink.stop()];
    for end_family in no_longer_running {
        // Arrange
        let broker = Broker::start();
        end_family(&broker);
        let call = broker.call_envelope(FIRST, Instant::now());
        let reply = call.reply_claim();

        // Act
        let handled = broker.sink.deliver(call);

        // Assert
        assert!(handled.is_err());
        assert!(reply.try_claim());
        assert_eq!(broker.totals().requests, 0);
    }
}

#[test]
fn should_leave_a_waiting_call_to_ingress_when_its_family_fails() {
    // Arrange
    let broker = Broker::start();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    broker
        .sink
        .block_family_actor_for_tests(family(), entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("blocked actor");
    broker.sink.panic_family_actor_for_failpoint(family());
    let call = broker.call_envelope(FIRST, Instant::now());
    let reply = call.reply_claim();

    // Act
    let handled = std::thread::scope(|scope| {
        let handled = scope.spawn(|| broker.sink.deliver(call));
        let mailbox = broker.sink.family_runtime.ingress();
        broker.wait_until(|_| mailbox.queued_len(family()) == 2);
        release_tx.send(()).expect("release actor");
        handled.join().expect("join caller")
    });

    // Assert
    assert!(handled.is_err());
    assert!(reply.try_claim());
    assert_eq!(broker.totals().requests, 0);
}

#[test]
fn should_count_only_the_timeouts_that_ingress_has_not_counted() {
    // Arrange
    let broker = Broker::with_queue(3);
    broker.worker(false);
    broker.call_answered_by_ingress(FIRST);
    broker.call_answered_by_ingress(SECOND);
    broker.call(THIRD);

    // Act
    broker.expire_calls();

    // Assert
    let timeouts = broker.metrics.counter_get("rpc_request_timeouts_total");
    assert_eq!(timeouts, 1);
}

#[test]
fn should_not_count_a_timeout_after_the_caller_disconnected() {
    // Arrange
    let broker = Broker::start();
    broker.worker(false);
    broker.call(FIRST);
    broker.disconnect(CALLER);

    // Act
    broker.expire_calls();

    // Assert
    let totals = broker.totals();
    let timeouts = broker.metrics.counter_get("rpc_request_timeouts_total");
    assert_eq!((totals.cancelled, totals.failures, timeouts), (1, 0, 0));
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
