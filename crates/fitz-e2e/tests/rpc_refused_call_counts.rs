//! A call that ingress ends counts as a failed call, like one that the RPC
//! domain ends.

mod fixtures;

use fitz::protocol::error_codes::{protocol, rpc};
use fitz::runtime::routing::{session_inbox_address, RouteFamily};
use fitz::runtime::{DeliveryError, Envelope, MailboxSink};
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fixtures::transport::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Stands in for an RPC domain that cannot take a call.
struct FailingRpcSink(DeliveryError);

impl MailboxSink for FailingRpcSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        // Teardown waits until session cleanup is accepted.
        if envelope
            .payload::<fitz::runtime::SessionCleanup>()
            .is_some()
        {
            return Ok(());
        }
        Err(self.0.clone())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

/// The counters belong to the process, so one test at a time may use them.
static COUNTERS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Stops whoever delivers to a session until the other end is dropped.
struct StallingInbox {
    inbox: Arc<dyn MailboxSink>,
    released: crossbeam_channel::Receiver<()>,
}

impl MailboxSink for StallingInbox {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let _ = self.released.recv();
        self.inbox.deliver(envelope)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.inbox.deliver_high_priority(envelope)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    requests: u64,
    successes: u64,
    failures: u64,
    timeouts: u64,
    rejects: u64,
}

impl Counts {
    /// `failures` calls that ended, all of them with an error.
    fn failed(failures: u64) -> Self {
        Self {
            requests: failures,
            failures,
            ..Self::default()
        }
    }

    fn now() -> Self {
        let metrics = fitz::observability::metrics();
        Self {
            requests: metrics.counter_get("fitz_rpc_requests_total"),
            successes: metrics.counter_get("fitz_rpc_success_total"),
            failures: metrics.counter_get("fitz_rpc_failure_total"),
            timeouts: metrics.counter_get("rpc_request_timeouts_total"),
            rejects: metrics.counter_get("rpc_backpressure_rejects_total"),
        }
    }

    fn since(start: Self) -> Self {
        let now = Self::now();
        Self {
            requests: now.requests - start.requests,
            successes: now.successes - start.successes,
            failures: now.failures - start.failures,
            timeouts: now.timeouts - start.timeouts,
            rejects: now.rejects - start.rejects,
        }
    }
}

async fn send_call(caller: &mut TcpRpcConnector, route: &str) {
    caller
        .send_frame(&build_rpc_request(route, "run", b"body"))
        .await
        .expect("send call");
}

async fn refusal(caller: &mut TcpRpcConnector, route: &str) -> u16 {
    refusal_of(caller, &build_rpc_request(route, "run", b"body")).await
}

async fn refusal_of(caller: &mut TcpRpcConnector, call: &[u8]) -> u16 {
    caller.send_frame(call).await.expect("send call");
    let answer = caller.recv_frame(5_000).await.expect("refusal");
    let answer = parse_rpc_response_delivery(&answer).expect("terminal response");
    fitz::protocol::rpc_codec::decode_error_body(&answer.body)
        .expect("error answer")
        .0
}

#[tokio::test]
async fn should_count_calls_that_never_reach_the_rpc_domain() {
    // Arrange
    let _counters = COUNTERS.lock().await;
    let server = TestServer::start_with_auth(true)
        .await
        .expect("start server");
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    caller
        .send_frame(&build_connect_frame("acme", &generate_test_jwt("acme")))
        .await
        .expect("authenticate caller");
    server
        .wait_for_authenticated_sessions(1)
        .await
        .expect("authenticated session");
    let replace_domain = |error| {
        server
            .runtime
            .router()
            .register_domain_pattern("rpc", Arc::new(FailingRpcSink(error)));
    };
    let route = "rpc://acme/jobs/reports/run";
    let start = Counts::now();

    // Act
    let denied = refusal(&mut caller, "rpc://other/jobs/reports/run").await;
    let after_denied = Counts::since(start);
    let unreadable = refusal(&mut caller, "kv://acme/jobs/reports").await;
    let after_unreadable = Counts::since(start);
    replace_domain(DeliveryError::MailboxFull {
        capacity: 1,
        current_len: 1,
    });
    let busy = refusal(&mut caller, route).await;
    let after_busy = Counts::since(start);
    replace_domain(DeliveryError::Timeout);
    let late = refusal(&mut caller, route).await;
    let after_late = Counts::since(start);
    replace_domain(DeliveryError::ActorStopped);
    let failed = refusal(&mut caller, route).await;
    let after_failed = Counts::since(start);

    // Assert
    let with_causes = |failures, rejects, timeouts| Counts {
        timeouts,
        rejects,
        ..Counts::failed(failures)
    };
    assert_eq!(denied, rpc::ERR_UNAUTHORIZED);
    assert_eq!(after_denied, Counts::failed(1));
    assert_eq!(unreadable, rpc::ERR_INVALID_ROUTE);
    assert_eq!(after_unreadable, Counts::failed(2));
    assert_eq!(busy, rpc::ERR_BUSY);
    assert_eq!(after_busy, with_causes(3, 1, 0));
    assert_eq!(late, rpc::ERR_TIMEOUT);
    assert_eq!(after_late, with_causes(4, 1, 1));
    assert_eq!(failed, rpc::ERR_BACKEND_ERROR);
    assert_eq!(after_failed, with_causes(5, 1, 1));
}

#[tokio::test]
async fn should_count_a_call_that_the_connection_has_no_room_for() {
    // Arrange
    let _counters = COUNTERS.lock().await;
    let server = TestServer::start().await.expect("start server");
    let route = "rpc://acme/jobs/reports/run";
    let mut worker = TcpRpcConnector::connect(&server).await.expect("worker");
    worker
        .request(&build_rpc_subscribe_with_max_concurrent(route, 64), 2_000)
        .await
        .expect("subscribe");
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let start = Counts::now();

    // Act
    for _ in 0..64 {
        send_call(&mut caller, route).await;
    }
    let refused = refusal(&mut caller, route).await;
    // The refusal can overtake the calls that the RPC domain still accepts.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Counts::since(start).requests < 65 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Assert
    assert_eq!(refused, protocol::ERR_BUSY);
    let expected = Counts {
        requests: 65,
        ..Counts::failed(1)
    };
    assert_eq!(Counts::since(start), expected);
}

/// Three connections fill the room of their family with requests that wait. Then
/// one of them has reached its own limit, and a fourth has not.
#[tokio::test]
async fn should_count_calls_that_find_no_room_in_the_transport_byte_budget() {
    const ROOM: usize = 64 * 1024;

    // Arrange
    let _counters = COUNTERS.lock().await;
    let server = TestServer::start_with_transport_limits(&[("acme", 1)], ROOM, ROOM)
        .await
        .expect("start server");
    let connect = build_connect_frame("acme", &generate_test_jwt("acme"));
    let mut callers = Vec::new();
    for _ in 0..4 {
        let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
        caller.send_frame(&connect).await.expect("authenticate");
        // Its frames count in the family once it gets this answer.
        let query = build_lease_query("lease://acme/jobs/reports");
        caller.request(&query, 5_000).await.expect("lease state");
        callers.push(caller);
    }
    let _stalled = server.stall_domain("queue").expect("queue");
    let job = build_queue_enqueue("queue://acme/jobs/reports", &vec![7; ROOM - 4 * 1024]);
    for caller in callers.iter_mut().take(3) {
        caller.send_frame(&job).await.expect("send job");
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    while server.transport_bytes_held() < 3 * job.len() {
        assert!(Instant::now() < deadline, "the jobs never arrived");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let call = build_rpc_request("rpc://acme/jobs/reports/run", "run", &vec![7; 9 * 1024]);
    let start = Counts::now();

    // Act
    let connection_full = refusal_of(&mut callers[0], &call).await;
    let after_connection_full = Counts::since(start);
    let family_full = refusal_of(&mut callers[3], &call).await;
    let after_family_full = Counts::since(start);

    // Assert
    assert_eq!([connection_full, family_full], [protocol::ERR_BUSY; 2]);
    assert_eq!(after_connection_full, Counts::failed(1));
    let expected = Counts {
        rejects: 1,
        ..Counts::failed(2)
    };
    assert_eq!(after_family_full, expected);
}

/// The family stalls while it hands the call to its worker, so ingress answers
/// first and the call still runs.
#[tokio::test]
async fn should_count_one_failure_when_a_stalled_family_answers_late() {
    // Arrange
    let _counters = COUNTERS.lock().await;
    let server = TestServer::start().await.expect("start server");
    let route = "rpc://acme/jobs/reports/run";
    let mut worker = TcpRpcConnector::connect(&server).await.expect("worker");
    worker
        .request(&build_rpc_subscribe(route), 2_000)
        .await
        .expect("subscribe");
    let sessions = server.runtime.list_sessions();
    let session = sessions.first().expect("worker session");
    let address = session_inbox_address(
        RouteFamily::new(session.route_family.try_into().expect("route family")),
        session.session_id.parse().expect("session id"),
    );
    let router = server.runtime.router();
    let inbox = router.resolve_sink(&address).expect("worker inbox");
    let (release, released) = crossbeam_channel::bounded(0);
    router.register(address, Arc::new(StallingInbox { inbox, released }));
    let mut caller = TcpRpcConnector::connect(&server).await.expect("caller");
    let start = Counts::now();

    // Act
    let late = refusal(&mut caller, route).await;
    drop(release);
    let delivery = worker.recv_frame(5_000).await.expect("late delivery");
    let id = parse_rpc_request_delivery(&delivery)
        .expect("call")
        .correlation_id;
    worker
        .send_frame(&build_rpc_response_delivery(id, 0, true, b"done"))
        .await
        .expect("answer call");
    // The worker takes one call at a time: it gets the next one once the broker
    // is done with the first.
    send_call(&mut caller, route).await;
    worker.recv_frame(5_000).await.expect("next delivery");
    let ended = Counts::since(start);

    // Assert
    assert_eq!(late, rpc::ERR_TIMEOUT);
    assert_eq!((ended.successes, ended.failures, ended.timeouts), (0, 1, 1));
}
