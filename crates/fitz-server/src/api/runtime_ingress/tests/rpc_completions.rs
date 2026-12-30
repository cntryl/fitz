//! Where RPC calls and their results pass between a session and the domain.
//!
//! Frames that report finished work have no reply, so ingress must never refuse
//! them the way it refuses a request.

use super::*;
use crate::api::runtime_ingress::admission::{FrameRole, COMPLETION_WAIT};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;

const FAMILY: u32 = 1;
const CALLER: u64 = 71;
const WORKER: u64 = 72;

/// A final RESPONSE and a cleanup acknowledgement for `call`.
fn completions(call: uuid::Uuid) -> [(u16, Bytes); 2] {
    let response = crate::benchkit::build_rpc_response_frame(call, b"done");
    let mut acknowledgement = vec![3];
    acknowledgement.extend_from_slice(call.as_bytes());
    [
        crate::benchkit::extract_single_tlv_field(&response),
        (304, Bytes::from(acknowledgement)),
    ]
}

struct RpcEdge {
    ingress: RuntimeIngress,
    caller: Arc<Mailbox>,
    worker: Arc<Mailbox>,
}

impl RpcEdge {
    async fn open(domain: Arc<dyn MailboxSink>, router: Arc<crate::runtime::Router>) -> Self {
        router.register_domain_pattern("rpc", domain);
        register_fallback_cleanup_domains(&router, DispatchDomain::Rpc);
        let family = RouteFamily::new(FAMILY);
        let [caller, worker] = [CALLER, WORKER].map(|session| {
            let inbox = Arc::new(Mailbox::new(8));
            router.register(
                crate::runtime::routing::session_inbox_address(family, session),
                inbox.clone(),
            );
            inbox
        });
        let ingress = RuntimeIngress::new(false).with_router(router);
        for session_id in [CALLER, WORKER] {
            let mut session = make_session_info(session_id, TransportKind::Tcp);
            session.route_family = family;
            ingress.on_open(session).await.expect("open session");
        }
        let edge = Self {
            ingress,
            caller,
            worker,
        };
        for (session, inbox) in [(CALLER, &edge.caller), (WORKER, &edge.worker)] {
            let connect = edge.ingress.on_frame(
                session,
                ChannelId::Control,
                MessageType::CONNECT,
                connect_payload(""),
                None,
            );
            assert_eq!(connect.await, IngressDecision::Accept);
            inbox.receiver().try_recv().expect("HELLO");
        }
        edge
    }

    /// An edge whose RPC domain is `domain`.
    async fn with(domain: Arc<dyn MailboxSink>) -> Self {
        Self::open(domain, Arc::new(crate::runtime::Router::new())).await
    }

    async fn send(&self, session: u64, (message, payload): (u16, Bytes)) -> IngressDecision {
        self.ingress
            .on_frame(
                session,
                ChannelId::Rpc,
                MessageType::new(message),
                payload,
                None,
            )
            .await
    }

    /// Leave no RPC request of the family a place to run or to wait.
    fn occupy(&self) -> [OwnedSemaphorePermit; 2] {
        let rpc = self
            .ingress
            .dispatcher
            .admissions
            .of(DispatchDomain::Rpc)
            .expect("RPC handoffs")
            .family(RouteFamily::new(FAMILY));
        [&rpc.completions, &rpc.waiting].map(|places| {
            let all = u32::try_from(places.available_permits()).unwrap();
            places.clone().try_acquire_many_owned(all).expect("places")
        })
    }
}

#[test]
fn should_treat_only_worker_results_as_completions() {
    // Arrange
    let call = uuid::Uuid::from_bytes([7; 16]);
    let [response, acknowledgement] = completions(call);
    let mut cancel = vec![1];
    cancel.extend_from_slice(call.as_bytes());
    cancel.push(1);
    let frames = [
        response,
        acknowledgement,
        (304, Bytes::from(cancel)),
        (304, Bytes::from_static(&[3])),
        (302, Bytes::new()),
    ];

    // Act
    let roles =
        frames.map(|(message, payload)| FrameRole::of(DispatchDomain::Rpc, message, &payload));

    // Assert
    let [done, starts] = [FrameRole::Completion, FrameRole::Request];
    assert_eq!(roles, [done, done, starts, starts, starts]);
}

#[tokio::test(start_paused = true)]
async fn should_hold_completions_until_a_place_is_free() {
    for completion in completions(uuid::Uuid::from_bytes([7; 16])) {
        // Arrange
        let domain = Arc::new(TransientSink::new(0, DeliveryError::ActorStopped));
        let edge = RpcEdge::with(domain.clone()).await;
        let places = edge.occupy();
        let mut sent = std::pin::pin!(edge.send(WORKER, completion));

        // Act
        let almost_all = COMPLETION_WAIT.mul_f32(0.9);
        let while_full = tokio::time::timeout(almost_all, &mut sent).await.ok();
        drop(places);
        let decision = match &while_full {
            Some(decision) => decision.clone(),
            None => sent.await,
        };

        // Assert
        assert_eq!((while_full, decision), (None, IngressDecision::Accept));
        assert_eq!(domain.accepted.load(Ordering::SeqCst), 1);
        assert!(edge.worker.receiver().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn should_keep_offering_completions_while_the_domain_mailbox_is_full() {
    for completion in completions(uuid::Uuid::from_bytes([7; 16])) {
        // Arrange
        let full = DeliveryError::MailboxFull {
            capacity: 1,
            current_len: 1,
        };
        let domain = Arc::new(TransientSink::new(500, full));
        let edge = RpcEdge::with(domain.clone()).await;

        // Act
        let decision = edge.send(WORKER, completion).await;

        // Assert
        assert_eq!(decision, IngressDecision::Accept);
        assert_eq!(domain.accepted.load(Ordering::SeqCst), 1);
        assert!(edge.worker.receiver().is_empty());
    }
}

#[tokio::test]
async fn should_not_answer_a_completion_the_domain_did_not_confirm() {
    for failure in [DeliveryError::Timeout, DeliveryError::ActorStopped] {
        for completion in completions(uuid::Uuid::from_bytes([7; 16])) {
            // Arrange
            let domain = Arc::new(TransientSink::new(1, failure.clone()));
            let edge = RpcEdge::with(domain.clone()).await;

            // Act
            let decision = edge.send(WORKER, completion).await;

            // Assert
            assert_eq!(decision, IngressDecision::Accept);
            assert_eq!(domain.failures.load(Ordering::SeqCst), 0);
            assert!(edge.worker.receiver().is_empty(), "{failure:?}");
        }
    }
}

#[tokio::test]
async fn should_answer_the_caller_when_a_response_cannot_be_accepted() {
    // Arrange
    let router = Arc::new(crate::runtime::Router::new());
    let domain = Arc::new(RpcDomain::new_with_families(
        router.clone(),
        AdminReadModel::new().rpc.clone(),
        &[RouteFamily::new(FAMILY)],
    ));
    let edge = RpcEdge::open(domain.clone(), router).await;
    let route = "rpc://acme/system/resource";
    let subscribe = crate::benchkit::build_rpc_subscribe(route);
    let subscribe = crate::benchkit::extract_single_tlv_field(&subscribe);
    let call = crate::benchkit::build_rpc_request(route, b"ping");
    let call = crate::benchkit::extract_single_tlv_field(&call);
    let id = crate::protocol::rpc_codec::extract_request_correlation_id(&call.1).unwrap();
    assert_eq!(edge.send(WORKER, subscribe).await, IngressDecision::Accept);
    assert_eq!(edge.send(CALLER, call).await, IngressDecision::Accept);
    assert_eq!(domain.pending_request_count(), 1);
    // The actor uses a real worker. Advance virtual time only for the admission wait.
    tokio::time::pause();
    let _places = edge.occupy();
    let [response, _] = completions(id);
    let started = Instant::now();

    // Act
    let decision = edge.send(WORKER, response).await;
    let waited = started.elapsed();
    tokio::time::resume();
    edge.ingress
        .on_close(WORKER, CloseReason::ServerClose("refused".to_string()))
        .await;

    // Assert
    assert!(matches!(decision, IngressDecision::Close(_)));
    assert!(waited >= COMPLETION_WAIT && waited < COMPLETION_WAIT + REQUEST_RETRY_MARGIN);
    let answer = receive_frame(&edge.caller, "terminal answer");
    let answer = parse_rpc_response_frame(&answer);
    let (code, _) = crate::protocol::rpc_codec::decode_error_body(&answer.body).unwrap();
    assert_eq!((answer.correlation_id, answer.stream_end), (id, true));
    assert_eq!(
        code,
        crate::protocol::error_codes::rpc::ERR_WORKER_NOT_FOUND
    );
}

/// The domain and the worker's session disagree about the message limit here, so
/// the call passes the domain's check and only the session finds it too large.
#[tokio::test]
async fn should_keep_the_worker_session_open_when_a_delivery_cannot_be_encoded() {
    // Arrange
    const SESSION_LIMIT: usize = 256;
    let router = Arc::new(crate::runtime::Router::new());
    let family = RouteFamily::new(FAMILY);
    let domain = Arc::new(RpcDomain::new_with_families(
        router.clone(),
        AdminReadModel::new().rpc.clone(),
        &[family],
    ));
    let edge = RpcEdge::open(domain.clone(), router.clone()).await;
    let (outbound, mut delivered) = tokio::sync::mpsc::channel(8);
    let (worker, close) = crate::api::outbound::SessionOutboundSink::with_close_signal(outbound);
    router.register(
        crate::runtime::routing::session_inbox_address(family, WORKER),
        Arc::new(worker.with_max_message_bytes(SESSION_LIMIT)),
    );
    let route = "rpc://acme/system/resource";
    let subscribe = crate::benchkit::build_rpc_subscribe(route);
    let subscribe = crate::benchkit::extract_single_tlv_field(&subscribe);
    assert_eq!(edge.send(WORKER, subscribe).await, IngressDecision::Accept);
    delivered.recv().await.expect("subscribe answer");
    let call = crate::benchkit::build_rpc_request(route, &[7; SESSION_LIMIT]);
    let call = crate::benchkit::extract_single_tlv_field(&call);

    // Act
    let decision = edge.send(CALLER, call).await;

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    let answer = parse_rpc_response_frame(&receive_frame(&edge.caller, "terminal answer"));
    let (code, _) = crate::protocol::rpc_codec::decode_error_body(&answer.body).unwrap();
    assert_eq!(code, crate::protocol::error_codes::rpc::ERR_BAD_REQUEST);
    assert_eq!(*close.borrow(), None, "the worker's session stays open");
    assert_eq!(
        (domain.worker_count(), domain.pending_request_count()),
        (1, 0)
    );
}

const REQUEST_RETRY_MARGIN: Duration = Duration::from_millis(100);

/// Fails the first `failures` deliveries with `error`, then accepts.
struct TransientSink {
    failures: AtomicUsize,
    error: DeliveryError,
    accepted: AtomicUsize,
}

impl TransientSink {
    fn new(failures: usize, error: DeliveryError) -> Self {
        Self {
            failures: AtomicUsize::new(failures),
            error,
            accepted: AtomicUsize::new(0),
        }
    }
}

impl MailboxSink for TransientSink {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        let failing = |left: usize| left.checked_sub(1);
        if self
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, failing)
            .is_ok()
        {
            return Err(self.error.clone());
        }
        self.accepted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

#[tokio::test]
async fn should_keep_forwarding_space_with_a_response_after_ingress_returns() {
    // Arrange
    use crate::api::buffer_budget::{BrokerBudget, BufferBudget, TransportLimits};
    let domain = Arc::new(Mailbox::new(8));
    let edge = RpcEdge::with(domain.clone()).await;
    let broker = Arc::new(BrokerBudget::new(TransportLimits::new(
        64 * 1024,
        512 * 1024,
    )));
    let worker = BufferBudget::new(broker.clone());
    worker.join_family(FAMILY);
    let frame = crate::benchkit::build_rpc_response_frame(uuid::Uuid::new_v4(), &[7; 16 * 1024]);
    let size = frame.len();
    let incoming = worker.incoming(frame.into()).unwrap();

    // Act
    let decision = incoming
        .dispatch(|bytes| async move {
            let payload = bytes.slice(crate::protocol::wire2::header::HEADER_LEN..);
            edge.send(WORKER, (303, payload)).await
        })
        .await;
    let queued = domain.receiver().try_recv().expect("queued result");
    let held = broker.held();
    drop(queued);

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert_eq!(held, 2 * size);
    assert_eq!(broker.held(), 0);
}
