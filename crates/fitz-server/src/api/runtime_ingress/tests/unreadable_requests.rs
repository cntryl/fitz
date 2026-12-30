use super::*;
use crate::api::runtime_ingress::unreadable_requests::{
    unreadable_request_answer, SCHEDULE_CREATE_BATCH,
};
use crate::protocol::payload_codec::PayloadEncoder;

const SESSION: u64 = 640;
const METRIC: &str = crate::observability::METRIC_INGRESS_MALFORMED_REQUESTS;

/// Every client message whose permission check needs a route from its payload.
fn messages_with_a_route() -> Vec<u16> {
    (0..=999)
        .filter(|id| {
            RuntimeIngress::domain_dispatch_for_msg_type(MessageType::new(*id))
                .ok()
                .flatten()
                .is_some_and(|spec| {
                    !matches!(
                        spec.policy,
                        AuthorizationPolicy::SessionOwned | AuthorizationPolicy::WildcardScoped(_)
                    )
                })
        })
        .collect()
}

/// A request of type `id` that is valid when `route` is.
fn request(id: u16, route: &str) -> Vec<u8> {
    let mut body = PayloadEncoder::new();
    match id {
        113 | SCHEDULE_CREATE_BATCH => body.put_u32(1),
        302 => body.put_raw(&[7; 16]),
        _ => {}
    }
    body.put_string(route);
    match id {
        100 | 112 | 600 | 610 => body.put_u8(0),
        113 | 500 => body.put_bytes(b"k"),
        302 => {
            body.put_bytes(b"k");
            body.put_u8(0);
        }
        300 => {
            body.put_u32(1);
            body.put_u8(0);
        }
        400 | 402 => {
            body.put_string("owner");
            body.put_u64(1);
        }
        401 => {
            body.put_string("owner");
            body.put_u64(1);
            body.put_u64(1);
        }
        410 => {
            body.put_u8(0);
            body.put_u32(0);
        }
        604 | 613 => {
            body.put_u64(0);
            body.put_u64(1);
            body.put_u8(0);
            if id == 613 {
                body.put_raw(&[7; 16]);
            }
        }
        700 | SCHEDULE_CREATE_BATCH => {
            body.put_string("0 0 * * *");
            body.put_u8(0);
            body.put_bytes(b"x");
        }
        _ => {}
    }
    body.finish()
}

fn accepted_route(domain: DispatchDomain) -> String {
    let operation = if domain == DispatchDomain::Schedule {
        "/run"
    } else {
        ""
    };
    format!("{}://acme/app/users{operation}", domain.as_str())
}

/// Broken and unusual variants of a valid request.
fn variants(id: u16, domain: DispatchDomain) -> Vec<Vec<u8>> {
    let valid = request(id, &accepted_route(domain));
    let mut payloads: Vec<Vec<u8>> = (0..valid.len()).map(|len| valid[..len].to_vec()).collect();
    let mut trailing = valid;
    trailing.push(0);
    payloads.push(trailing);
    let schemes = ["", "/", "://", "other://", "KV://", domain.as_str()];
    let paths = [
        "",
        "acme",
        "acme//users",
        "acme/app/us*ers",
        "acme/**/users",
        "acme/app/users/run/more",
        "acme/app/users/",
    ];
    for scheme in schemes {
        for path in paths {
            payloads.push(request(id, &format!("{scheme}{path}")));
            payloads.push(request(
                id,
                &format!("{}://{scheme}{path}", domain.as_str()),
            ));
        }
    }
    payloads.push(request(
        id,
        &format!("{}://acme/app/{}", domain.as_str(), "x".repeat(5_000)),
    ));
    payloads
}

/// What ingress did with one request.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Outcome {
    Dispatched,
    Answered(u16),
    Closed,
}

/// A refused call is answered with a terminal RESPONSE, whose error envelope
/// follows its fixed fields.
fn error_body(frame: &crate::protocol::frame_context::FrameContext) -> &[u8] {
    if frame.msg_type.as_u16() == 303 {
        &frame.payload[29..]
    } else {
        &frame.payload[..]
    }
}

struct Edge {
    ingress: RuntimeIngress,
    domain: Arc<Mailbox>,
    inbox: Arc<Mailbox>,
}

impl Edge {
    /// An edge whose session may do everything.
    async fn open(auth_required: bool) -> Self {
        let grants = DispatchDomain::ALL.map(|kind| format!("{}://**#*", kind.as_str()));
        Self::with_grants(auth_required, &grants.each_ref().map(String::as_str)).await
    }

    async fn with_grants(auth_required: bool, grants: &[&str]) -> Self {
        let family = RouteFamily::new(1);
        let router = Arc::new(crate::runtime::Router::new());
        let domain = Arc::new(Mailbox::new(8));
        let inbox = Arc::new(Mailbox::new(8));
        for kind in DispatchDomain::ALL {
            router.register_domain_pattern(kind.as_str(), domain.clone());
        }
        router.register(
            RouteAddress::new(family, Route::new(format!("inbox://session/{SESSION}"))),
            inbox.clone(),
        );
        let ingress = if auth_required {
            runtime_ingress_with_jwks_auth()
        } else {
            RuntimeIngress::new(false)
        }
        .with_router(router);
        let session = make_authenticated_session_info(SESSION, TransportKind::Tcp, family, grants);
        ingress.on_open(session).await.expect("open session");
        Self {
            ingress,
            domain,
            inbox,
        }
    }

    async fn receive(&self, id: u16, payload: &[u8]) -> IngressDecision {
        self.ingress
            .on_frame(
                SESSION,
                ChannelId::Pub,
                MessageType::new(id),
                Bytes::copy_from_slice(payload),
                None,
            )
            .await
    }

    /// The code and text that refuse a request.
    async fn refusal(&self, id: u16, payload: &[u8]) -> (u16, String) {
        let decision = self.receive(id, payload).await;
        assert_eq!(decision, IngressDecision::Accept, "message {id}");
        let answer = self.inbox.receiver().try_recv().expect("answer");
        let frame =
            crate::benchkit::live_sink::frame_context_from_envelope(&answer).expect("answer frame");
        crate::protocol::error_codes::decode_error_body(error_body(&frame)).expect("error body")
    }

    async fn send(&self, id: u16, payload: &[u8]) -> Outcome {
        let decision = self.receive(id, payload).await;
        let answer = self.inbox.receiver().try_recv().ok();
        let dispatched = self.domain.receiver().try_recv().is_ok();
        match (decision, answer, dispatched) {
            (IngressDecision::Accept, None, true) => Outcome::Dispatched,
            (IngressDecision::Close(_), None, false) => Outcome::Closed,
            (IngressDecision::Accept, Some(answer), false) => {
                let frame = crate::benchkit::live_sink::frame_context_from_envelope(&answer)
                    .expect("answer frame");
                Outcome::Answered(decode_domain_error_code(error_body(&frame)))
            }
            other => panic!("message {id}: {other:?}"),
        }
    }
}

#[test]
fn should_have_an_answer_for_every_message_whose_route_ingress_reads() {
    // Arrange
    let messages = messages_with_a_route();

    // Act
    let unanswered: Vec<u16> = messages
        .iter()
        .copied()
        .filter(|id| unreadable_request_answer(auth_spec(*id).domain, *id, &[]).is_none())
        .collect();

    // Assert
    assert!(messages.contains(&302), "found {messages:?}");
    assert_eq!(unanswered, Vec::<u16>::new());
}

#[tokio::test]
async fn should_never_dispatch_a_request_whose_route_cannot_be_read() {
    // Arrange
    let mut refused = 0;

    for auth_required in [false, true] {
        let edge = Edge::open(auth_required).await;
        for id in messages_with_a_route() {
            let spec = auth_spec(id);
            let valid = request(id, &accepted_route(spec.domain));
            assert_eq!(edge.send(id, &valid).await, Outcome::Dispatched, "{id}");
            for payload in variants(id, spec.domain) {
                let readable = RuntimeIngress::resolve_authorization_targets(
                    spec.domain,
                    MessageType::new(id),
                    &payload,
                    spec.policy,
                )
                .is_ok();

                // Act
                let outcome = edge.send(id, &payload).await;

                // Assert
                assert!(
                    readable || outcome != Outcome::Dispatched,
                    "auth={auth_required} message {id}: dispatched {payload:?}"
                );
                refused += usize::from(!readable);
            }
        }
    }
    assert!(refused > 1_000, "only {refused} requests were refused");
}

#[tokio::test]
async fn should_close_only_where_the_contract_documents_it() {
    // Arrange
    let mut closing = Vec::new();

    // Act
    for auth_required in [false, true] {
        let edge = Edge::open(auth_required).await;
        for id in messages_with_a_route() {
            let domain = auth_spec(id).domain;
            let whole = request(id, &accepted_route(domain));
            // A call without its request id cannot be answered at all.
            let shortest = if id == 302 { 16 } else { 0 };
            for (fault, payload) in [
                ("payload", whole[..shortest].to_vec()),
                ("route", request(id, "other://acme/app/users")),
            ] {
                if edge.send(id, &payload).await == Outcome::Closed {
                    closing.push((auth_required, id, fault));
                }
            }
        }
    }

    // Assert
    assert_eq!(
        closing,
        [
            (false, 100, "payload"),
            (false, 100, "route"),
            (true, 100, "payload"),
            (true, 100, "route"),
            (true, 500, "payload"),
        ]
    );
}

/// The domain and ingress refuse the same faults, so a client must not be able
/// to tell from the text which of them did.
#[tokio::test]
async fn should_refuse_a_request_in_the_words_of_its_domain() {
    // Arrange
    let edge = Edge::open(false).await;
    let cut = |id, route| {
        let mut payload = request(id, route);
        payload.pop();
        payload
    };
    let cases = [
        (
            request(109, "kv://acme/app/us*ers"),
            (
                109,
                1003,
                "Invalid subscription pattern: wildcards must occupy a complete segment",
            ),
        ),
        (
            request(110, "queue://acme/app/users"),
            (
                110,
                1003,
                "Invalid subscription pattern: subscription pattern scheme must be kv",
            ),
        ),
        (
            request(207, "acme/app/us*ers"),
            (207, 4003, "subscription pattern must use queue://"),
        ),
        (
            cut(207, "queue://acme/app/users"),
            (207, 4003, "Route string overflow"),
        ),
        (
            request(300, "rpc://acme/serv*ces/api"),
            (300, 6003, "Invalid RPC registration pattern"),
        ),
        (
            cut(300, "rpc://acme/app/users"),
            (300, 6008, "RPC message parse failed"),
        ),
        (
            request(302, "kv://acme/app/users"),
            (302, 6002, "Invalid RPC call route"),
        ),
        (
            cut(302, "rpc://acme/app/users"),
            (302, 6008, "RPC request parse failed"),
        ),
        (
            request(407, "kv://acme/app/users"),
            (407, 5003, "lease route must start with lease://"),
        ),
        (
            request(501, "kv://acme/app/users"),
            (501, 3003, "subscription pattern scheme must be notice"),
        ),
        (
            request(607, "stream://acme/app/us*ers"),
            (607, 2003, "wildcards must occupy a complete segment"),
        ),
        (
            request(703, ""),
            (703, 7003, "subscription pattern must use schedule://"),
        ),
    ];

    for (payload, (id, code, text)) in cases {
        // Act
        let refusal = edge.refusal(id, &payload).await;

        // Assert
        assert_eq!(refusal, (code, text.to_string()), "message {id}");
    }
}

/// Refusing a pattern the domain accepts would take a documented selector away
/// from every client, so both must know the same patterns.
#[test]
fn should_read_exactly_the_patterns_their_domain_accepts() {
    // Arrange
    let paths = [
        "acme/app/users",
        "acme/app/*",
        "acme/*/users",
        "*/app/users",
        "*/*/*",
        "acme/**",
        "**/users",
        "acme/**/users",
        "**/app/**",
        "acme/app/users/**",
        "acme/**/app/users",
        "**",
        "acme/app/*/run",
        "acme",
        "acme/app/us*ers",
        "acme/**/**",
        "a/**/b/c/d/e",
    ];
    let mut different = Vec::new();

    // Act
    for id in messages_with_a_route() {
        let spec = auth_spec(id);
        // Stream narrows the shared grammar, which its codec already applies.
        if spec.domain == DispatchDomain::Stream
            || !is_pattern_authorization_target(spec.domain, id, "*")
            || id == 112
        {
            continue;
        }
        let descriptor = spec.domain.descriptor();
        for route in paths.map(|path| format!("{}://{path}", spec.domain.as_str())) {
            if !is_pattern_authorization_target(spec.domain, id, &route) {
                continue;
            }
            let accepted = descriptor.compile_registration_pattern(&route).is_ok();
            let read = RuntimeIngress::resolve_authorization_targets(
                spec.domain,
                MessageType::new(id),
                &request(id, &route),
                spec.policy,
            )
            .map(|(targets, _)| targets.span_target().0.to_string());
            if read.clone().ok() != accepted.then(|| route.clone()) {
                different.push((id, route, accepted, read));
            }
        }
    }

    // Assert
    assert_eq!(different, vec![], "(message, pattern, accepted, read)");
}

#[tokio::test]
async fn should_authorize_a_queue_pattern_by_everything_it_matches() {
    // Arrange
    let edge = Edge::with_grants(true, &["queue://acme/*/jobs#*"]).await;
    let covered = "queue://acme/*/jobs";
    // Matches the queue `acme/jobs/secret`, which the grant does not name.
    let uncovered = "queue://acme/**/jobs/secret";
    let mut outcomes = Vec::new();

    // Act
    for id in [202, 207, 208] {
        for route in [covered, uncovered] {
            outcomes.push(edge.send(id, &request(id, route)).await);
        }
    }

    // Assert
    let refused = Outcome::Answered(crate::protocol::error_codes::queue::ERR_UNAUTHORIZED);
    for pair in outcomes.chunks(2) {
        assert_eq!(pair, [Outcome::Dispatched, refused.clone()]);
    }
}

/// A client without a grant learns nothing from this: the answer depends on its
/// own request only.
#[tokio::test]
async fn should_refuse_an_empty_route_as_such_when_authentication_is_required() {
    // Arrange
    let edge = Edge::with_grants(true, &["kv://acme/**#*"]).await;
    let mut codes = Vec::new();

    // Act
    for id in [302, 500, 700, 701, SCHEDULE_CREATE_BATCH] {
        let (empty, _) = edge.refusal(id, &request(id, "")).await;
        let route = accepted_route(auth_spec(id).domain);
        let (denied, _) = edge.refusal(id, &request(id, &route)).await;
        codes.push((id, empty, denied));
    }

    // Assert
    assert_eq!(
        codes,
        [
            (302, 6002, 6001),
            (500, 3002, 3001),
            (700, 7053, 7001),
            (701, 7053, 7001),
            (SCHEDULE_CREATE_BATCH, 7053, 7001),
        ]
    );
}

#[tokio::test]
async fn should_count_malformed_requests_without_logging_a_warning_for_each() {
    // Arrange
    let log = tempfile::NamedTempFile::new().expect("log file");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(Arc::new(log.reopen().expect("log writer")))
        .finish();
    let edge = Edge::open(false).await;
    let malformed = || crate::observability::metrics().counter_get(METRIC);
    let before = malformed();

    // Act
    let logging = tracing::subscriber::set_default(subscriber);
    for _ in 0..3 {
        edge.refusal(501, &request(501, "kv://acme/app/users"))
            .await;
    }
    drop(logging);

    // Assert
    assert!(malformed() >= before + 3);
    let logged = std::fs::read_to_string(log.path()).expect("read log");
    assert_eq!(logged, "");
}
