use super::*;

#[test]
fn should_authorize_lease_wildcard_selectors_as_pattern_coverage() {
    // Arrange
    let short_selector = encode_lease_subscribe("lease://**");
    let realm_selector = encode_lease_subscribe("lease://acme/**");
    let collapsing_selector = encode_lease_subscribe("lease://acme/**/db-migration/extra");

    // Act
    let short = RuntimeIngress::resolve_authorization_targets(
        DispatchDomain::Lease,
        MessageType::new(407),
        short_selector.as_ref(),
        auth_spec(407).policy,
    )
    .expect("resolve lease://** auth");
    let realm = RuntimeIngress::resolve_authorization_targets(
        DispatchDomain::Lease,
        MessageType::new(407),
        realm_selector.as_ref(),
        auth_spec(407).policy,
    )
    .expect("resolve lease://acme/** auth");
    let collapsing_route =
        extract_auth_route_for_domain(DispatchDomain::Lease, 407, collapsing_selector.as_ref())
            .expect("extract collapsing lease selector route")
            .expect("collapsing lease selector route");

    // Assert
    assert!(matches!(short.0, AuthorizationTargets::Registration(_)));
    assert!(matches!(realm.0, AuthorizationTargets::Registration(_)));
    assert_eq!(collapsing_route, "lease://acme/**/db-migration/extra");
}

#[test]
fn should_reject_malformed_lease_selector_at_authorization() {
    // Arrange
    let malformed = encode_lease_subscribe("lease://acme/lock*/db");

    // Act
    let result = RuntimeIngress::resolve_authorization_targets(
        DispatchDomain::Lease,
        MessageType::new(407),
        malformed.as_ref(),
        auth_spec(407).policy,
    );

    // Assert
    assert!(result.is_err(), "partial wildcard segment must be rejected");
}

async fn malformed_authenticated_lease_observation(msg_type: u16) -> (IngressDecision, u16) {
    let family = RouteFamily::new(1);
    let session_id = 600 + u64::from(msg_type);
    let router = Arc::new(crate::runtime::Router::new());
    let lease_sink = Arc::new(crate::domains::lease::LeaseDomain::new(
        router.clone(),
        fitz_lease::control::admin::AdminReadModel::new(),
    ));
    let inbox_mailbox = Arc::new(Mailbox::new(8));
    router.register_domain_pattern("lease", lease_sink);
    router.register(
        RouteAddress::new(family, Route::new(format!("inbox://session/{session_id}"))),
        inbox_mailbox.clone(),
    );
    let ingress = runtime_ingress_with_jwks_auth().with_router(router);
    let session =
        make_authenticated_session_info(session_id, TransportKind::Tcp, family, &["lease://**#*"]);
    ingress.on_open(session).await.unwrap();
    let malformed = "lease://acme/lock*/db";
    let payload = if msg_type == 410 {
        let mut encoder = PayloadEncoder::new();
        encoder.put_string(malformed);
        encoder.put_u8(0);
        encoder.put_u32(0);
        Bytes::from(encoder.finish())
    } else {
        encode_lease_subscribe(malformed)
    };
    let decision = ingress
        .on_frame(
            session_id,
            ChannelId::Lease,
            MessageType::new(msg_type),
            payload,
            None,
        )
        .await;
    let response = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Ok(envelope) = inbox_mailbox.receiver().try_recv() {
                break crate::benchkit::live_sink::frame_context_from_envelope(&envelope)
                    .expect("Lease response frame");
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("typed Lease selector error");
    (
        decision,
        decode_domain_error_code(response.payload.as_ref()),
    )
}

async fn malformed_authenticated_lease_operation(
    msg_type: u16,
    payload: Bytes,
) -> (IngressDecision, u16) {
    let family = RouteFamily::new(1);
    let session_id = 700 + u64::from(msg_type);
    let router = Arc::new(crate::runtime::Router::new());
    let lease_sink = Arc::new(crate::domains::lease::LeaseDomain::new(
        router.clone(),
        fitz_lease::control::admin::AdminReadModel::new(),
    ));
    let inbox_mailbox = Arc::new(Mailbox::new(8));
    router.register_domain_pattern("lease", lease_sink);
    router.register(
        RouteAddress::new(family, Route::new(format!("inbox://session/{session_id}"))),
        inbox_mailbox.clone(),
    );
    let ingress = runtime_ingress_with_jwks_auth().with_router(router);
    let session =
        make_authenticated_session_info(session_id, TransportKind::Tcp, family, &["lease://**#*"]);
    ingress.on_open(session).await.unwrap();

    let decision = ingress
        .on_frame(
            session_id,
            ChannelId::Lease,
            MessageType::new(msg_type),
            payload,
            None,
        )
        .await;
    let response = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if !inbox_mailbox.receiver().is_empty() {
                break receive_frame(&inbox_mailbox, "typed malformed Lease operation response");
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("typed malformed Lease operation response");
    (
        decision,
        decode_domain_error_code(response.payload.as_ref()),
    )
}

#[tokio::test]
async fn should_return_typed_error_for_authenticated_malformed_lease_operations() {
    // Arrange
    let malformed = "lease://acme/locks/resource/extra";
    let mut renew = PayloadEncoder::new();
    renew.put_string(malformed);
    renew.put_string("owner");
    renew.put_u64(1);
    renew.put_u64(30);
    let mut release = PayloadEncoder::new();
    release.put_string(malformed);
    release.put_string("owner");
    release.put_u64(1);
    let mut query = PayloadEncoder::new();
    query.put_string(malformed);
    let requests = [
        (400, encode_lease_acquire(malformed, "owner", 30)),
        (401, Bytes::from(renew.finish())),
        (402, Bytes::from(release.finish())),
        (403, Bytes::from(query.finish())),
    ];

    for (msg_type, payload) in requests {
        // Act
        let (decision, code) = malformed_authenticated_lease_operation(msg_type, payload).await;

        // Assert
        assert_eq!(decision, IngressDecision::Accept);
        assert_eq!(
            code,
            crate::protocol::error_codes::lease::ERR_BAD_REQUEST,
            "message type {msg_type}"
        );
    }
}

#[tokio::test]
async fn should_return_typed_error_for_authenticated_malformed_lease_subscribe() {
    // Arrange
    let expected = crate::protocol::error_codes::lease::ERR_INVALID_PATTERN;

    // Act
    let (decision, code) = malformed_authenticated_lease_observation(407).await;

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert_eq!(code, expected);
}

#[tokio::test]
async fn should_return_typed_error_for_authenticated_malformed_lease_unsubscribe() {
    // Arrange
    let expected = crate::protocol::error_codes::lease::ERR_INVALID_PATTERN;

    // Act
    let (decision, code) = malformed_authenticated_lease_observation(408).await;

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert_eq!(code, expected);
}

#[tokio::test]
async fn should_return_typed_error_for_authenticated_malformed_lease_list() {
    // Arrange
    let expected = crate::protocol::error_codes::lease::ERR_INVALID_PATTERN;

    // Act
    let (decision, code) = malformed_authenticated_lease_observation(410).await;

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert_eq!(code, expected);
}

#[test]
fn should_reject_lease_exact_route_with_extra_segment_before_authorization() {
    // Arrange
    let over_long = encode_lease_subscribe("lease://acme/locks/db/extra");

    // Act
    let route = extract_auth_route_for_domain(DispatchDomain::Lease, 403, over_long.as_ref());

    // Assert
    assert!(
        route.is_err(),
        "over-long exact lease route must be rejected, not truncated"
    );
}

#[tokio::test]
async fn should_authorize_lease_double_star_alias_against_equivalent_literal_star_grant_at_ingress()
{
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 614;
    let router = Arc::new(crate::runtime::Router::new());
    let domain_mailbox = Arc::new(Mailbox::new(8));
    let inbox_mailbox = Arc::new(Mailbox::new(8));
    router.register_domain_pattern("lease", domain_mailbox.clone());
    router.register(
        RouteAddress::new(family, Route::new("inbox://session/614")),
        inbox_mailbox,
    );
    let ingress = runtime_ingress_with_jwks_auth().with_router(router);
    let session = make_authenticated_session_info(
        session_id,
        TransportKind::Tcp,
        family,
        &["lease://*/*/*#read"],
    );
    ingress.on_open(session).await.unwrap();
    let subscribe_payload = encode_lease_subscribe("lease://**");

    // Act
    let decision = ingress
        .on_frame(
            session_id,
            ChannelId::Lease,
            MessageType::new(407),
            subscribe_payload,
            None,
        )
        .await;

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert!(
        domain_mailbox.receiver().try_recv().is_ok(),
        "expected the wildcard SUBSCRIBE to reach the Lease domain sink, not be denied"
    );
}

#[tokio::test]
async fn should_still_deny_lease_double_star_alias_outside_a_narrower_grant_at_ingress() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 615;
    let router = Arc::new(crate::runtime::Router::new());
    let domain_mailbox = Arc::new(Mailbox::new(8));
    let inbox_mailbox = Arc::new(Mailbox::new(8));
    router.register_domain_pattern("lease", domain_mailbox.clone());
    router.register(
        RouteAddress::new(family, Route::new("inbox://session/615")),
        inbox_mailbox.clone(),
    );
    let ingress = runtime_ingress_with_jwks_auth().with_router(router);
    let session = make_authenticated_session_info(
        session_id,
        TransportKind::Tcp,
        family,
        &["lease://acme/*/*#read"],
    );
    ingress.on_open(session).await.unwrap();
    let subscribe_payload = encode_lease_subscribe("lease://**");

    // Act
    let decision = ingress
        .on_frame(
            session_id,
            ChannelId::Lease,
            MessageType::new(407),
            subscribe_payload,
            None,
        )
        .await;
    let denied_frame = receive_frame(&inbox_mailbox, "lease unauthorized response");

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert_eq!(
        decode_domain_error_code(denied_frame.payload.as_ref()),
        crate::protocol::error_codes::lease::ERR_UNAUTHORIZED
    );
    assert!(domain_mailbox.receiver().try_recv().is_err());
}

fn encode_lease_list(selector: &str, cursor: Option<(u64, u32)>) -> Bytes {
    let mut encoder = PayloadEncoder::new();
    encoder.put_string(selector);
    encoder.put_u8(u8::from(cursor.is_some()));
    if let Some((snapshot_id, offset)) = cursor {
        encoder.put_u64(snapshot_id);
        encoder.put_u32(offset);
    }
    encoder.put_u32(0);
    Bytes::from(encoder.finish())
}

/// One request of every Lease message type, valid except for `route`, with the
/// code a refused route is answered with.
fn lease_requests_for(route: &str) -> Vec<(u16, Bytes, u16)> {
    use crate::protocol::error_codes::lease::{ERR_BAD_REQUEST, ERR_INVALID_PATTERN};

    let owned = |fields: &[u64]| {
        let mut encoder = PayloadEncoder::new();
        encoder.put_string(route);
        encoder.put_string("owner");
        for field in fields {
            encoder.put_u64(*field);
        }
        Bytes::from(encoder.finish())
    };
    let route_only = encode_lease_subscribe(route);
    vec![
        (400, owned(&[30]), ERR_BAD_REQUEST),
        (401, owned(&[1, 30]), ERR_BAD_REQUEST),
        (402, owned(&[1]), ERR_BAD_REQUEST),
        (403, route_only.clone(), ERR_BAD_REQUEST),
        (407, route_only.clone(), ERR_INVALID_PATTERN),
        (408, route_only, ERR_INVALID_PATTERN),
        (410, encode_lease_list(route, None), ERR_INVALID_PATTERN),
        (
            410,
            encode_lease_list(route, Some((1, 1))),
            ERR_INVALID_PATTERN,
        ),
    ]
}

#[tokio::test]
async fn should_answer_refused_lease_routes_without_dispatching_them() {
    // Arrange
    let family = RouteFamily::new(1);
    let router = Arc::new(crate::runtime::Router::new());
    let domain_mailbox = Arc::new(Mailbox::new(8));
    let inbox = Arc::new(Mailbox::new(8));
    router.register_domain_pattern("lease", domain_mailbox.clone());
    router.register(
        RouteAddress::new(family, Route::new("inbox://session/616")),
        inbox.clone(),
    );
    let ingress = runtime_ingress_with_jwks_auth().with_router(router);
    let session =
        make_authenticated_session_info(616, TransportKind::Tcp, family, &["lease://mine/**#*"]);
    ingress.on_open(session).await.unwrap();
    let prefixes = ["", "/", "kv://", "LEASE://", "Lease://", "lease:///"];
    let mut refused: Vec<String> = ["mine", "other"]
        .iter()
        .flat_map(|realm| prefixes.map(|prefix| format!("{prefix}{realm}/locks/a")))
        .collect();
    refused.push(format!("lease://mine/locks/{}", "a".repeat(4_096)));
    refused.push("lease://other/locks/a*".to_string());
    let correlation = std::num::NonZeroU64::new(42);

    for route in &refused {
        for (msg_type, payload, expected) in lease_requests_for(route) {
            // Act
            let decision = ingress
                .on_frame(
                    616,
                    ChannelId::Lease,
                    MessageType::new(msg_type),
                    payload,
                    correlation,
                )
                .await;
            let reply = inbox.receiver().try_recv().ok().and_then(|envelope| {
                crate::benchkit::live_sink::frame_context_from_envelope(&envelope)
            });

            // Assert
            assert_eq!(decision, IngressDecision::Accept, "{msg_type} {route:.40}");
            assert!(
                domain_mailbox.receiver().try_recv().is_err(),
                "{msg_type} {route:.40} reached the Lease domain"
            );
            let reply = reply.unwrap_or_else(|| panic!("no reply to {msg_type} {route:.40}"));
            assert_eq!(reply.msg_type.as_u16(), msg_type);
            assert_eq!(reply.correlation, correlation, "{msg_type} {route:.40}");
            assert_eq!(
                decode_domain_error_code(reply.payload.as_ref()),
                expected,
                "{msg_type} {route:.40}"
            );
        }
    }
}

/// Sends one request to a real Lease domain from a session that may only use
/// realm `mine`, while another session holds `lease://other/locks/a`. Returns
/// the reply body and how many leases are held afterwards.
async fn lease_request_outside_the_grant(msg_type: u16, payload: Bytes) -> (Vec<u8>, usize) {
    let family = RouteFamily::new(1);
    let router = Arc::new(crate::runtime::Router::new());
    let lease_sink = Arc::new(crate::domains::lease::LeaseDomain::new(
        router.clone(),
        fitz_lease::control::admin::AdminReadModel::new(),
    ));
    router.register_domain_pattern("lease", lease_sink.clone());
    let ingress = runtime_ingress_with_jwks_auth().with_router(router.clone());
    let mut inboxes = Vec::new();
    for (session_id, permission) in [(801, "lease://other/**#*"), (802, "lease://mine/**#*")] {
        let inbox = Arc::new(Mailbox::new(8));
        router.register(
            RouteAddress::new(family, Route::new(format!("inbox://session/{session_id}"))),
            inbox.clone(),
        );
        let session =
            make_authenticated_session_info(session_id, TransportKind::Tcp, family, &[permission]);
        ingress.on_open(session).await.unwrap();
        inboxes.push(inbox);
    }
    let held = encode_lease_acquire("lease://other/locks/a", "current-holder", 30);
    let mut replies = Vec::new();
    for (session_id, inbox, msg_type, payload) in [
        (801, &inboxes[0], 400, held),
        (802, &inboxes[1], msg_type, payload),
    ] {
        let msg_type = MessageType::new(msg_type);
        let decision = ingress
            .on_frame(session_id, ChannelId::Lease, msg_type, payload, None)
            .await;
        assert_eq!(decision, IngressDecision::Accept);
        replies.push(receive_frame(inbox, "lease reply").payload.to_vec());
    }
    (replies.remove(1), lease_sink.lease_count())
}

#[tokio::test]
async fn should_not_grant_a_lease_when_the_route_names_another_scheme() {
    // Arrange
    let request = encode_lease_acquire("kv://other/locks/b", "owner", 30);

    // Act
    let (reply, held) = lease_request_outside_the_grant(400, request).await;

    // Assert
    assert_eq!((reply[0], held), (1, 1), "status, leases held");
}

#[tokio::test]
async fn should_not_grant_a_lease_when_the_route_is_over_the_length_limit() {
    // Arrange
    let route = format!("lease://other/locks/{}", "b".repeat(5_000));
    let request = encode_lease_acquire(&route, "owner", 30);

    // Act
    let (reply, held) = lease_request_outside_the_grant(400, request).await;

    // Assert
    assert_eq!((reply[0], held), (1, 1), "status, leases held");
}

#[tokio::test]
async fn should_not_report_a_holder_when_the_route_names_another_scheme() {
    // Arrange
    let route = "kv://other/locks/a";
    let requests = [
        (403, encode_lease_subscribe(route)),
        (410, encode_lease_list(route, None)),
    ];

    // Act
    let mut reported = Vec::new();
    for (msg_type, payload) in requests {
        let (reply, _) = lease_request_outside_the_grant(msg_type, payload).await;
        if String::from_utf8_lossy(&reply).contains("current-holder") {
            reported.push(msg_type);
        }
    }

    // Assert
    assert_eq!(reported, Vec::<u16>::new(), "message types");
}
