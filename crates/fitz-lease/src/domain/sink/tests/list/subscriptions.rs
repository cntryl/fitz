use super::*;

#[test]
fn should_enforce_wildcard_lease_subscription_cap_per_session() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("lease://inbound"));
    let mailbox = Arc::new(Mailbox::new(256));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = LeaseDomain::new(router, crate::control::admin::AdminReadModel::new());

    let subscribe = |resource: usize| {
        crate::domain::LeaseClientRequest::new(
            fitz_core::runtime::ClientFrameMeta::new(
                7,
                ClientChannel::Sub,
                crate::wire::lease_codec::msg_type::SUBSCRIBE,
                family,
            ),
            Ok(crate::domain::LeaseClientFrame::Sub(
                crate::domain::LeaseSubscriptionMessage::Subscribe {
                    family_id: family,
                    route: Route::new(format!("lease://acme/area{resource}/*")),
                    session_id: 7,
                    subscriber: source.clone(),
                },
            )),
        )
    };

    // Act: fill the 128-wildcard-per-session cap exactly, then try one more.
    for resource in 0..128 {
        sink.deliver(Envelope::from_route(
            source.clone(),
            destination.clone(),
            subscribe(resource),
        ))
        .expect("deliver wildcard subscribe within cap");
        let response = receive_envelope(&mailbox, "wildcard subscribe within cap")
            .into_payload::<FrameContext>()
            .expect("subscribe response frame");
        let (_msg_type, status, _data) = parse_status_only(&response.payload);
        assert_eq!(status, 0, "subscription {resource} within cap must succeed");
    }
    sink.deliver(Envelope::from_route(
        source.clone(),
        destination,
        subscribe(128),
    ))
    .expect("deliver wildcard subscribe past cap");
    let over_cap = receive_envelope(&mailbox, "wildcard subscribe past cap")
        .into_payload::<FrameContext>()
        .expect("over-cap subscribe response frame");

    // Assert
    let (_msg_type, status, _data) = parse_status_only(&over_cap.payload);
    assert_eq!(
        status, 1,
        "the 129th wildcard subscription must be rejected"
    );
    assert_eq!(sink.subscription_count(), 128);
}

#[test]
fn should_enforce_lease_registration_quotas_per_session() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("lease://inbound"));
    let mailbox = Arc::new(Mailbox::new(16));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let exact_sink = LeaseDomain::new(router, crate::control::admin::AdminReadModel::new());
    for index in 0..fitz_core::domains::subscription_state::MAX_TOTAL_REGISTRATIONS_PER_SESSION {
        let pattern = format!("lease://acme/area{index}/resource");
        assert_eq!(
            subscribe_lease_pattern(
                &exact_sink,
                family,
                7,
                &source,
                &destination,
                &mailbox,
                &pattern,
            ),
            0,
            "exact registration {index} should succeed"
        );
    }

    let wildcard_mailbox = Arc::new(Mailbox::new(16));
    let wildcard_router = Arc::new(Router::new());
    wildcard_router.register(source.clone(), wildcard_mailbox.clone());
    let wildcard_sink = LeaseDomain::new(
        wildcard_router,
        crate::control::admin::AdminReadModel::new(),
    );
    for index in 0..fitz_core::domains::subscription_state::MAX_WILDCARD_REGISTRATIONS_PER_SESSION {
        let pattern = format!("lease://acme/area{index}/*");
        assert_eq!(
            subscribe_lease_pattern(
                &wildcard_sink,
                family,
                7,
                &source,
                &destination,
                &wildcard_mailbox,
                &pattern,
            ),
            0,
            "wildcard registration {index} should succeed"
        );
    }

    // Act
    let exact_overflow = subscribe_lease_pattern(
        &exact_sink,
        family,
        7,
        &source,
        &destination,
        &mailbox,
        "lease://acme/overflow/resource",
    );
    let wildcard_overflow = subscribe_lease_pattern(
        &wildcard_sink,
        family,
        7,
        &source,
        &destination,
        &wildcard_mailbox,
        "lease://acme/overflow/*",
    );

    // Assert
    assert_eq!(exact_overflow, 1);
    assert_eq!(wildcard_overflow, 1);
    assert_eq!(
        exact_sink.subscription_count(),
        fitz_core::domains::subscription_state::MAX_TOTAL_REGISTRATIONS_PER_SESSION
    );
    assert_eq!(
        wildcard_sink.subscription_count(),
        fitz_core::domains::subscription_state::MAX_WILDCARD_REGISTRATIONS_PER_SESSION
    );
}
