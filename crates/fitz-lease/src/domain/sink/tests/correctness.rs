use super::*;

#[test]
fn should_keep_sibling_lease_family_usable_when_one_family_fails_closed() {
    // Arrange
    let failed_family = RouteFamily::new(1);
    let healthy_family = RouteFamily::new(2);
    let sink = new_correctness_lease_sink(Arc::new(Router::new()));

    // Act
    sink.panic_family_for_tests(failed_family);
    let deadline = Instant::now() + Duration::from_secs(1);
    while sink.is_family_running(failed_family) && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let failed_result = sink.acquire_for_tests(family_acquire_request(failed_family, 7, "failed"));
    let healthy_result =
        sink.acquire_for_tests(family_acquire_request(healthy_family, 8, "healthy"));

    // Assert
    assert_eq!(failed_result, LeaseResponse::Timeout);
    assert!(matches!(healthy_result, LeaseResponse::Acquired { .. }));
    assert!(sink.is_family_running(healthy_family));
}

#[test]
fn should_remove_failed_family_lease_from_admin_projection_when_actor_fails() {
    // Arrange
    let failed_family = RouteFamily::new(1);
    let healthy_family = RouteFamily::new(2);
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = LeaseDomain::new(Arc::new(Router::new()), admin_read_model.clone());
    assert!(matches!(
        sink.acquire_for_tests(family_acquire_request(failed_family, 7, "failed")),
        LeaseResponse::Acquired { .. }
    ));
    assert!(matches!(
        sink.acquire_for_tests(family_acquire_request(healthy_family, 8, "healthy")),
        LeaseResponse::Acquired { .. }
    ));
    assert_eq!(
        admin_read_model
            .leases_for_route_family(failed_family.as_u64())
            .len(),
        1
    );

    // Act
    sink.panic_family_for_tests(failed_family);
    let deadline = Instant::now() + Duration::from_secs(1);
    while sink.is_family_running(failed_family) && Instant::now() < deadline {
        std::thread::yield_now();
    }

    // Assert
    assert!(!sink.is_family_running(failed_family));
    assert!(
        admin_read_model
            .leases_for_route_family(failed_family.as_u64())
            .is_empty(),
        "failed family's ephemeral lease must not remain visible in admin"
    );
    assert_eq!(
        admin_read_model
            .leases_for_route_family(healthy_family.as_u64())
            .len(),
        1
    );
}

fn family_acquire_request(
    family: RouteFamily,
    session_id: u64,
    resource: &str,
) -> LeaseAcquireRequest {
    LeaseAcquireRequest {
        key: lease_key(family, &format!("lease://acme/locks/{resource}")),
        owner_session_id: session_id,
        owner_id: format!("{resource}-owner"),
        ttl_secs: 30,
        wait_seconds: 0,
        reply_source: RouteAddress::new(
            family,
            Route::new(format!("inbox://session/{session_id}")),
        ),
        reply_destination: None,
        channel: ClientChannel::Lease,
        route_family: family,
        correlation: None,
    }
}

fn lease_error_code(mailbox: &Mailbox, label: &str) -> u16 {
    let frame = receive_envelope(mailbox, label)
        .into_payload::<FrameContext>()
        .expect("lease response frame");
    crate::wire::error_codes::decode_error_body(&frame.payload)
        .expect("lease error body")
        .0
}

fn new_correctness_lease_sink(router: Arc<Router>) -> LeaseDomain {
    LeaseDomain::new(router, crate::control::admin::AdminReadModel::new())
}

fn lease_acquire_request(ttl_secs: u64, wait_seconds: u32) -> LeaseAcquireRequest {
    let family = RouteFamily::new(1);
    LeaseAcquireRequest {
        key: lease_key(family, "lease://acme/locks/resource"),
        owner_session_id: 7,
        owner_id: "owner".to_string(),
        ttl_secs,
        wait_seconds,
        reply_source: RouteAddress::new(family, Route::new("internal://domain/lease")),
        reply_destination: None,
        channel: ClientChannel::Lease,
        route_family: family,
        correlation: None,
    }
}

#[test]
fn should_reject_oversized_ttl_without_stopping_family_runtime() {
    // Arrange
    let sink = new_correctness_lease_sink(Arc::new(Router::new()));

    // Act
    let acquire_response = sink.acquire_for_tests(lease_acquire_request(u64::MAX, 0));
    let acquired = sink.acquire_for_tests(lease_acquire_request(30, 0));
    let LeaseResponse::Acquired { fencing_token } = acquired else {
        panic!("expected acquired response");
    };
    let key = lease_key(RouteFamily::new(1), "lease://acme/locks/resource");
    let extend_response = sink.extend_for_tests(&key, "owner", fencing_token, u64::MAX);

    // Assert
    assert!(matches!(acquire_response, LeaseResponse::Error(_)));
    assert!(matches!(extend_response, LeaseResponse::Error(_)));
    assert!(sink.is_actor_running());
    assert_eq!(sink.lease_count(), 1);
}

#[test]
fn should_keep_family_running_when_ttl_exceeds_calendar_range() {
    // Arrange
    let beyond_calendar_secs = 10_000_000_000_000_000;
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = LeaseDomain::new(Arc::new(Router::new()), admin_read_model.clone());
    let key = lease_key(RouteFamily::new(1), "lease://acme/locks/resource");

    // Act
    let acquired = sink.acquire_for_tests(lease_acquire_request(beyond_calendar_secs, 0));
    let renewed = sink.extend_for_tests(&key, "owner", 1, beyond_calendar_secs);

    // Assert
    assert_eq!(acquired, LeaseResponse::Acquired { fencing_token: 1 });
    assert_eq!(renewed, LeaseResponse::Extended { fencing_token: 1 });
    assert!(sink.is_family_running(RouteFamily::new(1)));
    let expires_at = &admin_read_model.leases(None)[0].expires_at;
    let expires_at = chrono::DateTime::parse_from_rfc3339(expires_at).expect("RFC 3339 expiry");
    assert!(expires_at > chrono::Utc::now() + chrono::TimeDelta::days(36_500));
}

#[test]
fn should_reject_zero_ttl_for_acquire_plus_extend() {
    // Arrange
    let sink = new_correctness_lease_sink(Arc::new(Router::new()));
    let acquired = sink.acquire_for_tests(lease_acquire_request(30, 0));
    let LeaseResponse::Acquired { fencing_token } = acquired else {
        panic!("expected acquired response");
    };
    let key = lease_key(RouteFamily::new(1), "lease://acme/locks/resource");

    // Act
    let acquire_response = sink.acquire_for_tests(lease_acquire_request(0, 0));
    let extend_response = sink.extend_for_tests(&key, "owner", fencing_token, 0);

    // Assert
    assert!(matches!(acquire_response, LeaseResponse::Error(_)));
    assert!(matches!(extend_response, LeaseResponse::Error(_)));
    assert!(sink.is_actor_running());
}

#[test]
fn should_reject_wait_above_server_cap_as_invalid() {
    // Arrange
    let sink = new_correctness_lease_sink(Arc::new(Router::new()));

    // Act
    let response = sink.acquire_for_tests(lease_acquire_request(30, LEASE_MAX_WAIT_SECONDS + 1));

    // Assert
    assert!(matches!(response, LeaseResponse::Error(_)));
    assert_ne!(response, LeaseResponse::Timeout);
}

#[test]
fn should_count_sweep_enqueue_failure() {
    // Arrange
    let metrics = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = new_correctness_lease_sink(Arc::new(Router::new())).with_metrics(metrics.clone());
    sink.stop_actor_for_tests();

    // Act
    sink.sweep_expired_state();

    // Assert
    assert_eq!(
        metrics.counter_get(crate::domain::metrics::METRIC_SWEEP_ENQUEUE_FAILURES_TOTAL),
        1
    );
}

#[test]
fn should_reject_lease_request_when_source_and_destination_families_differ() {
    // Arrange
    let source_family = RouteFamily::new(2);
    let destination_family = RouteFamily::new(1);
    let source = RouteAddress::new(source_family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(destination_family, Route::new("lease://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_lease_sink(router);
    let request = crate::domain::LeaseClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            7,
            ClientChannel::Lease,
            crate::wire::lease_codec::msg_type::ACQUIRE,
            destination_family,
        ),
        Ok(crate::domain::LeaseClientFrame::Op(
            crate::domain::LeaseMessage::Acquire {
                family_id: destination_family,
                route: Route::new("lease://acme/locks/resource"),
                owner_id: String::new(),
                ttl_secs: 30,
                wait_seconds: 0,
            },
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver mismatched lease request");
    let code = lease_error_code(&mailbox, "lease family mismatch response");

    // Assert
    assert_eq!(code, crate::wire::error_codes::lease::ERR_BAD_REQUEST);
    assert_eq!(sink.lease_count(), 0);
}

#[test]
fn should_reject_lease_subscription_before_allocating_family_state() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("lease://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_lease_sink(router);
    let request = crate::domain::LeaseClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            7,
            ClientChannel::Sub,
            crate::wire::lease_codec::msg_type::SUBSCRIBE,
            family,
        ),
        Ok(crate::domain::LeaseClientFrame::Sub(
            crate::domain::LeaseSubscriptionMessage::Subscribe {
                family_id: family,
                route: Route::new(""),
                session_id: 7,
                subscriber: source.clone(),
            },
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver empty lease subscription");
    let code = lease_error_code(&mailbox, "lease empty subscription response");

    // Assert
    assert_eq!(code, crate::wire::error_codes::lease::ERR_INVALID_PATTERN);
    assert!(sink.watch_families_are_empty_for_tests());
}

#[test]
fn should_not_retain_lease_subscription_when_response_cannot_be_delivered() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("lease://inbound"));
    let router = Arc::new(Router::new());
    let rejected = register_full_response_mailbox(&router, &source);
    let sink = new_correctness_lease_sink(router);
    let request = crate::domain::LeaseClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            7,
            ClientChannel::Sub,
            crate::wire::lease_codec::msg_type::SUBSCRIBE,
            family,
        ),
        Ok(crate::domain::LeaseClientFrame::Sub(
            crate::domain::LeaseSubscriptionMessage::Subscribe {
                family_id: family,
                route: Route::new("lease://acme/locks/resource"),
                session_id: 7,
                subscriber: source.clone(),
            },
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver lease subscription");
    sink.await_normal_lane_for_tests(family);
    let response = rejected.try_recv().expect("reject subscription response");

    // Assert
    assert_eq!(
        response.msg_type.as_u16(),
        crate::wire::lease_codec::msg_type::SUBSCRIBE
    );
    assert_eq!(response.payload.first(), Some(&0));
    assert_eq!(sink.subscription_count(), 0);
    assert!(sink.watch_families_are_empty_for_tests());
}

#[test]
fn should_reject_lease_operation_when_decoded_family_differs_from_request() {
    // Arrange
    let family = RouteFamily::new(1);
    let other_family = RouteFamily::new(2);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("lease://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_correctness_lease_sink(router);
    let request = crate::domain::LeaseClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            7,
            ClientChannel::Lease,
            crate::wire::lease_codec::msg_type::QUERY,
            family,
        ),
        Ok(crate::domain::LeaseClientFrame::Op(
            crate::domain::LeaseMessage::Query {
                family_id: other_family,
                route: Route::new("lease://acme/locks/resource"),
            },
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver decoded-family mismatch");
    let code = lease_error_code(&mailbox, "lease decoded family mismatch response");

    // Assert
    assert_eq!(code, crate::wire::error_codes::lease::ERR_BAD_REQUEST);
    assert_eq!(sink.lease_count(), 0);
}

#[test]
fn should_promote_waiter_given_extend_observes_expired_lease() {
    // Arrange
    let family = RouteFamily::new(1);
    let session_id = 7;
    let waiter_session_id = 8;
    let lease_route = "lease://acme/locks/extend-expired";
    let key = lease_key(family, lease_route);
    let lease_address = RouteAddress::new(family, Route::new(lease_route));
    let holder_address = RouteAddress::new(family, Route::new("inbox://session/7"));
    let waiter_address = RouteAddress::new(family, Route::new("inbox://session/8"));
    let router = Arc::new(Router::new());
    let waiter_mailbox = Arc::new(Mailbox::new(8));
    router.register(waiter_address.clone(), waiter_mailbox.clone());
    let admin_read_model = crate::control::admin::AdminReadModel::new();
    let sink = LeaseDomain::new(router, admin_read_model.clone());

    let holder_response = sink.acquire_for_tests(LeaseAcquireRequest {
        key: key.clone(),
        owner_session_id: session_id,
        owner_id: "owner1".to_string(),
        ttl_secs: 30,
        wait_seconds: 0,
        reply_source: lease_address.clone(),
        reply_destination: Some(holder_address),
        channel: ClientChannel::Sub,
        route_family: family,
        correlation: None,
    });
    let LeaseResponse::Acquired {
        fencing_token: holder_token,
    } = holder_response
    else {
        panic!("expected holder acquire");
    };
    let waiter_response = sink.acquire_for_tests(LeaseAcquireRequest {
        key: key.clone(),
        owner_session_id: waiter_session_id,
        owner_id: "owner2".to_string(),
        ttl_secs: 30,
        wait_seconds: 30,
        reply_source: lease_address,
        reply_destination: Some(waiter_address),
        channel: ClientChannel::Sub,
        route_family: family,
        correlation: None,
    });
    let LeaseResponse::Queued {
        fencing_token: waiter_token,
    } = waiter_response
    else {
        panic!("expected queued waiter");
    };
    assert!(sink.expire_lease_for_tests(&key));

    // Act
    let response = sink.extend_for_tests(&key, "owner1", holder_token, 30);
    let leases = admin_read_model.leases(None);
    let waiter_delivery = receive_envelope(&waiter_mailbox, "waiter acquired response");

    // Assert
    assert_eq!(response, LeaseResponse::Expired);
    assert_eq!(sink.lease_count(), 1);
    assert_eq!(sink.pending_waiter_count_for_tests(&key), 0);
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].owner_session_id, "owner2");
    assert_eq!(leases[0].fencing_token, waiter_token);
    assert!(!sink.session_leases_contain_for_tests(session_id, &key));
    assert!(sink.session_leases_contain_for_tests(waiter_session_id, &key));
    assert!(waiter_delivery.payload::<FrameContext>().is_some());
}

#[test]
fn should_report_healthy_family_leases_when_a_sibling_family_has_failed() {
    // Arrange
    let failed_family = RouteFamily::new(1);
    let healthy_family = RouteFamily::new(2);
    let sink = LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    let holder = family_acquire_request(healthy_family, 8, "healthy");
    let waiter = LeaseAcquireRequest {
        owner_id: "waiter".to_string(),
        wait_seconds: 30,
        reply_destination: Some(holder.reply_source.clone()),
        ..family_acquire_request(healthy_family, 9, "healthy")
    };
    let _ = sink.acquire_for_tests(holder);
    assert!(matches!(
        sink.acquire_for_tests(waiter),
        LeaseResponse::Queued { .. }
    ));

    // Act
    sink.panic_family_for_tests(failed_family);
    let deadline = Instant::now() + Duration::from_secs(1);
    while sink.is_family_running(failed_family) && Instant::now() < deadline {
        std::thread::yield_now();
    }

    // Assert
    assert!(!sink.is_family_running(failed_family));
    assert!(sink.is_family_running(healthy_family));
    assert_eq!(sink.lease_count(), 1);
    assert_eq!(sink.admin_waiters().len(), 1);
}
