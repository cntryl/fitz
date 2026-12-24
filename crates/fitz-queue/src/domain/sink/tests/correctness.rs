use super::routing_watch_and_admin::{bad_request_reason, new_queue_domain_sink};
use super::*;
use crate::domain::{QueueClientFrame, QueueClientRequest, QueueMessage, QueueSubscriptionMessage};
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{ClientChannel, ClientFrameMeta, Mailbox, MailboxSink};

fn receive_response(mailbox: &Mailbox, label: &str) -> FrameContext {
    mailbox
        .receiver()
        .try_recv()
        .expect(label)
        .into_payload::<FrameContext>()
        .expect("queue response frame")
}

fn queue_send_frame(family: RouteFamily, route: &str) -> QueueClientFrame {
    QueueClientFrame::Op(QueueMessage::Send {
        family_id: family,
        route: Route::new(route),
        body: bytes::Bytes::from_static(b"body"),
        delay_seconds: None,
        ttl_hours: None,
    })
}

#[test]
fn should_reject_queue_request_when_source_and_destination_families_differ() {
    // Arrange
    let source_family = RouteFamily::new(2);
    let destination_family = RouteFamily::new(1);
    let source = RouteAddress::new(source_family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(destination_family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1, 2]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let request = QueueClientRequest::new(
        ClientFrameMeta::new(7, ClientChannel::Pub, 200, destination_family),
        Ok(queue_send_frame(
            destination_family,
            "queue://acme/jobs/email",
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("reject mismatched queue request");
    let response = receive_response(&mailbox, "family mismatch response");

    // Assert
    assert_eq!(response.route_family, source_family);
    assert_eq!(bad_request_reason(&response), "route family mismatch");
    assert!(sink.actors_are_empty_for_tests());
}

#[test]
fn should_reject_queue_operation_when_decoded_family_differs_from_request() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1, 2]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let request = QueueClientRequest::new(
        ClientFrameMeta::new(7, ClientChannel::Pub, 200, family),
        Ok(queue_send_frame(
            RouteFamily::new(2),
            "queue://acme/jobs/email",
        )),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("reject decoded family mismatch");
    let response = receive_response(&mailbox, "decoded family mismatch response");

    // Assert
    assert_eq!(bad_request_reason(&response), "route family mismatch");
    assert!(sink.actors_are_empty_for_tests());
}

#[test]
fn should_reject_queue_watch_when_subscription_identity_does_not_match_request() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let request = QueueClientRequest::new(
        ClientFrameMeta::new(7, ClientChannel::Sub, 207, family),
        Ok(QueueClientFrame::Sub(QueueSubscriptionMessage::Watch {
            family_id: family,
            pattern: Route::new("queue://acme/jobs/*"),
            session_id: 8,
            subscriber: source.clone(),
        })),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("reject mismatched queue watch");
    let response = receive_response(&mailbox, "watch identity mismatch response");

    // Assert
    assert_eq!(bad_request_reason(&response), "route family mismatch");
    assert!(sink.watch_families_are_empty_for_tests());
}

#[test]
fn should_not_retain_queue_watch_when_response_cannot_be_delivered() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(1));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    mailbox
        .deliver(Envelope::new(destination.clone(), bytes::Bytes::new()))
        .expect("fill response mailbox");
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let request = QueueClientRequest::new(
        ClientFrameMeta::new(7, ClientChannel::Sub, 207, family),
        Ok(QueueClientFrame::Sub(QueueSubscriptionMessage::Watch {
            family_id: family,
            pattern: Route::new("queue://acme/jobs/*"),
            session_id: 7,
            subscriber: source.clone(),
        })),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("deliver queue watch");

    // Assert
    assert!(sink.watch_families_are_empty_for_tests());
}

#[test]
fn should_reject_queue_watch_given_empty_pattern() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let request = QueueClientRequest::new(
        ClientFrameMeta::new(7, ClientChannel::Sub, 207, family),
        Ok(QueueClientFrame::Sub(QueueSubscriptionMessage::Watch {
            family_id: family,
            pattern: Route::new(""),
            session_id: 7,
            subscriber: source.clone(),
        })),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("reject empty queue watch");
    let response = receive_response(&mailbox, "empty watch response");

    // Assert
    let (_, message) = crate::wire::error_codes::decode_error_body(response.payload.as_ref())
        .expect("subscription error envelope");
    assert_eq!(message, "subscription pattern must use queue://");
    assert!(sink.watch_families_are_empty_for_tests());
}

#[test]
fn should_refuse_an_undecodable_subscription_as_an_invalid_pattern() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let mut codes = Vec::new();

    // Act
    for message_type in [207, 208, 200] {
        let request = QueueClientRequest::new(
            ClientFrameMeta::new(7, ClientChannel::Sub, message_type, family),
            Err("Trailing data".to_string()),
        );
        sink.deliver(Envelope::from_route(
            source.clone(),
            destination.clone(),
            request,
        ))
        .expect("answer undecodable request");
        let response = receive_response(&mailbox, "undecodable request");
        let (code, _) = crate::wire::error_codes::decode_error_body(response.payload.as_ref())
            .expect("error envelope");
        codes.push(code);
    }

    // Assert
    assert_eq!(codes, [4003, 4003, 4008]);
}

#[test]
fn should_reject_queue_operation_given_wildcard_queue_route() {
    // Arrange
    let family = RouteFamily::new(1);
    let source = RouteAddress::new(family, Route::new("inbox://session/7"));
    let destination = RouteAddress::new(family, Route::new("queue://inbound"));
    let mailbox = Arc::new(Mailbox::new(8));
    let router = Arc::new(Router::new());
    router.register(source.clone(), mailbox.clone());
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    let request = QueueClientRequest::new(
        ClientFrameMeta::new(7, ClientChannel::Pub, 200, family),
        Ok(queue_send_frame(family, "queue://acme/jobs/*")),
    );

    // Act
    sink.deliver(Envelope::from_route(source, destination, request))
        .expect("reject wildcard queue operation");
    let response = receive_response(&mailbox, "wildcard queue response");

    // Assert
    assert_eq!(
        bad_request_reason(&response),
        "invalid queue route: queue://acme/jobs/*"
    );
    assert!(sink.actors_are_empty_for_tests());
}

#[test]
fn should_count_queue_family_failed_closed_when_family_handler_panics() {
    // Arrange
    let metric = crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL;
    let sink = new_queue_domain_sink(
        crate::testkit::create_test_engine_with_cfs(vec![1]),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    );
    let before = fitz_core::observability::metrics().counter_get(metric);

    // Act
    sink.panic_actor_for_failpoint();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while fitz_core::observability::metrics().counter_get(metric) == before
        && std::time::Instant::now() < deadline
    {
        std::thread::yield_now();
    }

    // Assert
    assert!(fitz_core::observability::metrics().counter_get(metric) > before);
    assert_eq!(
        sink.family_health_snapshot().failed_families,
        vec![RouteFamily::new(1)]
    );
}
