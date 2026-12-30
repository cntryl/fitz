use super::*;
use crate::domain::{StreamFilterClause, StreamFilterSet};

const REGISTER_FILTER: u16 = 611;
const ROUTE: &str = "stream://inbound";

fn setup() -> TestContext {
    let read_filters = super::super::StreamReadFilterLimits::from_lookup(|name| match name {
        "FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION" => Ok("1".to_owned()),
        _ => Err(std::env::VarError::NotPresent),
    })
    .unwrap();
    setup_test_context_with_runtime_limits(
        fitz_storage::testkit::create_test_engine_with_cfs(vec![1, 2]),
        StreamRuntimeLimits {
            read_filters,
            ..(fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize).into()
        },
        |sink| sink,
    )
}

fn registration(value: &str) -> Bytes {
    let filter = StreamFilterSet {
        clauses: vec![StreamFilterClause::NotEquals(value.into())],
    };
    let mut payload = PayloadEncoder::new();
    payload.put_bytes(&filter.encode());
    payload.finish().into()
}

fn drop_registration_reply(context: &TestContext, payload: Bytes) {
    context.router.unregister(&context.source);
    route_frame(
        &context.router,
        &context.source,
        ROUTE,
        TEST_CLIENT_SESSION_ID,
        ChannelId::Pub,
        REGISTER_FILTER,
        payload,
        context.family,
    )
    .unwrap();
    context
        .router
        .register(context.source.clone(), context.inbox.clone());
}

#[test]
fn should_restore_registration_capacity_after_an_undelivered_first_reply() {
    // Arrange
    let context = setup();

    // Act
    drop_registration_reply(&context, registration("orders"));

    // Assert
    let response = request(&context, ROUTE, REGISTER_FILTER, registration("invoices"));
    assert_eq!(decode_stream_success_data(&response).len(), 16);
}

#[test]
fn should_keep_an_existing_registration_after_an_undelivered_duplicate_reply() {
    // Arrange
    let context = setup();
    let registration = registration("orders");
    let initial = request(&context, ROUTE, REGISTER_FILTER, registration.clone());
    let handle = decode_stream_success_data(&initial);

    // Act
    drop_registration_reply(&context, registration.clone());

    // Assert
    let retry = request(&context, ROUTE, REGISTER_FILTER, registration);
    assert_eq!(decode_stream_success_data(&retry), handle);
}

#[test]
fn should_reject_a_queued_registration_after_disconnect_cleanup() {
    use super::super::model::StreamDomainCommand;
    use fitz_core::protocol::{message::MessageType, FrameContext};
    use fitz_core::runtime::{FamilyActorLane, SessionCleanup};

    // Arrange
    let context = setup();
    let frame = FrameContext::new(
        TEST_CLIENT_SESSION_ID,
        ChannelId::Pub,
        MessageType::new(REGISTER_FILTER),
        registration("orders"),
        context.family,
    );
    let queued = Envelope::from_route(
        context.source.clone(),
        RouteAddress::new(context.family, Route::new(ROUTE)),
        frame,
    );
    let cleanup = Envelope::new(
        RouteAddress::new(context.family, Route::new("stream://cleanup")),
        SessionCleanup {
            session_id: TEST_CLIENT_SESSION_ID,
        },
    );
    let (entered, started) = crossbeam_channel::bounded(1);
    let (release, blocked) = crossbeam_channel::bounded(1);
    let (register_reply, registered) = crossbeam_channel::bounded(1);
    let (cleanup_reply, cleaned) = crossbeam_channel::bounded(1);
    let timeout = fitz_storage::testkit::scaled_test_timeout(Duration::from_secs(5));
    context
        .sink
        .block_family_actor_for_tests(context.family, entered, blocked);
    started.recv_timeout(timeout).unwrap();

    // Act
    context
        .sink
        .family_runtime
        .try_enqueue(
            context.family,
            FamilyActorLane::Normal,
            StreamDomainCommand::Deliver(queued, register_reply.into()),
        )
        .unwrap();
    context
        .sink
        .dispatch_family_control(
            Some(context.family),
            StreamDomainCommand::Deliver(cleanup, cleanup_reply.into()),
        )
        .unwrap();
    release.send(()).unwrap();
    cleaned.recv_timeout(timeout).unwrap().unwrap();
    registered.recv_timeout(timeout).unwrap().unwrap();

    // Assert
    let replies = context.inbox.drain();
    assert_eq!(replies.len(), 1);
    let error = fitz_core::protocol::error_codes::decode_wire_error(&replies[0].payload).unwrap();
    assert_eq!(
        error.code,
        fitz_core::protocol::error_codes::stream::ERR_BACKEND_ERROR
    );
}
