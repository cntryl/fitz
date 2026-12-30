use super::*;
use fitz_core::protocol::error_codes::{decode_wire_error, stream};
use fitz_core::protocol::message::MessageType;
use fitz_core::protocol::wire3::extensions::{
    decode_payload, encode_payload, ExtensionDirection, ExtensionField,
};
use fitz_core::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use fitz_core::protocol::FrameContext;

const ROUTES: [&str; 3] = [
    "stream://bench/orders/order-1",
    "stream://bench/orders/order-2",
    "stream://bench/orders/order-3",
];

/// Begin a session on `route` and stage one event in it.
pub(super) fn appended_session(context: &TestContext, route: &str, body: &'static [u8]) -> u64 {
    let session = begin_stream(context, route);
    let (kind, payload) = extract_single_tlv_field(&build_stream_append(session, 0, body));
    let _ = request(context, route, kind, payload);
    session
}

fn send(context: &TestContext, route: &str, frame: &[u8]) {
    let (header, payload) = decode_message(frame, u32::MAX).unwrap();
    if header.flags.is_extensions_present() {
        let decoded = decode_payload(
            payload,
            header.message_type,
            ExtensionDirection::ClientToBroker,
            true,
        )
        .unwrap();
        let frame = FrameContext::new(
            TEST_CLIENT_SESSION_ID,
            ChannelId::Pub,
            MessageType::new(header.message_type),
            Bytes::copy_from_slice(decoded.core.get(payload).unwrap()),
            context.family,
        )
        .with_extensions(decoded.fields);
        let destination = RouteAddress::new(context.family, Route::new(route));
        context
            .sink
            .deliver(Envelope::from_route(
                context.source.clone(),
                destination,
                frame,
            ))
            .unwrap();
        return;
    }
    let (kind, payload) = extract_single_tlv_field(frame);
    route_frame(
        context.router.as_ref(),
        &context.source,
        route,
        TEST_CLIENT_SESSION_ID,
        ChannelId::Pub,
        kind,
        payload,
        context.family,
    )
    .expect("stream route");
}

/// Queue `frames` behind a blocked family actor, in order, then release it.
pub(super) fn run_queued(context: &TestContext, frames: &[(&str, Vec<u8>)]) {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    context
        .sink
        .block_family_actor_for_tests(context.family, entered_tx, release_rx);
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    std::thread::scope(|scope| {
        for (position, (route, frame)) in frames.iter().enumerate() {
            scope.spawn(move || send(context, route, frame));
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while context.sink.queued_for_tests(context.family) <= position {
                assert!(std::time::Instant::now() < deadline, "frame never queued");
                std::thread::yield_now();
            }
        }
        release_tx.send(()).unwrap();
    });
    settle(context);
}

/// Wait until the family actor has finished the work queued so far.
fn settle(context: &TestContext) {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    context
        .sink
        .block_family_actor_for_tests(context.family, entered_tx, release_rx);
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    release_tx.send(()).unwrap();
}

fn replies(context: &TestContext) -> Vec<u16> {
    context
        .inbox
        .drain()
        .iter()
        .map(|frame| frame.msg_type.as_u16())
        .filter(|kind| *kind != 609)
        .collect()
}

fn store_commits(context: &TestContext) -> u64 {
    context
        .sink
        .config
        .stream_store
        .promotion_frontier_commits_for_tests()
}

fn bodies(context: &TestContext, route: &str) -> Vec<Bytes> {
    stream_read_response(context, route, 0, 10)
        .records
        .into_iter()
        .map(|record| record.body)
        .collect()
}

fn counted_sync_commit(session: u64, count: u64) -> Vec<u8> {
    let frame = build_stream_commit(session, 1);
    let (header, core) = decode_message(&frame, u32::MAX).unwrap();
    let payload = encode_payload(
        core,
        header.message_type,
        ExtensionDirection::ClientToBroker,
        &[ExtensionField {
            field_id: 2,
            value: &count.to_be_bytes(),
        }],
    )
    .unwrap();
    encode_message(
        header.message_type,
        HeaderFlags::extensions_present(),
        header.correlation,
        &payload.value,
    )
}

#[test]
fn should_commit_waiting_commits_from_one_family_in_one_storage_commit() {
    // Arrange
    let context = setup_test_context();
    let sessions: Vec<u64> = ROUTES
        .iter()
        .map(|route| appended_session(&context, route, b"placed"))
        .collect();
    let before = store_commits(&context);
    let commits: Vec<(&str, Vec<u8>)> = ROUTES
        .iter()
        .zip(&sessions)
        .map(|(route, session)| (*route, counted_sync_commit(*session, 1)))
        .collect();

    // Act
    run_queued(&context, &commits);

    // Assert
    assert_eq!(store_commits(&context) - before, 1);
    assert_eq!(replies(&context), [602, 602, 602]);
    for route in ROUTES {
        assert_eq!(bodies(&context, route), [Bytes::from_static(b"placed")]);
    }
}

#[test]
fn should_refuse_a_mismatched_write_count_between_queued_sync_commits() {
    // Arrange
    let context = setup_test_context();
    let commits = ROUTES.map(|route| {
        let session = appended_session(&context, route, b"placed");
        let count = if route == ROUTES[1] { 2 } else { 1 };
        (route, counted_sync_commit(session, count))
    });

    // Act
    run_queued(&context, &commits);
    let responses = context.inbox.drain();

    // Assert
    let replies: Vec<_> = responses
        .iter()
        .filter(|frame| frame.msg_type.as_u16() == 602)
        .collect();
    assert_eq!(replies.len(), 3);
    assert_eq!(replies.iter().filter(|r| r.payload[0] == 0).count(), 2);
    assert_eq!(
        replies
            .iter()
            .find_map(|reply| decode_wire_error(&reply.payload).ok())
            .unwrap()
            .code,
        stream::ERR_WRITE_COUNT_MISMATCH
    );
    assert_eq!(bodies(&context, ROUTES[0]), [Bytes::from_static(b"placed")]);
    assert_eq!(bodies(&context, ROUTES[1]), Vec::<Bytes>::new());
    assert_eq!(bodies(&context, ROUTES[2]), [Bytes::from_static(b"placed")]);
}

#[test]
fn should_release_a_dropped_stream_before_checking_its_write_count() {
    // Arrange
    let context = setup_test_context();
    let route = ROUTES[0];
    let session = appended_session(&context, route, b"placed");
    let scope = crate::domain::StreamDropScope::parse(context.family, route).unwrap();
    context
        .sink
        .config
        .stream_store
        .drop_scope(&scope, crate::domain::StreamWriteMode::Sync)
        .unwrap();

    // Act
    run_queued(
        &context,
        &[
            (route, counted_sync_commit(session, 2)),
            (route, build_stream_begin(route)),
        ],
    );
    let responses = context.inbox.drain();

    // Assert
    let commit = responses
        .iter()
        .find(|frame| frame.msg_type.as_u16() == 602)
        .unwrap();
    assert_eq!(
        decode_wire_error(&commit.payload).unwrap().code,
        stream::ERR_CONCURRENCY_CONFLICT
    );
    let begin = responses
        .iter()
        .find(|frame| frame.msg_type.as_u16() == 600)
        .unwrap();
    assert!(crate::testkit::parse_stream_session_id(&begin.payload).is_ok());
}

#[test]
fn should_commit_a_lone_commit_without_staging_it() {
    // Arrange
    let context = setup_test_context();
    let session = appended_session(&context, ROUTES[0], b"placed");
    let before = store_commits(&context);

    // Act
    send(&context, ROUTES[0], &build_stream_commit(session, 1));

    // Assert
    assert_eq!(store_commits(&context) - before, 1);
    assert_eq!(replies(&context), [602]);
    assert_eq!(bodies(&context, ROUTES[0]), [Bytes::from_static(b"placed")]);
}

#[test]
fn should_let_a_read_queued_behind_a_staged_commit_observe_it() {
    // Arrange
    let context = setup_test_context();
    let session = appended_session(&context, ROUTES[0], b"placed");
    let other = appended_session(&context, ROUTES[1], b"other");
    let read = build_stream_read_with_limit(ROUTES[0], 0, 10);

    // Act
    run_queued(
        &context,
        &[
            (ROUTES[0], build_stream_commit(session, 1)),
            (ROUTES[0], read),
            (ROUTES[1], build_stream_commit(other, 1)),
        ],
    );
    let responses = context.inbox.drain();

    // Assert
    let read_reply = responses
        .iter()
        .find(|frame| frame.msg_type.as_u16() == 604)
        .expect("read reply");
    let read = decode_stream_read_payload(&decode_stream_success_data(read_reply.payload.as_ref()));
    assert_eq!(read.records.len(), 1);
    assert_eq!(read.records[0].body, Bytes::from_static(b"placed"));
}

#[test]
fn should_complete_an_independent_append_while_a_commit_is_staged() {
    // Arrange
    let context = setup_test_context();
    let session = appended_session(&context, ROUTES[0], b"placed");
    let next = begin_stream(&context, ROUTES[1]);

    // Act
    run_queued(
        &context,
        &[
            (ROUTES[0], build_stream_commit(session, 1)),
            (ROUTES[1], build_stream_append(next, 0, b"next")),
        ],
    );

    // Assert
    assert_eq!(replies(&context), [601, 602]);
}

#[test]
fn should_let_begin_on_a_staged_stream_succeed_after_its_commit() {
    // Arrange
    let context = setup_test_context();
    let session = appended_session(&context, ROUTES[0], b"placed");

    // Act
    run_queued(
        &context,
        &[
            (ROUTES[0], build_stream_commit(session, 1)),
            (ROUTES[0], build_stream_begin(ROUTES[0])),
        ],
    );
    let responses = context.inbox.drain();

    // Assert
    let begin = responses
        .iter()
        .find(|frame| frame.msg_type.as_u16() == 600)
        .expect("begin reply");
    assert!(crate::testkit::parse_stream_session_id(begin.payload.as_ref()).is_ok());
}

#[test]
fn should_isolate_a_dropped_stream_from_the_rest_of_a_family_group() {
    // Arrange
    let context = setup_test_context();
    let sessions: Vec<u64> = ROUTES
        .iter()
        .map(|route| appended_session(&context, route, b"placed"))
        .collect();
    let scope = crate::domain::StreamDropScope::parse(context.family, ROUTES[1]).unwrap();
    context
        .sink
        .config
        .stream_store
        .drop_scope(&scope, crate::domain::StreamWriteMode::Sync)
        .unwrap();
    let commits: Vec<(&str, Vec<u8>)> = ROUTES
        .iter()
        .zip(&sessions)
        .map(|(route, session)| (*route, build_stream_commit(*session, 1)))
        .collect();

    // Act
    run_queued(&context, &commits);
    let responses = context.inbox.drain();

    // Assert
    let commit_replies: Vec<_> = responses
        .iter()
        .filter(|frame| frame.msg_type.as_u16() == 602)
        .collect();
    assert_eq!(commit_replies.len(), 3);
    assert_eq!(
        commit_replies
            .iter()
            .filter(|r| r.payload.as_ref() == [0, 0, 0, 0, 0])
            .count(),
        2
    );
    assert!(commit_replies
        .iter()
        .any(|r| decode_stream_error_message(&r.payload).is_ok()));
    assert_eq!(bodies(&context, ROUTES[0]), [Bytes::from_static(b"placed")]);
    assert_eq!(bodies(&context, ROUTES[1]), Vec::<Bytes>::new());
    assert_eq!(bodies(&context, ROUTES[2]), [Bytes::from_static(b"placed")]);
}

#[test]
fn should_count_each_group_member_once_when_one_answer_is_lost() {
    // Arrange
    let context = setup_test_context();
    context.sink.initialize_admin_snapshot();
    let commits = ROUTES.map(|route| {
        let session = appended_session(&context, route, b"placed");
        (route, build_stream_commit(session, 1))
    });
    // The members then commit alone, and the first one loses its answer.
    event_totals::refuse_the_next_commit(&context);
    event_totals::lose_a_commit_answer_after(&context, 0);

    // Act
    run_queued(&context, &commits);
    let responses = context.inbox.drain();
    event_totals::finish_count(&context);

    // Assert
    let refused = responses
        .iter()
        .filter(|frame| frame.msg_type.as_u16() == 602)
        .map(|frame| decode_stream_error_message(&frame.payload).is_ok());
    assert_eq!(refused.collect::<Vec<_>>(), [true, false, false]);
    assert_eq!(event_totals::events_total(&context), ROUTES.len());
}

#[test]
fn should_hold_a_staged_commit_delivery_until_its_commit_response_is_routed() {
    // Arrange
    let context = setup_test_context();
    let sessions: Vec<u64> = ROUTES[..2]
        .iter()
        .map(|route| appended_session(&context, route, b"placed"))
        .collect();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    context
        .sink
        .block_family_actor_for_tests(context.family, entered_tx, release_rx);
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();

    // Act
    let seen_on_return = std::thread::scope(|scope| {
        let staged = scope.spawn(|| {
            send(&context, ROUTES[0], &build_stream_commit(sessions[0], 1));
            replies(&context)
        });
        while context.sink.queued_for_tests(context.family) == 0 {
            std::thread::yield_now();
        }
        let next = scope.spawn(|| send(&context, ROUTES[1], &build_stream_commit(sessions[1], 1)));
        while context.sink.queued_for_tests(context.family) < 2 {
            std::thread::yield_now();
        }
        release_tx.send(()).unwrap();
        next.join().unwrap();
        staged.join().unwrap()
    });

    // Assert
    assert!(seen_on_return.contains(&602));
}

#[test]
fn should_answer_a_repeated_commit_for_a_staged_session_after_the_staged_commit() {
    // Arrange
    let context = setup_test_context();
    let session = appended_session(&context, ROUTES[0], b"placed");
    let other = appended_session(&context, ROUTES[1], b"other");

    // Act
    run_queued(
        &context,
        &[
            (ROUTES[0], build_stream_commit(session, 1)),
            (ROUTES[0], build_stream_commit(session, 1)),
            (ROUTES[1], build_stream_commit(other, 1)),
        ],
    );
    let responses = context.inbox.drain();

    // Assert
    let commits: Vec<_> = responses
        .iter()
        .filter(|frame| frame.msg_type.as_u16() == 602)
        .collect();
    assert_eq!(commits.len(), 3);
    assert_eq!(commits[0].payload.as_ref(), &[0, 0, 0, 0, 0]);
    assert_eq!(commits[1].payload.as_ref(), &[0, 0, 0, 0, 0]);
    assert!(decode_stream_error_message(commits[2].payload.as_ref()).is_ok());
    assert_eq!(bodies(&context, ROUTES[0]), [Bytes::from_static(b"placed")]);
}

#[test]
fn should_release_an_accepted_delivery_if_the_storage_worker_panics() {
    // Arrange
    let context = setup_test_context();
    let session = appended_session(&context, ROUTES[0], b"pending");
    let (kind, payload) = extract_single_tlv_field(&build_stream_commit(session, 1));
    let frame = FrameContext::new(
        TEST_CLIENT_SESSION_ID,
        ChannelId::Pub,
        MessageType::new(kind),
        payload,
        context.family,
    );
    let address = RouteAddress::new(context.family, Route::new(ROUTES[0]));
    event_totals::on_actor(&context, || {
        crate::domain::store::write_admission::inject_worker_hook(Box::new(|_, _| {
            panic!("injected storage failure")
        }));
    });

    // Act
    let result = context
        .sink
        .deliver(Envelope::from_route(context.source.clone(), address, frame));
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while context.sink.failed_families().is_empty() && std::time::Instant::now() < until {
        std::thread::yield_now();
    }

    // Assert
    assert_eq!(result, Err(DeliveryError::ActorStopped));
    assert_eq!(context.sink.failed_families(), vec![context.family]);
    assert_eq!(replies(&context), Vec::<u16>::new());
}
