use super::*;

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
        .map(|(route, session)| (*route, build_stream_commit(*session, 1)))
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
fn should_keep_reply_order_when_a_session_appends_behind_its_staged_commit() {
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
    assert_eq!(replies(&context), [602, 601]);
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
    assert_eq!(commit_replies[0].payload.as_ref(), &[0, 0, 0, 0, 0]);
    assert!(decode_stream_error_message(commit_replies[1].payload.as_ref()).is_ok());
    assert_eq!(commit_replies[2].payload.as_ref(), &[0, 0, 0, 0, 0]);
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
    assert!(decode_stream_error_message(commits[1].payload.as_ref()).is_ok());
    assert_eq!(bodies(&context, ROUTES[0]), [Bytes::from_static(b"placed")]);
}
