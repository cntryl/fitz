//! A malformed request is answered with its documented error code and leaves
//! the connection usable, with and without authentication.

mod fixtures;

use fitz::protocol::error_codes::{self, kv, lease, notice, queue, rpc, schedule, stream};
use fitz::protocol::wire2::header::decode_message;
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fixtures::transport::*;

type Case = (&'static str, Vec<u8>, u16);

fn frame(message: u16, body: &[u8]) -> Vec<u8> {
    let mut builder = FrameBuilder::new();
    builder.encode_field(message, body);
    builder.build()
}

/// The same request with its last body byte missing.
fn truncated(request: &[u8]) -> Vec<u8> {
    let (message, body) = FrameParser::new(request).next_field().expect("field");
    frame(message, &body[..body.len() - 1])
}

/// The same request with one byte too many.
fn trailing(request: &[u8]) -> Vec<u8> {
    let (message, mut body) = FrameParser::new(request).next_field().expect("field");
    body.push(0);
    frame(message, &body)
}

/// A request made of a route followed by `rest`.
fn route_request(message: u16, route: &str, rest: &[u8]) -> Vec<u8> {
    let mut body = u32::try_from(route.len()).unwrap().to_be_bytes().to_vec();
    body.extend_from_slice(route.as_bytes());
    body.extend_from_slice(rest);
    frame(message, &body)
}

async fn connect(server: &TestServer, auth_required: bool) -> TestClient {
    let mut client = TestClient::new(server.tcp_addr).await.expect("connect");
    let token = if auth_required {
        generate_test_jwt("acme")
    } else {
        String::new()
    };
    client
        .send_frame(&build_connect_frame("", &token))
        .await
        .expect("send CONNECT");
    client
}

async fn answered_code(client: &mut TestClient, request: &[u8]) -> Result<u16, String> {
    let answer = client
        .request(request, 2_000)
        .await
        .map_err(|error| error.to_string())?;
    let (header, body) = decode_message(&answer, u32::MAX).expect("answer frame");
    let body = match header.message_type {
        303 => parse_rpc_response_delivery(&answer)?.body,
        _ => body.to_vec(),
    };
    error_codes::decode_error_body(&body).map(|(code, _)| code)
}

/// Sends every case on one connection per authentication mode and returns the
/// cases that did not get their documented answer.
async fn wrong_answers(cases: &[Case]) -> Vec<String> {
    let mut wrong = Vec::new();
    for auth_required in [false, true] {
        let server = TestServer::start_with_auth(auth_required)
            .await
            .expect("start server");
        let mut client = connect(&server, auth_required).await;
        for (name, request, documented) in cases {
            let code = answered_code(&mut client, request).await;
            if code != Ok(*documented) {
                wrong.push(format!(
                    "auth={auth_required} {name}: {code:?}, documented {documented}"
                ));
                client = connect(&server, auth_required).await;
            }
        }
        let healthy = build_queue_enqueue("queue://acme/jobs/emails", b"x");
        let reply = client.request(&healthy, 2_000).await.expect("still usable");
        assert_eq!(parse_queue_response(&reply).1, 0, "auth={auth_required}");
    }
    wrong
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_schedule_requests_with_their_documented_code() {
    // Arrange
    let cron = "0 0 * * *";
    let create = build_schedule_create("schedule://acme/jobs/a/run", cron, b"x");
    let batch = |routes: [&str; 2]| {
        build_schedule_create_batch(&routes.map(|route| (route, cron, b"x".as_slice())))
    };
    let partial_wildcard = "schedule://acme/jobs/n*/run";
    let cases = [
        (
            "CREATE with a notice:// route",
            build_schedule_create("notice://acme/jobs/a/run", cron, b"x"),
            schedule::ERR_INVALID_TARGET,
        ),
        (
            "CREATE truncated",
            truncated(&create),
            schedule::ERR_BAD_REQUEST,
        ),
        (
            "CREATE with a trailing byte",
            trailing(&create),
            schedule::ERR_BAD_REQUEST,
        ),
        (
            "CANCEL with three segments",
            build_schedule_cancel("schedule://acme/jobs/a"),
            schedule::ERR_INVALID_TARGET,
        ),
        ("CANCEL empty", frame(701, &[]), schedule::ERR_BAD_REQUEST),
        (
            "CREATE_BATCH with one kv:// route",
            batch(["schedule://acme/jobs/a/run", "kv://acme/jobs/b/run"]),
            schedule::ERR_INVALID_TARGET,
        ),
        (
            "CREATE_BATCH truncated",
            truncated(&batch(["schedule://acme/jobs/a/run"; 2])),
            schedule::ERR_BAD_REQUEST,
        ),
        (
            "CREATE_BATCH empty",
            frame(706, &[]),
            schedule::ERR_BAD_REQUEST,
        ),
        (
            "SUBSCRIBE with a partial wildcard",
            build_schedule_subscribe(partial_wildcard),
            schedule::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "UNSUBSCRIBE with a partial wildcard",
            build_schedule_unsubscribe(partial_wildcard),
            schedule::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "SUBSCRIBE truncated",
            truncated(&build_schedule_subscribe("schedule://acme/jobs/*/run")),
            schedule::ERR_BAD_REQUEST,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_notice_requests_with_their_documented_code() {
    // Arrange
    let cases = [
        (
            "PUBLISH with a kv:// route",
            build_notice_publish("kv://acme/events", "", b"x"),
            notice::ERR_INVALID_ROUTE,
        ),
        (
            "SUBSCRIBE with a partial wildcard",
            build_notice_subscribe("notice://acme/ord*ers/new"),
            notice::ERR_INVALID_PATTERN,
        ),
        (
            "SUBSCRIBE with an empty pattern",
            build_notice_subscribe(""),
            notice::ERR_INVALID_PATTERN,
        ),
        (
            "SUBSCRIBE with a kv:// pattern",
            build_notice_subscribe("kv://acme/events"),
            notice::ERR_INVALID_PATTERN,
        ),
        (
            "SUBSCRIBE truncated",
            truncated(&build_notice_subscribe("notice://acme/events")),
            notice::ERR_BAD_REQUEST,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_close_for_an_undecodable_publish_only_when_authentication_is_required() {
    // Arrange
    let whole = build_notice_publish("notice://acme/events", "", b"xy");
    let (message, body) = FrameParser::new(&whole).next_field().expect("field");
    // A PUBLISH that does not ask for an ACK must not carry a correlation.
    let mut publish = FrameBuilder::new().with_correlation(0);
    publish.encode_field(message, &body[..body.len() - 1]);
    let publish = publish.build();
    let mut answers = Vec::new();

    // Act
    for auth_required in [false, true] {
        let server = TestServer::start_with_auth(auth_required)
            .await
            .expect("start server");
        let mut client = connect(&server, auth_required).await;
        let code = answered_code(&mut client, &publish).await;
        let enqueue = build_queue_enqueue("queue://acme/jobs/emails", b"x");
        let usable = client.request(&enqueue, 2_000).await.is_ok();
        answers.push((code.ok(), usable));
    }

    // Assert
    assert_eq!(
        answers,
        [(Some(notice::ERR_BAD_REQUEST), true), (None, false)],
        "(code, still usable) without and with authentication"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_stream_requests_with_their_documented_code() {
    // Arrange
    let begin = build_stream_begin("stream://acme/events/orders");
    let drop_scope = |selector: &str, mode: &[u8]| route_request(610, selector, mode);
    let partial_wildcard = "stream://acme/ev*/orders";
    let cases = [
        (
            "BEGIN with two segments",
            build_stream_begin("stream://acme/events"),
            stream::ERR_INVALID_ROUTE,
        ),
        (
            "BEGIN with an empty segment",
            build_stream_begin("stream://acme//orders"),
            stream::ERR_INVALID_ROUTE,
        ),
        (
            "BEGIN with a notice:// route",
            build_stream_begin("notice://acme/events/orders"),
            stream::ERR_INVALID_ROUTE,
        ),
        (
            "BEGIN truncated",
            truncated(&begin),
            stream::ERR_BAD_REQUEST,
        ),
        (
            "BEGIN with a trailing byte",
            trailing(&begin),
            stream::ERR_BAD_REQUEST,
        ),
        (
            "DROP without a mode",
            drop_scope("stream://acme/*", &[]),
            stream::ERR_BAD_REQUEST,
        ),
        (
            "DROP with mode 9",
            drop_scope("stream://acme/events/orders", &[9]),
            stream::ERR_BAD_REQUEST,
        ),
        (
            "DROP of an unsupported scope",
            drop_scope("stream://acme/*/orders", &[1]),
            stream::ERR_INVALID_ROUTE,
        ),
        (
            "DROP of a ** scope",
            drop_scope("stream://acme/**", &[1]),
            stream::ERR_INVALID_ROUTE,
        ),
        (
            "READ with a partial wildcard",
            build_stream_read(partial_wildcard, 0),
            stream::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "GET_METADATA with a kv:// route",
            build_stream_get_metadata("kv://acme/events/orders"),
            stream::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "SUBSCRIBE with a partial wildcard",
            build_stream_subscribe(partial_wildcard),
            stream::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "UNSUBSCRIBE with a partial wildcard",
            build_stream_unsubscribe(partial_wildcard),
            stream::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_queue_requests_with_their_documented_code() {
    // Arrange
    let enqueue = [0, 0, 0, 1, b'x', 0];
    let reserve = [0, 0, 0, 0, 0, 0, 0, 30, 0, 0];
    let token = [0; 16];
    let bad_request = queue::ERR_BAD_REQUEST;
    let bad_pattern = queue::ERR_INVALID_SUBSCRIPTION_PATTERN;
    let cases = [
        (
            "ENQUEUE with two segments",
            route_request(200, "queue://acme/jobs", &enqueue),
            bad_request,
        ),
        (
            "ENQUEUE with an empty segment",
            route_request(200, "queue://acme//emails", &enqueue),
            bad_request,
        ),
        (
            "ENQUEUE with four segments",
            route_request(200, "queue://acme/jobs/emails/send", &enqueue),
            bad_request,
        ),
        (
            "ENQUEUE with a notice:// route",
            route_request(200, "notice://acme/jobs/emails", &enqueue),
            bad_request,
        ),
        (
            "ENQUEUE with a wildcard",
            route_request(200, "queue://acme/jobs/*", &enqueue),
            bad_request,
        ),
        ("ENQUEUE empty", frame(200, &[]), bad_request),
        (
            "ENQUEUE with a truncated body",
            route_request(200, "queue://acme/jobs/emails", &[0, 0, 0, 9]),
            bad_request,
        ),
        (
            "RESERVE with two segments",
            route_request(202, "queue://acme/jobs", &reserve),
            bad_request,
        ),
        (
            "RESERVE with a partial wildcard",
            route_request(202, "queue://acme/jobs/e*", &reserve),
            bad_request,
        ),
        (
            "COMPLETE with two segments",
            route_request(204, "queue://acme/jobs", &token),
            bad_request,
        ),
        (
            "SUBSCRIBE with a partial wildcard",
            build_queue_watch("queue://acme/jobs/e*"),
            bad_pattern,
        ),
        (
            "SUBSCRIBE with an empty segment",
            build_queue_watch("queue://acme//emails"),
            bad_pattern,
        ),
        (
            "SUBSCRIBE with a notice:// pattern",
            build_queue_watch("notice://acme/jobs/emails"),
            bad_pattern,
        ),
        (
            "SUBSCRIBE truncated",
            truncated(&build_queue_watch("queue://acme/jobs/*")),
            bad_pattern,
        ),
        (
            "SUBSCRIBE with a trailing byte",
            trailing(&build_queue_watch("queue://acme/jobs/*")),
            bad_pattern,
        ),
        (
            "UNSUBSCRIBE with a partial wildcard",
            build_queue_unwatch("queue://acme/jobs/e*"),
            bad_pattern,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_rpc_requests_with_their_documented_code() {
    // Arrange
    let call = |route: &str| build_rpc_request(route, "", b"");
    let partial_wildcard = "rpc://acme/service/for*bidden";
    let cases = [
        (
            "call with an empty segment",
            call("rpc://acme//b/c"),
            rpc::ERR_INVALID_ROUTE,
        ),
        (
            "call with a wildcard",
            call("rpc://acme/*/c"),
            rpc::ERR_INVALID_ROUTE,
        ),
        (
            "call with a queue:// route",
            call("queue://acme/b/c"),
            rpc::ERR_INVALID_ROUTE,
        ),
        (
            "call with an RPC:// route",
            call("RPC://acme/b/c"),
            rpc::ERR_INVALID_ROUTE,
        ),
        (
            "call truncated",
            truncated(&call("rpc://acme/b/c")),
            rpc::ERR_BAD_REQUEST,
        ),
        (
            "SUBSCRIBE with a partial wildcard",
            build_rpc_subscribe(partial_wildcard),
            rpc::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "SUBSCRIBE truncated",
            truncated(&build_rpc_subscribe("rpc://acme/b/c")),
            rpc::ERR_BAD_REQUEST,
        ),
        (
            "UNSUBSCRIBE with a partial wildcard",
            build_rpc_unsubscribe(partial_wildcard),
            rpc::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_kv_requests_with_their_documented_code() {
    // Arrange
    let partial_wildcard = "kv://acme/app/us*ers";
    let cases = [
        (
            "SUBSCRIBE with a partial wildcard",
            build_kv_subscribe(partial_wildcard),
            kv::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "SUBSCRIBE truncated",
            truncated(&build_kv_subscribe("kv://acme/app/users")),
            kv::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "UNSUBSCRIBE with a partial wildcard",
            build_kv_unsubscribe(partial_wildcard),
            kv::ERR_INVALID_SUBSCRIPTION_PATTERN,
        ),
        (
            "DROP of a ** scope",
            route_request(112, "kv://acme/**", &[1]),
            kv::ERR_INVALID_ROUTE,
        ),
        (
            "DROP without a mode",
            route_request(112, "kv://acme/*", &[]),
            kv::ERR_BAD_REQUEST,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn should_answer_malformed_lease_requests_with_their_documented_code() {
    // Arrange
    let cases = [
        (
            "QUERY with a kv:// route",
            build_lease_query("kv://acme/locks/a"),
            lease::ERR_BAD_REQUEST,
        ),
        (
            "SUBSCRIBE with a partial wildcard",
            build_lease_subscribe("lease://acme/locks/a*"),
            lease::ERR_INVALID_PATTERN,
        ),
        (
            "SUBSCRIBE truncated",
            truncated(&build_lease_subscribe("lease://acme/locks/a")),
            lease::ERR_BAD_REQUEST,
        ),
        (
            "LIST with a kv:// selector",
            build_lease_list("kv://acme/locks/a", 10),
            lease::ERR_INVALID_PATTERN,
        ),
    ];

    // Act
    let wrong = wrong_answers(&cases).await;

    // Assert
    assert_eq!(wrong, Vec::<String>::new());
}
