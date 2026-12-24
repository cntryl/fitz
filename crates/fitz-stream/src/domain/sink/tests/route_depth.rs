//! Which routes each request accepts, and how it refuses the others.

use super::*;
use fitz_core::protocol::error_codes::{decode_wire_error, stream};
use fitz_core::protocol::wire2::envelope::Effect;

const RESOURCE: &str = "stream://acme/app/users";
const MALFORMED: [&str; 7] = [
    "acme/app/users",
    "stream://acme/app",
    "stream://acme/app/users/archive",
    "stream://acme/app/users/archive/2026",
    "stream://acme/app/users/",
    "stream:///acme/app/users",
    "stream://acme/app/us*rs",
];
const SELECTORS: [&str; 9] = [
    "stream://acme/app/*",
    "stream://acme/*/users",
    "stream://acme/*/*",
    "stream://acme/**",
    "stream://*/app/*",
    "stream://*/*/users",
    "stream://*/*/*",
    "stream://**",
    "stream://*/app/users",
];

type Outcome = Result<Bytes, (u16, Effect)>;
type BuildFrame = fn(&str) -> Vec<u8>;

fn send(context: &TestContext, frame: &[u8]) -> Outcome {
    let (msg_type, payload) = extract_single_tlv_field(frame);
    let response = request(context, RESOURCE, msg_type, payload);
    assert!(!response.is_empty(), "no answer");
    match decode_wire_error(&response) {
        Ok(error) => Err((error.code, error.effect)),
        Err(_) => Ok(response),
    }
}

/// The routes that `build` does not get `expected` for.
fn unexpected<'a>(
    context: &TestContext,
    routes: &[&'a str],
    build: BuildFrame,
    expected: u16,
) -> Vec<(&'a str, Outcome)> {
    routes
        .iter()
        .map(|route| (*route, send(context, &build(route))))
        .filter(|(_, outcome)| *outcome != Err((expected, Effect::NotApplied)))
        .collect()
}

fn build_read(route: &str) -> Vec<u8> {
    build_stream_read(route, 0)
}

#[test]
fn should_refuse_to_begin_on_a_route_that_does_not_name_one_resource() {
    // Arrange
    let context = setup_test_context();
    let reserved = ["stream://acme/__realm__/users"];

    let routes = [&MALFORMED[..], &SELECTORS[..], &reserved[..]].concat();

    // Act
    let answers = unexpected(
        &context,
        &routes,
        build_stream_begin,
        stream::ERR_INVALID_ROUTE,
    );

    // Assert
    assert_eq!(answers, []);
}

#[test]
fn should_refuse_to_drop_on_a_route_that_is_not_a_deletion_scope() {
    // Arrange
    let context = setup_test_context();
    let shapes = [
        "stream://acme/app",
        "stream://acme/app/users/archive",
        "stream://acme/app/us*rs",
        "stream://acme/*/users",
        "stream://acme/**",
        "stream://*/*",
    ];
    let names = [
        "",
        "stream://acme//users",
        "stream://acme/app/a\0b",
        "stream://acme/__realm__/*",
        "queue://acme/app/users",
    ];
    let routes = [&shapes[..], &names[..]].concat();
    let build = |route: &str| crate::testkit::build_stream_drop(route, 1);

    // Act
    let answers = unexpected(&context, &routes, build, stream::ERR_INVALID_ROUTE);

    // Assert
    assert_eq!(answers, []);
}

#[test]
fn should_refuse_an_undecodable_drop_as_a_bad_request() {
    // Arrange
    let context = setup_test_context();
    let build = |route: &str| crate::testkit::build_stream_drop(route, 9);

    // Act
    let answers = unexpected(&context, &[RESOURCE], build, stream::ERR_BAD_REQUEST);

    // Assert
    assert_eq!(answers, []);
}

#[test]
fn should_leave_the_shorter_resource_free_after_refusing_a_longer_route() {
    // Arrange
    let context = setup_test_context();
    let longer = build_stream_begin("stream://acme/app/users/archive/2026");
    send(&context, &longer).expect_err("the longer route is refused");

    // Act
    let begun = send(&context, &build_stream_begin(RESOURCE));

    // Assert
    assert!(begun.is_ok(), "{begun:?}");
}

#[test]
fn should_refuse_a_malformed_selector_as_an_invalid_pattern() {
    // Arrange
    let context = setup_test_context();
    let requests: [(&str, BuildFrame); 5] = [
        ("READ", build_read),
        ("LAST", crate::testkit::build_stream_last),
        ("GET_METADATA", crate::testkit::build_stream_get_metadata),
        ("SUBSCRIBE", build_stream_subscribe),
        ("UNSUBSCRIBE", crate::testkit::build_stream_unsubscribe),
    ];

    // Act
    let answers = requests.map(|(name, build)| {
        let refused = unexpected(
            &context,
            &MALFORMED,
            build,
            stream::ERR_INVALID_SUBSCRIPTION_PATTERN,
        );
        (name, refused)
    });

    // Assert
    for (name, unexpected) in answers {
        assert_eq!(unexpected, [], "{name}");
    }
}

#[test]
fn should_refuse_a_reserved_name_as_an_invalid_route() {
    // Arrange
    let context = setup_test_context();
    let reserved = ["stream://acme/__realm__/x", "stream://acme/app/__area__"];
    let requests: [(&str, BuildFrame); 5] = [
        ("BEGIN", build_stream_begin),
        ("READ", build_read),
        ("LAST", crate::testkit::build_stream_last),
        ("GET_METADATA", crate::testkit::build_stream_get_metadata),
        ("DROP", |route| crate::testkit::build_stream_drop(route, 1)),
    ];

    // Act
    let answers = requests.map(|(name, build)| {
        let refused = unexpected(&context, &reserved, build, stream::ERR_INVALID_ROUTE);
        (name, refused)
    });

    // Assert
    for (name, unexpected) in answers {
        assert_eq!(unexpected, [], "{name}");
    }
}

#[test]
fn should_keep_answering_reads_of_every_documented_selector() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, RESOURCE, 1, b"x");

    let routes = [&[RESOURCE][..], &SELECTORS[..]].concat();

    // Act
    let records = routes.iter().map(|route| {
        let response = send(&context, &build_read(route)).expect("a documented selector");
        let data = decode_stream_success_data(&response);
        decode_stream_read_payload_with_format(&data, route.starts_with("stream://*"))
            .records
            .len()
    });

    // Assert
    assert_eq!(records.collect::<Vec<_>>(), [1; 10]);
}

#[test]
fn should_answer_last_for_selectors_without_data() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, RESOURCE, 1, b"x");
    let last = |route| send(&context, &crate::testkit::build_stream_last(route));

    // Act
    let area_or_resource_wildcards = SELECTORS[..8].iter().map(|route| last(route));
    let realm_wildcard = last(SELECTORS[8]);
    let resource = last(RESOURCE).expect("the last record");

    // Assert
    let empty = area_or_resource_wildcards.collect::<Result<Vec<_>, _>>();
    let empty = empty.expect("selectors answer success");
    assert!(empty.iter().all(|answer| *answer == empty[0]));
    assert!(empty[0].len() < resource.len());
    assert_eq!(
        realm_wildcard,
        Err((stream::ERR_INVALID_ROUTE, Effect::NotApplied))
    );
}

#[test]
fn should_refuse_metadata_of_an_unsupported_selector_as_an_invalid_route() {
    // Arrange
    let context = setup_test_context();
    let unsupported = [
        SELECTORS[1],
        SELECTORS[4],
        SELECTORS[5],
        SELECTORS[6],
        SELECTORS[8],
    ];

    // Act
    let answers = unexpected(
        &context,
        &unsupported,
        crate::testkit::build_stream_get_metadata,
        stream::ERR_INVALID_ROUTE,
    );

    // Assert
    assert_eq!(answers, []);
}
