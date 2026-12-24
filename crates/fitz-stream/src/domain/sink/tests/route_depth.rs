//! BEGIN, LAST and READ accept the same routes for one resource.

use super::*;
use fitz_core::protocol::error_codes::{decode_wire_error, stream};

const NOT_ONE_RESOURCE: [&str; 4] = [
    "stream://acme/orders/2026/east",
    "stream://acme/orders/2026/append",
    "stream://acme/orders",
    "acme/orders/2026",
];

fn error_code(context: &TestContext, route: &str, frame: &[u8]) -> Option<u16> {
    let (msg_type, payload) = extract_single_tlv_field(frame);
    let response = request(context, "stream://acme/orders/2026", msg_type, payload);
    assert!(!response.is_empty(), "no answer for {route}");
    decode_wire_error(&response).ok().map(|error| error.code)
}

#[test]
fn should_refuse_a_route_that_does_not_name_one_resource() {
    // Arrange
    let context = setup_test_context();

    // Act
    let answers = NOT_ONE_RESOURCE.map(|route| {
        [
            build_stream_begin(route),
            crate::testkit::build_stream_last(route),
            build_stream_read(route, 0),
        ]
        .map(|frame| error_code(&context, route, &frame))
    });

    // Assert
    assert_eq!(answers, [[Some(stream::ERR_INVALID_ROUTE); 3]; 4]);
}

#[test]
fn should_accept_the_same_resource_route_in_every_request() {
    // Arrange
    let context = setup_test_context();
    let route = "stream://acme/orders/2026";

    // Act
    let answers = [
        build_stream_begin(route),
        crate::testkit::build_stream_last(route),
        build_stream_read(route, 0),
    ]
    .map(|frame| error_code(&context, route, &frame));

    // Assert
    assert_eq!(answers, [None; 3]);
}
