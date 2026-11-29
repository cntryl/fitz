use super::*;
use fitz_core::protocol::error_codes::{decode_error_body, stream::ERR_INVALID_ROUTE};

fn pattern_head(context: &TestContext, route: &str) -> (u8, u64) {
    let data = context
        .sink
        .encode_metadata_response_data_for_tests(context.family, &Route::new(route))
        .expect("pattern metadata");
    let mut decoder = fitz_core::protocol::payload_codec::PayloadDecoder::new(&data);
    let scope = decoder.get_u8().expect("scope");
    let next_offset = decoder.get_u64().expect("next offset");
    assert!(decoder.is_complete(), "pattern head has no trailing bytes");
    (scope, next_offset)
}

#[test]
fn should_return_the_next_area_offset_for_an_area_pattern() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, "stream://heads/orders/a", 3, b"event");
    seed_committed_stream_route(&context, "stream://heads/orders/b", 2, b"event");
    seed_committed_stream_route(&context, "stream://heads/other/c", 4, b"event");

    // Act
    let head = pattern_head(&context, "stream://heads/orders/*");

    // Assert
    assert_eq!(head, (1, 5));
}

#[test]
fn should_return_the_next_realm_offset_for_each_realm_pattern_spelling() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, "stream://heads/orders/a", 3, b"event");
    seed_committed_stream_route(&context, "stream://heads/other/c", 4, b"event");
    seed_committed_stream_route(&context, "stream://elsewhere/orders/a", 2, b"event");

    // Act
    let heads =
        ["stream://heads/*/*", "stream://heads/**"].map(|route| pattern_head(&context, route));

    // Assert
    assert_eq!(heads, [(2, 7), (2, 7)]);
}

#[test]
fn should_return_a_zero_head_for_an_empty_area() {
    // Arrange
    let context = setup_test_context();

    // Act
    let head = pattern_head(&context, "stream://heads/empty/*");

    // Assert
    assert_eq!(head, (1, 0));
}

#[test]
fn should_match_the_area_head_to_the_last_read_area_offset() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, "stream://heads/orders/a", 2, b"event");
    seed_committed_stream_route(&context, "stream://heads/orders/b", 1, b"event");
    let last_area_offset = context
        .sink
        .read_area_records_for_tests(context.family, "heads", "orders", 0, 100)
        .expect("read area")
        .iter()
        .filter_map(|item| match item {
            crate::domain::StreamReadItem::Event(event) => event.area_offset,
            _ => None,
        })
        .max()
        .expect("area events");

    // Act
    let head = pattern_head(&context, "stream://heads/orders/*");

    // Assert
    assert_eq!(head.1, last_area_offset + 1);
}

#[test]
fn should_reject_metadata_for_unsupported_wildcard_shapes() {
    // Arrange
    let context = setup_test_context();
    let routes = [
        "stream://heads/*/orders",
        "stream://*/orders/a",
        "stream://*/orders/*",
        "stream://*/*/a",
        "stream://*/*/*",
        "stream://**",
    ];

    // Act
    let codes = routes.map(|route| {
        let (msg_type, payload) =
            extract_single_tlv_field(&crate::testkit::build_stream_get_metadata(route));
        let response = request(&context, route, msg_type, payload);
        assert_eq!(response[0], 1, "{route} must fail");
        decode_error_body(&response).expect("error body").0
    });

    // Assert
    assert_eq!(codes, [ERR_INVALID_ROUTE; 6]);
}
