use super::*;
use fitz_core::testkit::observed_activity;

#[test]
fn should_count_committed_events_across_streams_in_one_family() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, "stream://alpha/events/orders", 3, b"one");

    // Act
    seed_committed_stream_route(&context, "stream://beta/events/orders", 2, b"two");

    // Assert
    let activity = &context.admin_read_model.activity;
    assert_eq!(observed_activity(activity, context.family), Some([5, 0]));
    assert_eq!(
        observed_activity(activity, RouteFamily::new(2)),
        Some([0, 0])
    );
}

#[test]
fn should_count_only_records_returned_by_each_read_including_replay() {
    // Arrange
    let context = setup_test_context();
    let route = "stream://alpha/events/orders";
    seed_committed_stream_route(&context, route, 5, b"one");
    stream_read_response(&context, route, 0, 4);
    stream_read_response(&context, route, 5, 4);

    // Act
    stream_read_response(&context, route, 0, 2);

    // Assert
    assert_eq!(
        observed_activity(&context.admin_read_model.activity, context.family),
        Some([5, 6])
    );
}

#[test]
fn should_exclude_a_read_when_the_reply_has_no_recipient() {
    // Arrange
    let context = setup_test_context();
    let route = "stream://alpha/events/orders";
    seed_committed_stream_route(&context, route, 1, b"one");
    let frame = build_stream_read(route, 0);
    let (msg_type, payload) = extract_single_tlv_field(&frame);
    let absent = RouteAddress::new(context.family, Route::new("inbox://session/99"));

    // Act
    route_frame(
        context.router.as_ref(),
        &absent,
        route,
        99,
        ChannelId::Pub,
        msg_type,
        payload,
        context.family,
    )
    .unwrap();

    // Assert
    assert_eq!(
        observed_activity(&context.admin_read_model.activity, context.family),
        Some([1, 0])
    );
}
