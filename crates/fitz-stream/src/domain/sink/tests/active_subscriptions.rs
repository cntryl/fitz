//! Stream subscription inventory projection and cleanup behavior.

use super::*;

#[test]
fn should_project_stream_subscription_lifecycle() {
    // Arrange
    let context = setup_test_context();
    let known_route = "stream://bench/events/orders";
    let exact_only_route = "stream://bench/events/empty";
    seed_committed_stream_route(&context, known_route, 1, b"persisted");
    for route in [known_route, "stream://bench/events/*", exact_only_route] {
        let frame = build_stream_subscribe(route);
        let (message_type, payload) = extract_single_tlv_field(&frame);
        let _response = request(&context, route, message_type, payload);
    }

    // Act
    context.sink.refresh_admin_snapshot_if_dirty();
    let before_cleanup = context.admin_read_model.streams(None);
    let unsubscribe_frame = crate::testkit::build_stream_unsubscribe(exact_only_route);
    let (message_type, payload) = extract_single_tlv_field(&unsubscribe_frame);
    let _response = request(&context, exact_only_route, message_type, payload);
    context.sink.refresh_admin_snapshot_if_dirty();
    let after_unsubscribe = context.admin_read_model.streams(None);
    context
        .sink
        .deliver(Envelope::new(
            RouteAddress::new(context.family, Route::new(known_route)),
            fitz_core::runtime::SessionCleanup {
                session_id: TEST_CLIENT_SESSION_ID,
            },
        ))
        .expect("deliver session cleanup");
    context.sink.refresh_admin_snapshot_if_dirty();
    let after_cleanup = context.admin_read_model.streams(None);

    // Assert
    let orders = before_cleanup
        .iter()
        .find(|stream| stream.resource == "orders")
        .expect("committed resource row");
    let empty = before_cleanup
        .iter()
        .find(|stream| stream.resource == "empty")
        .expect("exact subscription-only row");
    assert_eq!(orders.subscriptions_active, 2);
    assert_eq!(empty.subscriptions_active, 2);
    assert_eq!(empty.committed_event_count, 0);
    assert_eq!(before_cleanup.len(), 2);
    assert!(!before_cleanup
        .iter()
        .any(|stream| stream.resource == "other"));
    assert_eq!(after_unsubscribe.len(), 1);
    assert_eq!(after_unsubscribe[0].subscriptions_active, 2);
    assert_eq!(after_cleanup.len(), 1);
    assert_eq!(after_cleanup[0].subscriptions_active, 0);
}

#[test]
fn should_include_only_matching_live_activity_in_scoped_stream_resources() {
    // Arrange
    let context = setup_test_context();
    let persisted = "stream://bench/events/orders";
    seed_committed_stream_route(&context, persisted, 1, b"persisted");
    for route in [
        persisted,
        "stream://bench/events/*",
        "stream://*/events/*",
        "stream://bench/events/empty",
        "stream://bench/other/excluded",
    ] {
        let frame = build_stream_subscribe(route);
        let (message_type, payload) = extract_single_tlv_field(&frame);
        let _response = request(&context, route, message_type, payload);
    }

    // Act
    let streams = context
        .sink
        .admin_area_resources(Some(context.family), "bench", "events")
        .unwrap();

    // Assert
    assert_eq!(streams.len(), 2);
    let orders = streams.iter().find(|row| row.resource == "orders").unwrap();
    assert_eq!(orders.committed_event_count, 1);
    assert_eq!(orders.subscriptions_active, 3);
    let empty = streams.iter().find(|row| row.resource == "empty").unwrap();
    assert_eq!(empty.committed_event_count, 0);
    assert_eq!(empty.subscriptions_active, 3);
}

#[test]
fn should_report_subscription_only_groups_from_exact_selectors() {
    // Arrange
    let context = setup_test_context();
    for route in [
        "stream://bench/live/empty",
        "stream://bench/other/*",
        "stream://outside/live/empty",
    ] {
        let frame = build_stream_subscribe(route);
        let (message_type, payload) = extract_single_tlv_field(&frame);
        let _response = request(&context, route, message_type, payload);
    }

    // Act
    let groups = context
        .sink
        .admin_inventory_groups(Some(context.family), Some("bench"))
        .unwrap();

    // Assert
    assert_eq!(groups, ["live"]);
}

#[test]
fn should_require_a_committed_stream_or_exact_subscription_for_a_known_resource() {
    // Arrange
    let context = setup_test_context();
    for route in ["stream://bench/events/*", "stream://bench/events/empty"] {
        let frame = build_stream_subscribe(route);
        let (message_type, payload) = extract_single_tlv_field(&frame);
        let _response = request(&context, route, message_type, payload);
    }

    // Act
    let exact = context
        .sink
        .admin_find_resource(Some(context.family), "bench", "events", "empty")
        .unwrap();
    let missing = context
        .sink
        .admin_find_resource(Some(context.family), "bench", "events", "missing")
        .unwrap();

    // Assert
    assert_eq!(exact.unwrap().subscriptions_active, 2);
    assert!(missing.is_none());
}

#[test]
fn should_read_scoped_stream_watermark_while_family_actor_is_blocked() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, "stream://bench/events/orders", 2, b"event");
    seed_committed_stream_route(
        &context,
        "stream://bench/events-archive/orders",
        1,
        b"event",
    );
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    let family = context.family;
    context
        .sink
        .block_family_actor_for_tests(family, entered_tx, release_rx);
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let sink = context.sink.clone();
    let (result_tx, result_rx) = crossbeam_channel::bounded(1);

    // Act
    let read = std::thread::spawn(move || {
        let _ = result_tx.send(sink.admin_area_watermark_detail(Some(family), "bench", "events"));
    });
    let result = result_rx.recv_timeout(Duration::from_millis(500));
    release_tx.send(()).unwrap();
    read.join().unwrap();

    // Assert
    let area = result
        .expect("watermark read waited for the Stream family actor")
        .unwrap();
    assert_eq!(area.resource_count, 1);
    assert_eq!(area.family_watermarks[0].watermark, 1);
}
