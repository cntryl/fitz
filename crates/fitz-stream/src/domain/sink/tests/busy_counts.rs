//! A family that does not answer must not be counted as empty.

use super::*;

#[test]
fn should_not_report_zero_subscriptions_when_a_family_does_not_answer() {
    // Arrange
    let context = setup_test_context();
    let route = "stream://acme/events/orders";
    let (msg_type, payload) = extract_single_tlv_field(&build_stream_subscribe(route));
    request(&context, route, msg_type, payload);
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    context
        .sink
        .block_family_actor_for_tests(context.family, entered_tx, release_rx);
    entered_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("the family actor should block");

    // Act
    let while_blocked = context.sink.subscription_count();
    release_tx.send(()).expect("release the family actor");

    // Assert
    assert_eq!(while_blocked, 1);
}
