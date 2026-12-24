//! Disconnect cleanup while a sibling route family has failed.

use super::broker::Broker;
use super::*;

const ROUTE: &str = "kv://acme/app/users";

/// Disconnect from `healthy` after `failed` has stopped, then let another
/// session write to the same resource.
fn assert_disconnect_releases_state(healthy: u32, failed: u32) {
    // Arrange
    let mut broker = Broker::new(&[1, 2], |sink| sink);
    broker.begin(healthy, 7, ROUTE, 1);
    broker
        .call(healthy, 7, 109, encode_kv_subscribe(ROUTE))
        .expect("SUBSCRIBE");
    broker.sink.fail_family_for_tests(RouteFamily::new(failed));

    // Act
    let result = broker.disconnect(healthy, 7);

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(broker.sink.active_transaction_count(), 0);
    let watches = broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(healthy), |runtime| {
            runtime.subscription_count()
        });
    assert_eq!(watches, 0);
    let written = broker.write(healthy, 8, ROUTE, b"key", b"value");
    assert!(written.is_ok(), "{written:?}");
}

#[test]
fn should_clean_up_a_session_after_an_earlier_family_has_failed() {
    assert_disconnect_releases_state(2, 1);
}

#[test]
fn should_clean_up_a_session_before_a_later_family_that_has_failed() {
    assert_disconnect_releases_state(1, 2);
}
