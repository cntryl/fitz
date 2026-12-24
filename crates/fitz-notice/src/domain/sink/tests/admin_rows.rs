//! What the admin read model says about each subscription while it lives.

use super::fixture::{wait_until, Fixture, ROUTE};
use super::*;

fn row(fixture: &Fixture, subscription_id: u64) -> AdminNoticeSubscription {
    let rows = fixture.admin.notice_subscriptions(None, None);
    let row = rows
        .into_iter()
        .find(|row| row.subscription_id == subscription_id);
    row.expect("subscription row")
}

#[test]
fn should_keep_the_creation_time_while_a_subscription_exists() {
    // Arrange
    let fixture = Fixture::new();
    let (_inbox, id) = fixture.subscribe(7, ROUTE);
    let created_at = row(&fixture, id).created_at;
    std::thread::sleep(Duration::from_millis(5));

    // Act
    fixture.publish(ROUTE, b"event");
    let (_inbox, duplicate_id) = fixture.subscribe(7, ROUTE);
    let (_other, other_id) = fixture.subscribe(8, ROUTE);
    fixture.sink.unsubscribe_all_for_session(8).expect("leave");

    // Assert
    assert_eq!(duplicate_id, id);
    assert_ne!(other_id, id);
    assert_eq!(row(&fixture, id).created_at, created_at);
}

#[test]
fn should_count_only_the_notifications_that_a_subscription_received() {
    // Arrange
    let fixture = Fixture::new();
    let (inbox, id) = fixture.subscribe(7, ROUTE);
    let (_inbox, wildcard_id) = fixture.subscribe(7, "notice://acme/app/*");
    let (_gone, gone_id) = fixture.subscribe(8, ROUTE);
    fixture.connect(7, inbox.clone());
    fixture.connect(8, Arc::new(FailingSink));

    // Act
    for route in [ROUTE, ROUTE, ROUTE, "notice://acme/app/other"] {
        fixture.publish(route, b"event");
    }
    for _ in 0..7 {
        let received = inbox.receiver().recv_timeout(Duration::from_secs(10));
        received.expect("notification");
    }
    wait_until("the failed deliveries", || fixture.dropped() == 3);
    wait_until("the last count", || {
        row(&fixture, wildcard_id).notifications_received == 4
    });

    // Assert
    assert_eq!(row(&fixture, id).notifications_received, 3);
    assert_eq!(row(&fixture, gone_id).notifications_received, 0);
}

#[test]
fn should_show_each_change_right_after_it_happened() {
    // Arrange
    let fixture = Fixture::new();
    let view = || {
        let routes = fixture.admin.notice_routes(None);
        let routes = routes
            .iter()
            .map(|route| (route.subscribers, route.publishes_total));
        let subscriptions = fixture.admin.notice_subscriptions(None, None).len();
        (subscriptions, routes.collect::<Vec<_>>())
    };

    // Act
    let (_first, first_id) = fixture.subscribe(7, ROUTE);
    let _second = fixture.subscribe(8, ROUTE);
    let subscribed = view();
    let answer = fixture.publish_acknowledged(ROUTE, b"event");
    answer.expect("publish");
    let published = view();
    let unsubscribe = encode_notice_unsubscribe(first_id);
    let _ = fixture.request(7, 502, unsubscribe);
    let unsubscribed = view();
    fixture.sink.unsubscribe_all_for_session(8).expect("leave");
    let left = view();
    let _third = fixture.subscribe(9, ROUTE);
    let subscribed_again = view();

    // Assert
    assert_eq!(subscribed, (2, vec![(2, 0)]));
    assert_eq!(published, (2, vec![(2, 1)]));
    assert_eq!(unsubscribed, (1, vec![(1, 1)]));
    assert_eq!(left, (0, vec![]));
    assert_eq!(subscribed_again, (1, vec![(1, 0)]));
}

#[test]
fn should_withdraw_the_subscriptions_of_a_failed_family() {
    // Arrange
    let mut fixture = Fixture::new();
    let _failed = fixture.subscribe(7, ROUTE);
    fixture.family = RouteFamily::new(2);
    let (_healthy, healthy_id) = fixture.subscribe(8, ROUTE);
    let failed_family = RouteFamily::new(1);

    // Act
    fixture.sink.panic_family_for_tests(failed_family);
    wait_until("the family to fail", || {
        !fixture.sink.is_family_running(failed_family)
    });

    // Assert
    let rows = fixture.admin.notice_subscriptions(None, None);
    let ids = rows.iter().map(|row| row.subscription_id);
    assert_eq!(ids.collect::<Vec<_>>(), [healthy_id]);
    assert_eq!(fixture.admin.notice_routes(None).len(), 1);
    assert_eq!(fixture.admin.failed_families(), [1]);
    let gauge = crate::domain::metrics::METRIC_SUBSCRIPTIONS_GAUGE;
    assert_eq!(fixture.metrics.gauge_get(gauge), 1);
}

#[test]
fn should_list_a_short_wildcard_pattern_under_its_realm() {
    // Arrange
    let fixture = Fixture::new();
    let (_inbox, _id) = fixture.subscribe(7, "notice://acme/**");
    fixture.publish(ROUTE, b"event");

    // Act
    let routes = fixture.admin.notice_routes(Some("acme"));

    // Assert
    assert_eq!(routes.len(), 1);
}

#[test]
fn should_list_a_wildcard_realm_subscription_under_any_realm() {
    // Arrange
    let fixture = Fixture::new();
    let (_inbox, id) = fixture.subscribe(7, "notice://*/app/events");

    // Act
    let rows = fixture.admin.notice_subscriptions(Some("acme"), None);

    // Assert
    let ids: Vec<_> = rows.iter().map(|row| row.subscription_id).collect();
    assert_eq!(ids, [id]);
}

#[test]
fn should_leave_another_realm_out_of_a_realm_filter() {
    // Arrange
    let fixture = Fixture::new();
    let (_inbox, _id) = fixture.subscribe(7, "notice://other/**");

    // Act
    let rows = fixture.admin.notice_subscriptions(Some("acme"), None);

    // Assert
    assert!(rows.is_empty());
}
