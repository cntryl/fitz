use super::*;

#[test]
fn should_count_only_the_selected_family_for_a_wildcard_realm_notice_subscription() {
    // Arrange
    let runtime = snapshot_runtime();
    let subscription = |family, subscription_id| {
        NoticeSubscription::snapshot(
            family,
            subscription_id,
            42,
            "*",
            "notice://*/events/orders".to_string(),
            "2026-07-31T12:00:00Z",
        )
    };
    runtime
        .admin_read_model()
        .replace_notice_subscriptions(vec![subscription(1, 7), subscription(2, 8)]);
    let path = ResourcePath {
        realm: "prod",
        area: "events",
        resource: "orders",
    };

    // Act
    let detail = notice_detail(&runtime, &path, Some(1));

    // Assert
    assert_eq!(detail.subscriptions_active, 1);
}
