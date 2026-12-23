use super::*;
use hyper::StatusCode;

/// A runtime whose Notice families 1 and 2 are live, with no subscriptions.
fn notice_runtime() -> (Arc<Runtime>, NoticeDomain) {
    let runtime = snapshot_runtime();
    let families = [1, 2].map(crate::runtime::routing::RouteFamily::new);
    let notice = NoticeDomain::new_with_families(
        Arc::new(Router::new()),
        runtime.admin_read_model().notice.clone(),
        &families,
    );
    (runtime, notice)
}

/// The status of each family-scoped Notice view, and of the one over all families.
fn view_statuses(runtime: &Runtime) -> [StatusCode; 4] {
    let path = ResourcePath {
        realm: "prod",
        area: "events",
        resource: "orders",
    };
    [
        notice_subscriptions_for_resource(runtime, &path, Some(1)),
        notice_delivery_observations(runtime, 1, None, None, None, None, 10),
        notice_events_for_resource(runtime, &path, Some(1), 10),
        notice_subscriptions_for_resource(runtime, &path, None),
    ]
    .map(|response| response.status())
}

#[tokio::test]
async fn should_say_that_a_notice_family_has_failed_instead_of_listing_nobody() {
    // Arrange
    let (runtime, notice) = notice_runtime();
    let while_healthy = view_statuses(&runtime);

    // Act
    notice.panic_actor_for_failpoint();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !runtime.admin_read_model().notice_family_failed(1) {
        assert!(std::time::Instant::now() < deadline, "family did not fail");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let after_failure = view_statuses(&runtime);
    let response = notice_delivery_observations(&runtime, 1, None, None, None, None, 10);
    let body = crate::testkit::body::to_bytes(response.into_body())
        .await
        .expect("body");

    // Assert
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    assert_eq!(while_healthy, [StatusCode::OK; 4]);
    assert_eq!(
        after_failure,
        [unavailable, unavailable, unavailable, StatusCode::OK]
    );
    assert!(String::from_utf8_lossy(&body).contains("Notice family 1 has failed"));
}
