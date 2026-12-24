//! What the admin views say about a Notice route family that failed.

use super::collections_and_details::{
    handle_areas_collection, handle_realms_collection, handle_resource_detail,
    handle_resources_collection,
};
use crate::api::admin::list::{
    name_paged, notice_delivery_observations, notice_detail, notice_events_for_resource,
    notice_subscriptions_for_resource, ResourcePath,
};
use crate::api::admin::troubleshooting::ResourceTimeline;
use crate::api::http::Response;
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::control::admin::NoticeSubscription;
use crate::domains::notice::NoticeDomain;
use crate::runtime::routing::RouteFamily;
use crate::runtime::Router;
use hyper::StatusCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

const ORDERS: ResourcePath<'_> = ResourcePath {
    realm: "prod",
    area: "events",
    resource: "orders",
};

/// A runtime whose Notice families 1 and 2 are live, with no subscriptions.
/// Each family has a domain of its own, so that one can fail alone.
fn notice_runtime() -> (Arc<Runtime>, [NoticeDomain; 2]) {
    let model = AdminReadModel::new();
    let domains = [1, 2].map(|family| {
        let router = Arc::new(Router::new());
        let families = [RouteFamily::new(family)];
        NoticeDomain::new_with_families(router, model.notice.clone(), &families)
    });
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), model);
    (Arc::new(runtime), domains)
}

fn fail_family_1(runtime: &Runtime, domains: &[NoticeDomain; 2]) {
    domains[0].panic_actor_for_failpoint();
    let deadline = Instant::now() + Duration::from_secs(30);
    while runtime.admin_read_model().failed_notice_families(None) != [1] {
        assert!(Instant::now() < deadline, "family 1 did not fail");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The status of each Notice view of one family, or of all of them.
fn view_statuses(runtime: &Arc<Runtime>, family: Option<u64>) -> Vec<(&'static str, StatusCode)> {
    let (realm, area, resource) = (ORDERS.realm, ORDERS.area, ORDERS.resource);
    let mut views = vec![
        (
            "resource list",
            handle_resources_collection("notice", runtime, realm, area, family, None),
        ),
        (
            "resource detail",
            handle_resource_detail("notice", runtime, realm, area, resource, family),
        ),
        (
            "subscriptions",
            notice_subscriptions_for_resource(runtime, &ORDERS, family),
        ),
        (
            "events",
            notice_events_for_resource(runtime, &ORDERS, family, 10),
        ),
    ];
    if let Some(family) = family {
        let deliveries = notice_delivery_observations(runtime, family, None, None, None, None, 10);
        views.push(("deliveries", deliveries));
    }
    let statuses = views
        .into_iter()
        .map(|(view, response)| (view, response.status()));
    statuses.collect()
}

async fn body(response: Response) -> bytes::Bytes {
    crate::testkit::body::to_bytes(response.into_body())
        .await
        .expect("body")
}

#[test]
fn should_answer_unavailable_in_every_view_of_a_failed_notice_family() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    let before = view_statuses(&runtime, Some(1));

    // Act
    fail_family_1(&runtime, &domains);
    let failed = view_statuses(&runtime, Some(1));
    let healthy = view_statuses(&runtime, Some(2));
    let all_families = view_statuses(&runtime, None);

    // Assert
    for (view, status) in before.into_iter().chain(healthy).chain(all_families) {
        assert_eq!(status, StatusCode::OK, "{view}");
    }
    for (view, status) in failed {
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{view}");
    }
}

#[tokio::test]
async fn should_name_the_failed_notice_family_in_the_answer() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    fail_family_1(&runtime, &domains);

    // Act
    let response = handle_resources_collection("notice", &runtime, "prod", "events", Some(1), None);
    let message = body(response).await;

    // Assert
    assert!(String::from_utf8_lossy(&message).contains("Notice family 1 has failed"));
}

#[tokio::test]
async fn should_not_call_a_resource_healthy_when_one_of_all_notice_families_has_failed() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    fail_family_1(&runtime, &domains);

    // Act
    let detail = notice_detail(&runtime, &ORDERS, None);
    let events = body(notice_events_for_resource(&runtime, &ORDERS, None, 10)).await;
    let timeline: ResourceTimeline = serde_json::from_slice(&events).expect("timeline");

    // Assert
    for diagnostics in [detail.diagnostics, timeline.diagnostics] {
        assert_eq!(diagnostics.current_stage, "worker_starvation");
        assert_eq!(diagnostics.failure_count, 1);
        let hints = diagnostics.explanation_hints.join("\n");
        assert!(hints.contains("Notice family 1 has failed"), "{hints}");
    }
}

#[test]
fn should_answer_unavailable_for_the_realms_of_a_failed_notice_family() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    fail_family_1(&runtime, &domains);

    // Act
    let statuses = [
        handle_realms_collection("notice", &runtime, Some(1), None).status(),
        handle_areas_collection("notice", &runtime, "prod", Some(1), None).status(),
        crate::api::admin::stats::handle_domain_stats(&runtime, "notice", Some(1)).status(),
    ];

    // Assert
    assert_eq!(statuses, [StatusCode::SERVICE_UNAVAILABLE; 3]);
}

#[test]
fn should_say_in_broker_stats_that_a_notice_family_has_failed() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    fail_family_1(&runtime, &domains);

    // Act
    let stats = crate::api::admin::stats::build_global_stats(&runtime);

    // Assert
    let diagnostics = stats.domains.notice.diagnostics.snapshot;
    assert_eq!(diagnostics.current_stage, "worker_starvation");
}

#[tokio::test]
async fn should_say_in_the_list_of_all_families_that_one_has_failed() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    fail_family_1(&runtime, &domains);

    // Act
    let lists = [
        body(handle_resources_collection(
            "notice", &runtime, "prod", "events", None, None,
        ))
        .await,
        body(notice_subscriptions_for_resource(&runtime, &ORDERS, None)).await,
    ];

    // Assert
    for list in lists {
        let list = String::from_utf8_lossy(&list).into_owned();
        assert!(list.contains("Notice family 1 has failed"), "{list}");
    }
}

#[tokio::test]
async fn should_say_on_every_page_that_one_notice_family_has_failed() {
    // Arrange
    let (runtime, domains) = notice_runtime();
    fail_family_1(&runtime, &domains);
    runtime.admin_read_model().replace_notice_subscriptions(
        ["invoices", "orders"]
            .into_iter()
            .zip(1..)
            .map(|(resource, id)| NoticeSubscription {
                route_family: 2,
                subscription_id: id,
                session_id: id.to_string(),
                realm: "prod".to_string(),
                pattern: format!("notice://prod/events/{resource}"),
                created_at: "2026-03-14T12:00:00Z".to_string(),
                notifications_received: 0,
            })
            .collect(),
    );
    let page = |query: &str| {
        let uri = format!("/?{query}").parse().expect("uri");
        name_paged(&uri, "notice", None, Some("prod"), Some("events"), |page| {
            handle_resources_collection("notice", &runtime, "prod", "events", None, page)
        })
    };

    // Act
    let first: serde_json::Value =
        serde_json::from_slice(&body(page("limit=1")).await).expect("first page");
    let cursor = first["next_cursor"].as_str().expect("a second page");
    let second: serde_json::Value =
        serde_json::from_slice(&body(page(&format!("cursor={cursor}"))).await)
            .expect("second page");

    // Assert
    assert_eq!(second["resources"][0]["resource"], "orders");
    for answer in [first, second] {
        assert!(answer["diagnostics"]
            .to_string()
            .contains("Notice family 1 has failed"));
    }
}
