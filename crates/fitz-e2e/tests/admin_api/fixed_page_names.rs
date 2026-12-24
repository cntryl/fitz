//! Realms, areas and resources may be named like the fixed pages of the admin API.

use super::common::*;

const DOMAINS: [&str; 7] = [
    "kv", "lease", "notice", "queue", "rpc", "schedule", "stream",
];

/// The status that each admin GET answers to a signed-in operator.
async fn statuses(uris: &[String]) -> Vec<(String, u16)> {
    let (runtime, _store) = queue_runtime_with_domains();
    let cookie = login_cookie(runtime.clone()).await;
    let mut statuses = Vec::new();
    for uri in uris {
        let request = hyper::http::Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(COOKIE, &cookie)
            .header("host", "localhost")
            .body(Body::default())
            .unwrap();
        let response = fitz::api::admin::handlers::handle_request(request, runtime.clone())
            .await
            .unwrap();
        statuses.push((uri.clone(), response.status().as_u16()));
    }
    statuses
}

fn all_ok(uris: &[String]) -> Vec<(String, u16)> {
    uris.iter().map(|uri| (uri.clone(), 200)).collect()
}

#[tokio::test]
#[serial]
async fn should_open_a_resource_named_metrics_in_every_domain() {
    // Arrange
    let uris =
        DOMAINS.map(|domain| format!("/api/v1/1/{domain}/realms/acme/areas/app/resources/metrics"));

    // Act
    let answered = statuses(&uris).await;

    // Assert
    assert_eq!(answered, all_ok(&uris));
}

#[tokio::test]
#[serial]
async fn should_open_a_realm_or_area_named_metrics() {
    // Arrange
    let uris = [
        "/api/v1/1/queue/realms/metrics".to_string(),
        "/api/v1/1/queue/realms/acme/areas/metrics".to_string(),
    ];

    // Act
    let answered = statuses(&uris).await;

    // Assert
    assert_eq!(answered, all_ok(&uris));
}

#[tokio::test]
#[serial]
async fn should_open_a_resource_named_like_another_fixed_page() {
    // Arrange
    let uris = [
        "dead-letters",
        "events",
        "inventory",
        "search",
        "stats",
        "watermarks",
    ]
    .map(|name| format!("/api/v1/1/stream/realms/{name}/areas/{name}/resources/{name}"));

    // Act
    let answered = statuses(&uris).await;

    // Assert
    assert_eq!(answered, all_ok(&uris));
}

#[tokio::test]
#[serial]
async fn should_still_serve_the_metrics_of_one_family() {
    // Arrange
    let uris = ["/api/v1/1/metrics".to_string()];

    // Act
    let answered = statuses(&uris).await;

    // Assert
    assert_eq!(answered, all_ok(&uris));
}
