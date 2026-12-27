use super::common::*;
use fitz_e2e::testkit::TestServer;
use serde_json::{json, Value};

async fn activity(runtime: Arc<Runtime>, family: &str) -> fitz::api::http::Response {
    let cookie = login_cookie(runtime.clone()).await;
    let request = hyper::http::Request::builder()
        .method(Method::GET)
        .uri(format!("/api/v1/{family}/activity"))
        .header(COOKIE, cookie)
        .body(Body::default())
        .unwrap();
    fitz::api::admin::handlers::handle_request(request, runtime)
        .await
        .unwrap()
}

#[tokio::test]
#[serial]
async fn should_return_six_intervals_for_every_domain_of_the_selected_family() {
    // Arrange
    let runtime = test_runtime();

    // Act
    let response = activity(runtime, "1").await;

    // Assert
    assert_eq!(response.status(), StatusCode::OK);
    let data: Value =
        serde_json::from_slice(&body::to_bytes(response.into_body()).await.unwrap()).unwrap();
    assert_eq!(data["route_family"], 1);
    assert_eq!(data["bucket_seconds"], 300);
    assert!(data["as_of"].is_string());
    assert_eq!(data["domains"].as_object().unwrap().len(), 7);
    for domain in [
        "kv", "stream", "notice", "queue", "rpc", "lease", "schedule",
    ] {
        assert_eq!(data["domains"][domain]["coverage"], "unavailable");
        assert_eq!(
            data["domains"][domain]["buckets"],
            json!([null, null, null, null, null, null])
        );
    }
}

#[tokio::test]
#[serial]
async fn should_report_warming_history_for_all_domains_of_a_new_broker() {
    // Arrange
    let _mode = EnvGuard::unset("FITZ_ADMIN_AUTH_MODE");
    let _families = EnvGuard::unset("FITZ_ADMIN_ROUTE_FAMILIES");
    configure_admin_auth();
    let server =
        TestServer::start_with_auth_route_families(vec![1, 2], [("alpha", 1), ("beta", 2)])
            .await
            .unwrap();

    // Act
    let response = activity(server.runtime.clone(), "2").await;

    // Assert
    assert_eq!(response.status(), StatusCode::OK);
    let data: Value =
        serde_json::from_slice(&body::to_bytes(response.into_body()).await.unwrap()).unwrap();
    assert_eq!(data["route_family"], 2);
    for domain in data["domains"].as_object().unwrap().values() {
        assert_eq!(domain["coverage"], "warming_up");
        assert_eq!(
            domain["buckets"],
            json!([null, null, null, null, null, null])
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
#[serial]
async fn should_reject_activity_for_a_family_outside_the_session_grant() {
    // Arrange
    let _access = EnvGuard::set("FITZ_ADMIN_ROUTE_FAMILIES", "1");
    let runtime = test_runtime();

    // Act
    let response = activity(runtime, "2").await;

    // Assert
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
#[serial]
async fn should_require_a_concrete_family_for_activity_even_for_a_wildcard_admin() {
    // Arrange
    let _access = EnvGuard::unset("FITZ_ADMIN_ROUTE_FAMILIES");
    let runtime = test_runtime();

    // Act
    let response = activity(runtime, "all").await;

    // Assert
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}
