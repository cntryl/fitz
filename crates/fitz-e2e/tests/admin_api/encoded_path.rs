//! Admin reads resolve the percent-encoded names that admin mutations resolve.

use super::common::*;

const SCHEDULE_PATH: &str = "/api/v1/1/schedule/realms/prod/areas/jobs/resources/month%20end";

async fn call(runtime: Arc<Runtime>, method: Method, uri: &str, cookie: &str) -> (u16, String) {
    let request = hyper::http::Request::builder()
        .method(method)
        .uri(uri)
        .header(COOKIE, cookie)
        .header("host", "localhost")
        .header("origin", "http://localhost")
        .body(Body::default())
        .unwrap();
    let response = fitz::api::admin::handlers::handle_request(request, runtime)
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = body::to_bytes(response.into_body()).await.unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

async fn get_json(uri: &str) -> (u16, serde_json::Value) {
    let runtime = test_runtime();
    let cookie = login_cookie(runtime.clone()).await;
    let (status, body) = call(runtime, Method::GET, uri, &cookie).await;
    (status, serde_json::from_str(&body).unwrap_or_default())
}

#[tokio::test]
#[serial]
async fn should_list_executions_for_a_schedule_that_run_now_can_find() {
    // Arrange
    let (runtime, store, schedule) = schedule_runtime_with_domains();
    ScheduleStore::new(store)
        .insert(
            1,
            ScheduleInsert {
                route: "schedule://prod/jobs/month end/send",
                cron: "0 0 1 1 *",
                delivery_mode: fitz::domains::schedule::ScheduleDeliveryMode::Broadcast,
                payload: &Bytes::from_static(b"x"),
                next_fire_ms: current_epoch_ms() + 86_400_000,
                last_fire_ms: None,
                executions_total: 0,
            },
            fitz::domains::WritePolicy::Buffered,
        )
        .expect("insert schedule");
    schedule.preload_schedules().expect("preload schedules");
    let cookie = login_cookie(runtime.clone()).await;

    // Act
    let executions = call(
        runtime,
        Method::GET,
        &format!("{SCHEDULE_PATH}/executions"),
        &cookie,
    )
    .await;

    // Assert
    let body: serde_json::Value = serde_json::from_str(&executions.1).unwrap();
    assert_eq!(
        body["observations"].as_array().map(Vec::len),
        Some(1),
        "GET answered {} {}",
        executions.0,
        executions.1
    );
}

#[tokio::test]
#[serial]
async fn should_find_notice_subscriptions_for_a_resource_with_non_ascii_names() {
    // Arrange
    let runtime = test_runtime();
    runtime
        .admin_read_model()
        .replace_notice_subscriptions(vec![NoticeSubscription::snapshot(
            1,
            7,
            42,
            "prod",
            "notice://prod/jobs/café menu".to_string(),
            "2026-07-31T12:00:00Z",
        )]);
    let cookie = login_cookie(runtime.clone()).await;

    // Act
    let (status, body) = call(
        runtime,
        Method::GET,
        "/api/v1/1/notice/realms/prod/areas/jobs/resources/caf%C3%A9%20menu/subscriptions",
        &cookie,
    )
    .await;

    // Assert
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("notice://prod/jobs/café menu"), "{body}");
}

#[tokio::test]
#[serial]
async fn should_decode_a_path_segment_only_once() {
    // Arrange
    let uri = "/api/v1/1/kv/realms/100%2525";

    // Act
    let (status, body) = get_json(uri).await;

    // Assert
    assert_eq!(status, 200);
    assert_eq!(body["realm"], "100%25");
}

#[tokio::test]
#[serial]
async fn should_reject_a_malformed_percent_escape_in_a_read_path() {
    // Arrange
    let uri = "/api/v1/1/kv/realms/100%";

    // Act
    let (status, _) = get_json(uri).await;

    // Assert
    assert_eq!(status, 400);
}

#[tokio::test]
#[serial]
async fn should_reject_invalid_utf8_in_a_read_path() {
    // Arrange
    let uri = "/api/v1/1/kv/realms/%FF";

    // Act
    let (status, _) = get_json(uri).await;

    // Assert
    assert_eq!(status, 400);
}

#[tokio::test]
#[serial]
async fn should_reject_an_encoded_slash_in_a_read_path() {
    // Arrange
    let uri = "/api/v1/1/kv/realms/prod%2Fjobs";

    // Act
    let (status, _) = get_json(uri).await;

    // Assert
    assert_eq!(status, 400);
}

#[tokio::test]
#[serial]
async fn should_reject_invalid_encoding_in_a_dead_letter_purge_path() {
    // Arrange
    let runtime = test_runtime();
    let cookie = login_cookie(runtime.clone()).await;

    // Act
    let (status, body) = call(
        runtime,
        Method::DELETE,
        "/api/v1/1/queue/realms/prod/areas/jobs/resources/%zz/dead-letters/1",
        &cookie,
    )
    .await;

    // Assert
    assert_eq!(status, 400, "{body}");
}

async fn status_of(method: Method, uri: &str) -> (u16, String) {
    let runtime = test_runtime();
    let cookie = login_cookie(runtime.clone()).await;
    call(runtime, method, uri, &cookie).await
}

#[tokio::test]
#[serial]
async fn should_reject_a_control_character_in_a_read_path() {
    // Arrange
    let uri = "/api/v1/1/kv/realms/prod/areas/app%00users/resources/x/rows";

    // Act
    let (status, body) = status_of(Method::GET, uri).await;

    // Assert
    assert_eq!(status, 400, "{body}");
}

#[tokio::test]
#[serial]
async fn should_reject_a_control_character_in_a_replay_path() {
    // Arrange
    let uri = "/api/v1/1/queue/realms/prod/areas/jobs%00x/resources/a/dead-letters/1/replay";

    // Act
    let (status, body) = status_of(Method::POST, uri).await;

    // Assert
    assert_eq!(status, 400, "{body}");
}

#[tokio::test]
#[serial]
async fn should_reject_a_control_character_in_a_purge_path() {
    // Arrange
    let uri = "/api/v1/1/queue/realms/prod/areas/jobs/resources/a%0Ab/dead-letters/1";

    // Act
    let (status, body) = status_of(Method::DELETE, uri).await;

    // Assert
    assert_eq!(status, 400, "{body}");
}

#[tokio::test]
#[serial]
async fn should_resolve_a_search_link_for_a_name_with_a_space_plus_and_percent() {
    // Arrange
    const ROUTE: &str = "notice://prod/jobs/a b+c%d";
    let runtime = test_runtime();
    runtime
        .admin_read_model()
        .replace_notice_subscriptions(vec![NoticeSubscription::snapshot(
            1,
            7,
            42,
            "prod",
            ROUTE.to_string(),
            "2026-07-31T12:00:00Z",
        )]);
    let cookie = login_cookie(runtime.clone()).await;
    let (_, found) = call(
        runtime.clone(),
        Method::GET,
        "/api/v1/search?q=prod/jobs/&domain=notice&route_family=1",
        &cookie,
    )
    .await;
    let found: serde_json::Value = serde_json::from_str(&found).unwrap();
    let link = found["results"][0]["href"].as_str().expect("search link");
    let resource = link.rsplit('/').next().expect("resource segment");

    // Act
    let (status, body) = call(
        runtime,
        Method::GET,
        &format!("/api/v1/1/notice/realms/prod/areas/jobs/resources/{resource}/subscriptions"),
        &cookie,
    )
    .await;

    // Assert
    assert_eq!(status, 200, "{body}");
    assert!(body.contains(ROUTE), "{link} did not resolve: {body}");
}
