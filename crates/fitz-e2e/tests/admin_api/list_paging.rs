//! `limit` and `cursor` on the Lease, Schedule, Notice, RPC and Queue lists.

use super::common::*;

const DOMAINS: [&str; 5] = ["lease", "schedule", "notice", "rpc", "queue"];

/// Route family, realm, area and resource of one seeded row.
type Name = (u64, &'static str, &'static str, String);

fn names(family: u64, realm: &'static str, area: &'static str, resources: &[&str]) -> Vec<Name> {
    resources
        .iter()
        .map(|resource| (family, realm, area, (*resource).to_string()))
        .collect()
}

/// Replaces what every paged domain holds with `rows`.
fn seed(runtime: &Runtime, rows: &[Name]) {
    let model = runtime.admin_read_model();
    model.replace_leases(rows.iter().map(lease).collect());
    model.replace_schedules(rows.iter().map(schedule).collect());
    model.replace_notice_subscriptions(rows.iter().zip(1..).map(subscription).collect());
    model.replace_rpc_workers(rows.iter().map(worker).collect());
    model.replace_queues(rows.iter().map(queue).collect());
}

fn lease((family, realm, area, resource): &Name) -> LeaseInfo {
    LeaseInfo {
        route_family: *family,
        realm: (*realm).to_string(),
        area: (*area).to_string(),
        resource: resource.clone(),
        owner_id: "owner".to_string(),
        owner_session_id: "1".to_string(),
        acquired_at: "2026-03-14T12:00:00Z".to_string(),
        expires_at: "2026-03-14T13:00:00Z".to_string(),
        renewals: 0,
        fencing_token: 1,
    }
}

fn schedule((family, realm, area, resource): &Name) -> ScheduleInfo {
    ScheduleInfo {
        route_family: *family,
        realm: (*realm).to_string(),
        area: (*area).to_string(),
        resource: resource.clone(),
        operation: "run".to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: fitz::domains::schedule::ScheduleDeliveryMode::Broadcast,
        next_run: "2026-03-14T13:00:00Z".to_string(),
        last_run: None,
        executions_total: 0,
        enabled: true,
    }
}

fn subscription(((family, realm, area, resource), id): (&Name, u64)) -> NoticeSubscription {
    NoticeSubscription {
        route_family: *family,
        subscription_id: id,
        session_id: id.to_string(),
        realm: (*realm).to_string(),
        pattern: format!("notice://{realm}/{area}/{resource}"),
        created_at: "2026-03-14T12:00:00Z".to_string(),
        notifications_received: 0,
    }
}

fn worker((family, realm, area, resource): &Name) -> RpcWorker {
    RpcWorker {
        route_family: *family,
        session_id: "9001".to_string(),
        realm: (*realm).to_string(),
        route: format!("rpc://{realm}/{area}/{resource}/get"),
        registered_at: "2026-03-14T12:00:00Z".to_string(),
        requests_handled: 0,
        average_latency_ms: 0.0,
    }
}

fn queue((family, realm, area, resource): &Name) -> QueueInfo {
    let buckets = || QueueAgeBuckets {
        under_1m: 0,
        under_5m: 0,
        under_15m: 0,
        over_15m: 0,
    };
    QueueInfo {
        family: *family,
        realm: (*realm).to_string(),
        area: (*area).to_string(),
        resource: resource.clone(),
        subscriptions_active: 0,
        messages_ready: 1,
        messages_delayed: 0,
        messages_inflight: 0,
        messages_dead_lettered: 0,
        messages_total: 1,
        oldest_message_age_seconds: 0,
        oldest_backlog_age_seconds: 0,
        backlog_age_buckets: buckets(),
        delay_age_buckets: buckets(),
        enqueue_success_total: 0,
        complete_success_total: 0,
        in_rate_per_second: 0.0,
        out_rate_per_second: 0.0,
        status: "idle".to_string(),
    }
}

struct Api {
    runtime: Arc<Runtime>,
    cookie: String,
}

impl Api {
    async fn seeded(rows: &[Name]) -> Self {
        let runtime = test_runtime();
        seed(&runtime, rows);
        let cookie = login_cookie(runtime.clone()).await;
        Self { runtime, cookie }
    }

    async fn get(&self, uri: &str) -> (StatusCode, String) {
        let request = hyper::http::Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(COOKIE, &self.cookie)
            .body(Body::default())
            .unwrap();
        let response = fitz::api::admin::handlers::handle_request(request, self.runtime.clone())
            .await
            .unwrap();
        let status = response.status();
        let body = body::to_bytes(response.into_body()).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    /// The names of one page, and the cursor of the next.
    async fn page(&self, uri: &str) -> (Vec<String>, Option<String>) {
        let (status, body) = self.get(uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        let (list, name) = [
            ("resources", "resource"),
            ("areas", "area"),
            ("realms", "realm"),
        ]
        .into_iter()
        .find(|(list, _)| body.get(list).is_some())
        .expect("a list");
        let names = body[list]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row[name].as_str().unwrap().to_string())
            .collect();
        let next = body["next_cursor"].as_str().map(str::to_string);
        (names, next)
    }

    /// The names of every page of `list`, followed from the first one.
    async fn pages(&self, list: &str, limit: usize) -> Vec<Vec<String>> {
        let mut pages = Vec::new();
        let mut uri = format!("{list}?limit={limit}");
        loop {
            let (names, next) = self.page(&uri).await;
            pages.push(names);
            assert!(pages.len() <= 20, "the cursor of {list} does not move");
            let Some(next) = next else {
                return pages;
            };
            uri = format!("{list}?limit={limit}&cursor={next}");
        }
    }
}

fn resources_of(domain: &str, family: &str) -> String {
    format!("/api/v1/{family}/{domain}/realms/acme/areas/jobs/resources")
}

#[tokio::test]
#[serial]
async fn should_return_every_resource_name_once_across_pages() {
    // Arrange
    let mut rows = names(1, "acme", "jobs", &["e", "a", "c"]);
    rows.extend(names(2, "acme", "jobs", &["c", "b", "a", "d"]));
    let api = Api::seeded(&rows).await;

    for domain in DOMAINS {
        // Act
        let pages = api.pages(&resources_of(domain, "all"), 2).await;

        // Assert
        assert_eq!(
            pages,
            [vec!["a", "b"], vec!["c", "d"], vec!["e"]],
            "{domain}"
        );
    }
}

#[tokio::test]
#[serial]
async fn should_return_every_realm_and_area_once_across_pages() {
    // Arrange
    let mut rows = Vec::new();
    for realm in ["zed", "acme", "mid"] {
        rows.extend(names(1, realm, "jobs", &["a"]));
    }
    for area in ["web", "api"] {
        rows.extend(names(2, "acme", area, &["a"]));
    }
    let api = Api::seeded(&rows).await;

    for domain in DOMAINS {
        // Act
        let realms = api.pages(&format!("/api/v1/all/{domain}/realms"), 2).await;
        let areas = api
            .pages(&format!("/api/v1/all/{domain}/realms/acme/areas"), 2)
            .await;

        // Assert
        assert_eq!(realms, [vec!["acme", "mid"], vec!["zed"]], "{domain}");
        assert_eq!(areas, [vec!["api", "jobs"], vec!["web"]], "{domain}");
    }
}

#[tokio::test]
#[serial]
async fn should_page_only_the_names_of_the_requested_family() {
    // Arrange
    let mut rows = names(1, "acme", "jobs", &["b", "d", "f"]);
    rows.extend(names(2, "acme", "jobs", &["a", "c", "e"]));
    let api = Api::seeded(&rows).await;

    for domain in DOMAINS {
        // Act
        let pages = api.pages(&resources_of(domain, "1"), 2).await;

        // Assert
        assert_eq!(pages, [vec!["b", "d"], vec!["f"]], "{domain}");
    }
}

#[tokio::test]
#[serial]
async fn should_keep_its_place_when_names_come_and_go_between_pages() {
    // Arrange
    let api = Api::seeded(&[]).await;

    for domain in DOMAINS {
        let list = resources_of(domain, "1");
        seed(
            &api.runtime,
            &names(1, "acme", "jobs", &["a", "c", "e", "g"]),
        );
        let (first, cursor) = api.page(&format!("{list}?limit=2")).await;
        seed(
            &api.runtime,
            &names(1, "acme", "jobs", &["b", "d", "e", "g"]),
        );

        // Act
        let cursor = cursor.expect("a second page");
        let (second, _) = api.page(&format!("{list}?limit=2&cursor={cursor}")).await;

        // Assert
        assert_eq!(
            (first, second),
            (to_owned(["a", "c"]), to_owned(["d", "e"]))
        );
    }
}

fn to_owned(names: [&str; 2]) -> Vec<String> {
    names.map(str::to_string).to_vec()
}

#[tokio::test]
#[serial]
async fn should_list_every_name_without_paging_fields_when_no_parameter_is_sent() {
    // Arrange
    let rows = (0..120)
        .map(|index| (1, "acme", "jobs", format!("r{index:03}")))
        .collect::<Vec<_>>();
    let api = Api::seeded(&rows).await;

    for domain in DOMAINS {
        // Act
        let (status, body) = api.get(&resources_of(domain, "1")).await;

        // Assert
        assert_eq!(status, StatusCode::OK, "{domain}");
        assert!(!body.contains("next_cursor"), "{domain}: {body}");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["resources"].as_array().unwrap().len(), 120, "{domain}");
    }
}

#[tokio::test]
#[serial]
async fn should_keep_the_bytes_of_a_realm_list_that_is_not_paged() {
    // Arrange
    let api = Api::seeded(&names(1, "acme", "jobs", &["a"])).await;

    // Act
    let (_, body) = api.get("/api/v1/1/lease/realms").await;

    // Assert
    assert_eq!(body, r#"{"realms":[{"realm":"acme"}]}"#);
}

#[tokio::test]
#[serial]
async fn should_hold_a_page_to_the_record_limits() {
    // Arrange
    let rows = (0..120)
        .map(|index| (1, "acme", "jobs", format!("r{index:03}")))
        .collect::<Vec<_>>();
    let api = Api::seeded(&rows).await;
    let list = resources_of("lease", "1");

    // Act
    let (capped, _) = api.page(&format!("{list}?limit=1000")).await;
    let (_, cursor) = api.page(&format!("{list}?limit=10")).await;
    let cursor = cursor.expect("a second page");
    let (by_default, _) = api.page(&format!("{list}?cursor={cursor}")).await;

    // Assert
    assert_eq!((capped.len(), by_default.len()), (100, 50));
}

#[tokio::test]
#[serial]
async fn should_refuse_a_damaged_cursor_or_limit() {
    // Arrange
    let api = Api::seeded(&names(1, "acme", "jobs", &["a", "b"])).await;

    for domain in DOMAINS {
        let list = resources_of(domain, "1");
        let (_, cursor) = api.page(&format!("{list}?limit=1")).await;
        let cursor = cursor.expect("a second page");
        let cut = &cursor[..cursor.len() - 3];

        for query in [
            "cursor=".to_string(),
            "cursor=not-a-cursor".to_string(),
            format!("cursor={cut}"),
            "limit=0".to_string(),
            "limit=many".to_string(),
        ] {
            // Act
            let (status, body) = api.get(&format!("{list}?{query}")).await;

            // Assert
            assert_eq!(status, StatusCode::BAD_REQUEST, "{domain} {query}");
            assert!(body.starts_with(r#"{"error":"#), "{body}");
        }
    }
}

#[tokio::test]
#[serial]
async fn should_refuse_the_cursor_of_another_list() {
    // Arrange
    let mut rows = names(1, "acme", "jobs", &["a", "b"]);
    rows.extend(names(1, "acme", "web", &["a", "b"]));
    let api = Api::seeded(&rows).await;
    let (_, cursor) = api
        .page(&format!("{}?limit=1", resources_of("lease", "1")))
        .await;
    let cursor = cursor.expect("a second page");

    for other in [
        resources_of("queue", "1"),
        resources_of("lease", "all"),
        "/api/v1/1/lease/realms".to_string(),
        "/api/v1/1/lease/realms/acme/areas".to_string(),
        "/api/v1/1/lease/realms/acme/areas/web/resources".to_string(),
    ] {
        // Act
        let (status, _) = api.get(&format!("{other}?cursor={cursor}")).await;

        // Assert
        assert_eq!(status, StatusCode::BAD_REQUEST, "{other}");
    }
}
