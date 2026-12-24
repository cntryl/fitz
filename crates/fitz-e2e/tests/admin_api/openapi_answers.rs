//! A real broker answers the GET calls of the admin API with the bodies that
//! `public/openapi.yml` describes. The UI client rejects any other answer.

use super::common::*;
use super::openapi::{description, operations};
use fitz::benchkit::transport as frames;
use fitz_e2e::testkit::transport::{build_connect_frame, generate_test_jwt};
use fitz_e2e::testkit::{
    seed_operator_console, OperatorSeedFamily, OperatorSeedReport, TestClient, TestServer,
};
use serde_json::Value;
use std::time::Duration;

const FAMILY: u32 = 1;
const REALM: &str = "realm-alpha";
/// The area of everything that `seed_operator_console` creates.
const AREA: &str = "billing";
/// The sessions that `seed_operator_console` opens for one family.
const SEEDED_SESSIONS: usize = 6;

/// Lists that must have an entry, or the data did not reach the admin API and
/// the schema of an entry is not checked.
const SEEDED_LISTS: [(&str, &str); 11] = [
    ("/api/v1/1/sessions", "/sessions"),
    ("/api/v1/1/stats", "/diagnostics/hotspots"),
    (
        "/api/v1/1/kv/realms/realm-alpha/areas/billing/resources/accounts/transactions",
        "/transactions",
    ),
    (
        "/api/v1/1/stream/realms/realm-alpha/areas/billing/resources/events/records",
        "/records",
    ),
    (
        "/api/v1/1/queue/realms/realm-alpha/areas/billing/resources/settlement/inflight",
        "/inflight",
    ),
    (
        "/api/v1/1/rpc/realms/realm-alpha/areas/billing/resources/profile/operations/sync/workers",
        "/workers",
    ),
    ("/api/v1/1/rpc/pending", "/requests"),
    (
        "/api/v1/1/notice/realms/realm-alpha/areas/billing/resources/events/subscriptions",
        "/subscriptions",
    ),
    (
        "/api/v1/1/schedule/realms/realm-alpha/areas/billing/resources/reconcile/executions",
        "/observations",
    ),
    ("/api/v1/1/lease/search", "/items"),
    ("/api/v1/search", "/results"),
];

async fn start_broker() -> TestServer {
    configure_admin_auth();
    TestServer::start_with_auth_route_families(vec![FAMILY], [(REALM, FAMILY)])
        .await
        .expect("start broker")
}

/// The request for `path`, with the names that the seeded broker has.
fn request_uri(path: &str) -> String {
    let (resource, operation) = match path.split('/').nth(4) {
        Some("kv") => ("accounts", "none"),
        Some("stream" | "notice") => ("events", "none"),
        Some("queue" | "lease") => ("settlement", "none"),
        Some("schedule") => ("reconcile", "run"),
        Some("rpc") => ("profile", "sync"),
        _ => ("none", "none"),
    };
    let uri = path
        .replace("{family}", &FAMILY.to_string())
        .replace("{realm}", REALM)
        .replace("{area}", AREA)
        .replace("{resource}", resource)
        .replace("{operation}", operation);
    let query = match path.rsplit('/').next() {
        Some("value") => "?key=account:1".to_string(),
        Some("prefix") => "?prefix=account".to_string(),
        Some("compare") => {
            format!("?against_realm={REALM}&against_area={AREA}&against_resource={resource}")
        }
        _ => String::new(),
    };
    uri + &query
}

async fn get(runtime: &Arc<Runtime>, cookie: &str, uri: &str) -> (StatusCode, Value) {
    let request = hyper::http::Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header("host", "localhost")
        .header("origin", "http://localhost")
        .header(COOKIE, cookie)
        .body(Body::default())
        .expect("request");
    let response = fitz::api::admin::handlers::handle_request(request, runtime.clone())
        .await
        .expect("response");
    let status = response.status();
    let bytes = body::to_bytes(response.into_body()).await.expect("body");
    let sent = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, sent)
}

/// Where the answers to the GET calls differ from the description: the call,
/// the path of the value in the body and what is wrong with it. With
/// `names_may_be_missing`, a call that names a resource may answer 404.
async fn mismatches(
    runtime: &Arc<Runtime>,
    cookie: &str,
    names_may_be_missing: bool,
) -> Vec<String> {
    let document = description();
    let mut found = Vec::new();
    for operation in operations(&document) {
        if operation.method != Method::GET {
            continue;
        }
        let uri = request_uri(operation.path);
        let (status, sent) = get(runtime, cookie, &uri).await;
        if names_may_be_missing
            && status == StatusCode::NOT_FOUND
            && operation.path.contains("{realm}")
        {
            continue;
        }
        if status != StatusCode::OK {
            found.push(format!("GET {uri}: answered {status} with {sent}"));
            continue;
        }
        let mut schema =
            operation.responses["200"]["content"]["application/json"]["schema"].clone();
        if !schema.is_object() {
            found.push(format!("GET {uri}: no JSON schema is declared"));
            continue;
        }
        // References into the components resolve from the root of the schema.
        schema["components"] = document["components"].clone();
        let validator = jsonschema::validator_for(&schema)
            .unwrap_or_else(|error| panic!("GET {uri}: unusable schema: {error}"));
        found.extend(
            validator
                .iter_errors(&sent)
                .map(|error| format!("GET {uri}: at \"{}\": {error}", error.instance_path())),
        );
    }
    found
}

/// A client with a KV transaction that stays open.
async fn open_kv_transaction(server: &TestServer) -> TestClient {
    let mut client = server.connect().await.expect("connect");
    client
        .send_frame(&build_connect_frame(REALM, &generate_test_jwt(REALM)))
        .await
        .expect("authenticate");
    server
        .wait_for_authenticated_sessions(SEEDED_SESSIONS + 1)
        .await
        .expect("authenticated");
    let route = format!("kv://{REALM}/{AREA}/accounts");
    let begin = client
        .request(&frames::build_kv_begin(&route, 1), 2_000)
        .await
        .expect("KV BEGIN");
    let (_, status, _) = frames::parse_kv_response(&begin);
    assert_eq!(status, 0, "KV BEGIN");
    client
}

/// Data in every domain. The lease waiter and the queue backlog are problems
/// that the broker knows of.
async fn seed(server: &TestServer) -> (OperatorSeedReport, TestClient) {
    let seeded = seed_operator_console(server, &[OperatorSeedFamily::new(FAMILY, REALM)])
        .await
        .expect("seed");
    let transaction = open_kv_transaction(server).await;
    let runtime = &server.runtime;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !(runtime.queue_inflight_active() >= 1
            && runtime.schedule_active() >= 1
            && runtime.lease_waiter_depth() >= 1
            && runtime.rpc_workers_registered() >= 1
            && runtime.rpc_requests_pending() >= 1
            && !runtime.notice_list_subscriptions(None, None).is_empty()
            && !runtime.admin_read_model().queues(None).is_empty())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("seeded data is visible");
    (seeded, transaction)
}

#[tokio::test]
#[serial]
async fn should_answer_as_described_for_an_empty_broker() {
    // Arrange
    let _mode = EnvGuard::unset("FITZ_ADMIN_AUTH_MODE");
    let _families = EnvGuard::unset("FITZ_ADMIN_ROUTE_FAMILIES");
    let server = start_broker().await;
    let cookie = login_cookie(server.runtime.clone()).await;

    // Act
    let found = mismatches(&server.runtime, &cookie, true).await;

    // Assert
    assert!(found.is_empty(), "{}", found.join("\n"));
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[serial]
async fn should_answer_as_described_for_a_broker_with_data_and_a_problem() {
    // Arrange
    let _mode = EnvGuard::unset("FITZ_ADMIN_AUTH_MODE");
    let _families = EnvGuard::unset("FITZ_ADMIN_ROUTE_FAMILIES");
    let server = start_broker().await;
    let (seeded, transaction) = seed(&server).await;
    let cookie = login_cookie(server.runtime.clone()).await;

    // Act
    let found = mismatches(&server.runtime, &cookie, false).await;
    let mut empty_lists = Vec::new();
    for (uri, list) in SEEDED_LISTS {
        let (_, sent) = get(&server.runtime, &cookie, uri).await;
        let entries = sent.pointer(list).and_then(Value::as_array);
        if entries.is_none_or(Vec::is_empty) {
            empty_lists.push(format!("GET {uri}: {list} has no entry"));
        }
    }
    let (_, stats) = get(&server.runtime, &cookie, "/api/v1/stats").await;

    // Assert
    assert!(found.is_empty(), "{}", found.join("\n"));
    assert_eq!(empty_lists, Vec::<String>::new());
    assert!(
        stats["diagnostics"]["top_bottleneck"].is_object(),
        "the broker must know of a problem: {}",
        stats["diagnostics"]
    );
    transaction.close().await.expect("close");
    seeded.close().await.expect("close seed clients");
    server
        .wait_for_session_count(0)
        .await
        .expect("sessions closed");
    server.shutdown().await.expect("shutdown");
}
