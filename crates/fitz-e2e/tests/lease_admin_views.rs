//! What the admin API says about a lease that real clients hold and wait for.

mod fixtures;

use fitz::api::http::Body;
use fitz_e2e::testkit::{body, TestServer};
use fixtures::transport::*;
use serde_json::Value;
use serial_test::serial;

const ROUTE: &str = "lease://acme/locks/job";

struct Contended {
    server: TestServer,
    _holder: TcpLeaseConnector,
    _waiter: TcpLeaseConnector,
}

/// One client holds the lease and a second one waits for it.
async fn contended() -> Contended {
    // The only test in this program, so nothing reads the environment in
    // parallel.
    std::env::set_var("FITZ_ADMIN_AUTH_MODE", "open");
    let server = TestServer::start().await.expect("start");
    let connect = <TcpLeaseConnector as LeaseConnector>::connect;
    let mut holder = connect(&server).await.expect("holder");
    let mut waiter = connect(&server).await.expect("waiter");
    holder
        .send_and_receive(&build_lease_acquire_immediate(ROUTE, "worker-1", 60), 2_000)
        .await
        .expect("acquired");
    waiter
        .send_and_receive(
            &build_lease_acquire_with_wait(ROUTE, "worker-2", 60, 30),
            2_000,
        )
        .await
        .expect("queued");
    Contended {
        server,
        _holder: holder,
        _waiter: waiter,
    }
}

async fn get(server: &TestServer, path: &str) -> Value {
    let request = hyper::http::Request::builder()
        .uri(path)
        .body(Body::default())
        .expect("request");
    let response = fitz::api::admin::handlers::handle_request(request, server.runtime.clone())
        .await
        .expect("response");
    let bytes = body::to_bytes(response.into_body()).await.expect("body");
    serde_json::from_slice(&bytes).expect("JSON")
}

#[tokio::test]
#[serial]
async fn should_name_the_holding_session_when_leases_are_searched() {
    // Arrange
    let lease = contended().await;

    // Act
    let sessions = get(&lease.server, "/api/v1/1/sessions").await;
    let found = get(&lease.server, "/api/v1/1/lease/search?state=owned").await;

    // Assert
    let known: Vec<_> = sessions["sessions"]
        .as_array()
        .expect("sessions")
        .iter()
        .map(|session| &session["session_id"])
        .collect();
    let holder = &found["items"][0]["owner_session_id"];
    assert!(known.contains(&holder), "{holder} is not one of {known:?}");
}
