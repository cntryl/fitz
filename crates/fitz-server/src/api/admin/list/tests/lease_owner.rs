use super::*;
use crate::control::admin::LeaseInfo;

/// The holders that a lease search for `owner` returns.
async fn holders_matching(owner: &str) -> usize {
    let runtime = snapshot_runtime();
    let mut lease = LeaseInfo::snapshot(
        1,
        "acme",
        "locks",
        "job",
        "7",
        "2026-07-31T12:00:00Z",
        "2036-07-31T12:00:00Z".to_string(),
        0,
        1,
    );
    lease.owner_id = "worker-1".to_string();
    runtime.admin_read_model().upsert_lease(lease);
    let response = lease_search(
        &runtime,
        &LeaseSearchRequest {
            family: 1,
            realm: None,
            area: None,
            resource: None,
            owner: Some(owner.to_string()),
            state: None,
            limit: 10,
        },
    );
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("body");
    let body: serde_json::Value = serde_json::from_slice(&body).expect("JSON");
    body["items"].as_array().expect("items").len()
}

#[tokio::test]
async fn should_find_a_held_lease_by_its_owner_id() {
    // Arrange
    let owner = "worker-1";

    // Act
    let found = holders_matching(owner).await;

    // Assert
    assert_eq!(found, 1);
}

#[tokio::test]
async fn should_find_a_held_lease_by_its_session_id() {
    // Arrange
    let owner = "7";

    // Act
    let found = holders_matching(owner).await;

    // Assert
    assert_eq!(found, 1);
}
