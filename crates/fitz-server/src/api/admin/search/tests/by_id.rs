//! Lookup by exact id.

use super::*;

#[tokio::test]
async fn should_find_a_session_by_its_exact_id() {
    // Arrange
    let model = AdminReadModel::new();
    open_session(&model, 4242, 1);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "id=4242").await;

    // Assert
    assert_eq!(kinds(&body), ["sessions:session"]);
}

#[tokio::test]
async fn should_find_a_kv_transaction_by_its_id() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_kv_transactions(vec![KvTransaction::snapshot(
        1,
        41,
        10,
        "prod",
        "orders",
        "ledger",
        "2026-12-01T00:00:00Z",
    )]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=kv&id=41").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/ledger"]);
}

#[tokio::test]
async fn should_find_an_inflight_message_by_its_id() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queue_inflight(vec![QueueInflight::snapshot(&QueueInflightSnapshot {
        message_id: 77,
        family: 1,
        realm: "prod",
        area: "orders",
        resource: "jobs",
        inflight_token: 5,
        session_id: Some(9),
        expires_at: "2026-12-01T00:00:00Z",
        attempts: 1,
    })]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=queue&id=77").await;

    // Assert
    assert_eq!(kinds(&body), ["queue:inflight_message"]);
}

#[tokio::test]
async fn should_find_a_dead_lettered_message_by_its_id() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_queue_dead_letters(vec![QueueDeadLetter::snapshot(&QueueDeadLetterSnapshot {
        message_id: 88,
        family: 1,
        realm: "prod",
        area: "orders",
        resource: "jobs",
        dead_lettered_at: "2026-12-01T00:00:00Z",
        attempts: 3,
        reason: "rejected",
    })]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=queue&id=88").await;

    // Assert
    assert_eq!(kinds(&body), ["queue:dead_letter_message"]);
}

#[tokio::test]
async fn should_find_a_pending_call_by_its_correlation_id() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![pending(1, "call-7")]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=rpc&id=call-7").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/billing/charge"]);
}

#[tokio::test]
async fn should_find_a_lease_by_its_owner() {
    // Arrange
    let model = AdminReadModel::new();
    let mut held = lease(1, "nightly");
    held.owner_id = "worker-1".to_string();
    model.upsert_lease(held);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=lease&id=worker-1").await;

    // Assert
    assert_eq!(names(&body), ["1:prod/orders/nightly"]);
}

#[tokio::test]
async fn should_not_find_an_id_by_its_start() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![pending(1, "call-7")]);
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=rpc&id=call").await;

    // Assert
    assert_eq!(body["results"], serde_json::json!([]));
}

#[tokio::test]
async fn should_not_find_an_id_outside_the_granted_families() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_pending(vec![pending(1, "call-7")]);
    let runtime = read_model_runtime(model);
    let access = AdminRouteFamilyAccess::Explicit(vec!["2".to_string()]);

    // Act
    let (_, body) = send(&runtime, "id=call-7", access).await;

    // Assert
    assert_eq!(body["results"], serde_json::json!([]));
}

#[tokio::test]
async fn should_report_an_id_lookup_that_reached_the_row_limit() {
    // Arrange
    let model = AdminReadModel::new();
    model.replace_rpc_pending(
        (0..=super::super::ids::MAX_EXAMINED_ROWS)
            .map(|index| pending(1, &format!("call-{index}")))
            .collect(),
    );
    let runtime = read_model_runtime(model);

    // Act
    let body = search(&runtime, "domain=rpc&id=absent").await;

    // Assert
    assert!(body["domains"][0]["unavailable"].is_string(), "{body}");
}

#[tokio::test]
async fn should_reject_an_id_together_with_a_query() {
    // Arrange
    let runtime = read_model_runtime(AdminReadModel::new());

    // Act
    let (status, _) = send(&runtime, "id=1&q=prod", AdminRouteFamilyAccess::wildcard()).await;

    // Assert
    assert_eq!(status, StatusCode::BAD_REQUEST.as_u16());
}
