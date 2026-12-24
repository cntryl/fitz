//! The dead-letter list says when it is not complete.

use super::*;

/// Lists the dead letters of a queue that counts `counted` of them while the
/// details of one are known.
async fn listed_dead_letters(counted: usize) -> serde_json::Value {
    let runtime = snapshot_runtime();
    let read_model = runtime.admin_read_model();
    read_model.replace_queues(vec![crate::control::admin::QueueInfo::snapshot(
        &QueueInfoSnapshot {
            family: 1,
            realm: "acme",
            area: "jobs",
            resource: "emails",
            subscriptions_active: 0,
            messages_ready: 0,
            messages_delayed: 0,
            messages_inflight: 0,
            messages_dead_lettered: counted,
            messages_total: counted,
            oldest_message_age_seconds: 0,
            oldest_backlog_age_seconds: 0,
            backlog_age_buckets: QueueAgeBuckets::default(),
            delay_age_buckets: QueueAgeBuckets::default(),
            enqueue_success_total: 0,
            complete_success_total: 0,
            in_rate_per_second: 0.0,
            out_rate_per_second: 0.0,
        },
    )]);
    read_model.replace_queue_dead_letters(vec![crate::control::admin::QueueDeadLetter::snapshot(
        &crate::control::admin::QueueDeadLetterSnapshot {
            message_id: 1,
            family: 1,
            realm: "acme",
            area: "jobs",
            resource: "emails",
            dead_lettered_at: "2026-01-31T10:35:00Z",
            attempts: 3,
            reason: "max_attempts_exceeded",
        },
    )]);
    let path = ResourcePath {
        realm: "acme",
        area: "jobs",
        resource: "emails",
    };
    let response = queue_dead_letters_for_resource(&runtime, &path, Some(1));
    let body = crate::testkit::to_bytes(response.into_body())
        .await
        .expect("body");
    serde_json::from_slice(&body).expect("JSON")
}

#[tokio::test]
async fn should_mark_the_dead_letter_list_as_truncated_given_unread_details() {
    // Arrange
    let counted = 2;

    // Act
    let list = listed_dead_letters(counted).await;

    // Assert
    assert_eq!(list["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(list["truncated"], true);
}

#[tokio::test]
async fn should_not_mark_a_complete_dead_letter_list_as_truncated() {
    // Arrange
    let counted = 1;

    // Act
    let list = listed_dead_letters(counted).await;

    // Assert
    assert_eq!(list["truncated"], false);
}
