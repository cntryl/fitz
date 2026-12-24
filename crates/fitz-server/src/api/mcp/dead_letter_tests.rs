use super::family_tests::context;
use super::{McpCapabilityPolicy, McpToolRegistry};
use crate::boot::Runtime;
use crate::control::admin::{QueueAgeBuckets, QueueInfo, QueueInfoSnapshot};
use crate::runtime::Router;
use std::sync::Arc;

/// The timeline of a queue that counts dead letters whose details are not read yet.
fn timeline_with_unread_dead_letters() -> serde_json::Value {
    let read_model = crate::control::admin::read_model::AdminReadModel::new();
    read_model.replace_queues(vec![QueueInfo::snapshot(&QueueInfoSnapshot {
        family: 1,
        realm: "acme",
        area: "jobs",
        resource: "orders",
        subscriptions_active: 0,
        messages_ready: 0,
        messages_delayed: 0,
        messages_inflight: 0,
        messages_dead_lettered: 2,
        messages_total: 2,
        oldest_message_age_seconds: 0,
        oldest_backlog_age_seconds: 0,
        backlog_age_buckets: QueueAgeBuckets::default(),
        delay_age_buckets: QueueAgeBuckets::default(),
        enqueue_success_total: 0,
        complete_success_total: 0,
        in_rate_per_second: 0.0,
        out_rate_per_second: 0.0,
    })]);
    let runtime = Runtime::with_admin_read_model(Arc::new(Router::new()), read_model);
    let arguments = serde_json::json!({"scheme":"queue","realm":"acme","area":"jobs","resource":"orders","queue_family":1});
    McpToolRegistry::read_only()
        .execute(
            "inspect_resource_timeline",
            &runtime,
            &context(),
            &McpCapabilityPolicy::read_only(),
            Some(&arguments),
        )
        .expect("authorized timeline")
}

#[test]
fn should_mark_a_queue_timeline_partial_while_dead_letters_are_unread() {
    // Arrange
    // Act
    let timeline = timeline_with_unread_dead_letters();

    // Assert
    assert_eq!(timeline["_meta"]["partial"], true);
}
