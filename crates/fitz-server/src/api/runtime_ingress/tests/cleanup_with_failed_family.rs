//! Disconnects while one KV route family has failed.

use super::*;
use std::time::Duration;

/// Close a session with an open KV transaction in `healthy` after `failed` has
/// stopped, and check that the broker stays ready.
async fn assert_disconnect_keeps_the_broker_ready(healthy: u32, failed: u32) {
    // Arrange
    let (healthy, failed) = (RouteFamily::new(healthy), RouteFamily::new(failed));
    let session_id = 7;
    let router = Arc::new(crate::runtime::Router::new());
    let admin_read_model = AdminReadModel::new();
    let kv = Arc::new(KvDomain::new(
        crate::testkit::create_test_engine_with_cfs(vec![1, 2]),
        router.clone(),
        admin_read_model.kv.clone(),
    ));
    let inbox = crate::runtime::routing::session_inbox_address(healthy, session_id);
    let mailbox = Arc::new(Mailbox::new(8));
    router.register(inbox.clone(), mailbox.clone());
    router.register_domain_pattern("kv", kv.clone());
    register_fallback_cleanup_domains(&router, DispatchDomain::Kv);
    let ingress = make_cleanup_ingress(router, admin_read_model);
    let mut session = make_session_info(session_id, TransportKind::WebSocket);
    session.route_family = healthy;
    ingress.on_open(session).await.unwrap();
    let begin = crate::benchkit::build_kv_begin("kv://acme/app/users", 1);
    let (message_type, payload) = crate::benchkit::extract_single_tlv_field(&begin);
    kv.deliver(crate::testkit::domain_request(
        inbox,
        RouteAddress::new(healthy, Route::new("kv://acme/app/users")),
        FrameContext::new(
            session_id,
            ChannelId::Pub,
            MessageType::new(message_type),
            payload,
            healthy,
        ),
    ))
    .expect("deliver BEGIN");
    mailbox
        .receiver()
        .recv_timeout(Duration::from_secs(1))
        .expect("BEGIN answer");
    kv.panic_family_actor_for_failpoint(failed);
    while !kv
        .family_health_snapshot()
        .failed_families
        .contains(&failed)
    {
        tokio::task::yield_now().await;
    }

    // Act
    ingress.on_close(session_id, CloseReason::ClientClose).await;

    // Assert
    assert!(!ingress.cleanup_permanently_failed());
    assert!(ingress.cleanup.pending_session_cleanups.is_empty());
    assert_eq!(kv.active_transaction_count(), 0);
}

#[tokio::test]
async fn should_stay_ready_when_a_session_leaves_after_an_earlier_family_failed() {
    assert_disconnect_keeps_the_broker_ready(2, 1).await;
}

#[tokio::test]
async fn should_stay_ready_when_a_session_leaves_before_a_later_family_that_failed() {
    assert_disconnect_keeps_the_broker_ready(1, 2).await;
}
