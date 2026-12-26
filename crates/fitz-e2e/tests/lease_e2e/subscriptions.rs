//! Lease SUBSCRIBE/UNSUBSCRIBE: exact and wildcard watch notifications,
//! selector grammar validation, and idempotency.

use super::common::*;

async fn should_deliver_lease_watch_notification_after_release<C>(server: &TestServer)
where
    C: LeaseConnector,
{
    // Arrange
    let route = "lease://test/locks/watch-release";
    let mut watcher = C::connect(server).await.expect("watcher connect");
    let mut holder = C::connect(server).await.expect("holder connect");

    let subscribe_response = watcher
        .send_and_receive(&build_lease_subscribe(route), 2000)
        .await
        .expect("subscribe lease watch");
    let (_msg_type, status, data) = parse_lease_response(&subscribe_response);
    assert_eq!(status, 0, "Expected subscribe success");
    let subscription_id = extract_lease_subscription_id(&data).expect("subscription id");

    let acquire_response = holder
        .send_and_receive(&build_lease_acquire_immediate(route, "owner1", 30), 2000)
        .await
        .expect("acquire lease");
    let (_msg_type, status, data) = parse_lease_response(&acquire_response);
    assert_eq!(status, 0, "Expected acquire success");
    let token = parse_lease_token_response(&data).expect("lease token");

    // Act
    let release_response = holder
        .send_and_receive(&build_lease_release(route, "owner1", token), 2000)
        .await
        .expect("release lease");
    let (_msg_type, status, _data) = parse_lease_response(&release_response);
    assert_eq!(status, 0, "Expected release success");

    let notify_frame = watcher.recv_frame(2000).await.expect("lease notify frame");

    // Assert
    let delivery = parse_lease_watch_delivery(&notify_frame).expect("lease watch delivery");
    assert_eq!(delivery.msg_type, 409);
    assert_eq!(delivery.subscription_id, subscription_id);
    assert_eq!(delivery.route, route);
    assert!(
        delivery.payload.is_empty(),
        "Expected empty lease notify payload"
    );
}

async fn should_not_deliver_lease_watch_notification_after_unsubscribe<C>(server: &TestServer)
where
    C: LeaseConnector,
{
    // Arrange
    let route = "lease://test/locks/watch-unsubscribe";
    let mut watcher = C::connect(server).await.expect("watcher connect");
    let mut holder = C::connect(server).await.expect("holder connect");

    let subscribe_response = watcher
        .send_and_receive(&build_lease_subscribe(route), 2000)
        .await
        .expect("subscribe lease watch");
    let (_msg_type, status, _data) = parse_lease_response(&subscribe_response);
    assert_eq!(status, 0, "Expected subscribe success");

    let unsubscribe_response = watcher
        .send_and_receive(&build_lease_unsubscribe(route), 2000)
        .await
        .expect("unsubscribe lease watch");
    let (_msg_type, status, _data) = parse_lease_response(&unsubscribe_response);
    assert_eq!(status, 0, "Expected unsubscribe success");

    let acquire_response = holder
        .send_and_receive(&build_lease_acquire_immediate(route, "owner1", 30), 2000)
        .await
        .expect("acquire lease");
    let (_msg_type, status, data) = parse_lease_response(&acquire_response);
    assert_eq!(status, 0, "Expected acquire success");
    let token = parse_lease_token_response(&data).expect("lease token");

    // Act
    let release_response = holder
        .send_and_receive(&build_lease_release(route, "owner1", token), 2000)
        .await
        .expect("release lease");
    let (_msg_type, status, _data) = parse_lease_response(&release_response);
    assert_eq!(status, 0, "Expected release success");

    // Assert
    let notify_result = watcher.recv_frame(750).await;
    assert!(
        notify_result.is_err(),
        "Expected no lease notify after unsubscribe"
    );
}

async fn should_reject_malformed_lease_subscription_routes<C>(server: &TestServer)
where
    C: LeaseConnector,
{
    // Arrange
    let mut client = C::connect(server).await.expect("connect");
    let invalid_routes = [
        "lease://test/locks/lock*",
        "notice://test/locks/primary",
        "lease://test/locks",
        "lease://test/locks/primary/extra",
        "lease://test//primary",
    ];

    // Act / Assert
    for route in invalid_routes {
        for frame in [build_lease_subscribe(route), build_lease_unsubscribe(route)] {
            let response = client
                .send_and_receive(&frame, 2000)
                .await
                .expect("invalid Lease subscription response");
            let (_message_type, status, data) = parse_lease_response(&response);
            assert_eq!(status, 1, "malformed route must fail: {route}");
            let (code, _message) = fitz::protocol::error_codes::decode_error_body(&data)
                .expect("Lease subscription error envelope");
            assert_eq!(
                code,
                fitz::protocol::error_codes::lease::ERR_INVALID_PATTERN
            );
        }
    }
}

async fn should_accept_wildcard_lease_subscription_routes<C>(server: &TestServer)
where
    C: LeaseConnector,
{
    // Arrange
    let mut client = C::connect(server).await.expect("connect");
    let valid_routes = [
        "lease://acme/renderers/document-123",
        "lease://acme/renderers/*",
        "lease://acme/*/document-123",
        "lease://acme/*/*",
        "lease://*/renderers/*",
        "lease://*/*/*",
        "lease://acme/**",
        "lease://**",
    ];

    // Act / Assert
    for route in valid_routes {
        for frame in [build_lease_subscribe(route), build_lease_unsubscribe(route)] {
            let response = client
                .send_and_receive(&frame, 2000)
                .await
                .expect("wildcard Lease subscription response");
            let (_message_type, status, _data) = parse_lease_response(&response);
            assert_eq!(status, 0, "wildcard selector must be accepted: {route}");
        }
    }
}

async fn should_deliver_lease_watch_notification_to_matching_wildcard_subscription<C>(
    server: &TestServer,
) where
    C: LeaseConnector,
{
    // Arrange
    let selector = "lease://acme/renderers/*";
    let route = "lease://acme/renderers/document-123";
    let other_route = "lease://acme/printers/document-456";
    let mut watcher = C::connect(server).await.expect("watcher connect");
    let mut holder = C::connect(server).await.expect("holder connect");

    let subscribe_response = watcher
        .send_and_receive(&build_lease_subscribe(selector), 2000)
        .await
        .expect("subscribe wildcard lease watch");
    let (_msg_type, status, data) = parse_lease_response(&subscribe_response);
    assert_eq!(status, 0, "Expected wildcard subscribe success");
    let subscription_id = extract_lease_subscription_id(&data).expect("subscription id");

    // Act: acquire a matching route and a non-matching route.
    let acquire_response = holder
        .send_and_receive(
            &build_lease_acquire_immediate(other_route, "owner1", 30),
            2000,
        )
        .await
        .expect("acquire non-matching lease");
    let (_msg_type, status, _data) = parse_lease_response(&acquire_response);
    assert_eq!(status, 0, "Expected non-matching acquire success");

    let acquire_response = holder
        .send_and_receive(&build_lease_acquire_immediate(route, "owner1", 30), 2000)
        .await
        .expect("acquire matching lease");
    let (_msg_type, status, _data) = parse_lease_response(&acquire_response);
    assert_eq!(status, 0, "Expected matching acquire success");

    let notify_frame = watcher
        .recv_frame(2000)
        .await
        .expect("wildcard lease notify frame");

    // Assert: exactly one notification, for the matching concrete route.
    let delivery = parse_lease_watch_delivery(&notify_frame).expect("lease watch delivery");
    assert_eq!(delivery.subscription_id, subscription_id);
    assert_eq!(delivery.route, route);

    let unexpected = watcher.recv_frame(500).await;
    assert!(
        unexpected.is_err(),
        "Expected no second notification for the non-matching route"
    );
}

async fn should_keep_exact_lease_subscription_idempotent<C>(server: &TestServer)
where
    C: LeaseConnector,
{
    // Arrange
    let route = "lease://test/locks/idempotent";
    let mut client = C::connect(server).await.expect("connect");

    // Act
    let first = client
        .send_and_receive(&build_lease_subscribe(route), 2000)
        .await
        .expect("first exact Lease subscription");
    let second = client
        .send_and_receive(&build_lease_subscribe(route), 2000)
        .await
        .expect("duplicate exact Lease subscription");

    // Assert
    let (_, first_status, first_data) = parse_lease_response(&first);
    let (_, second_status, second_data) = parse_lease_response(&second);
    assert_eq!(first_status, 0);
    assert_eq!(second_status, 0);
    assert_eq!(
        extract_lease_subscription_id(&first_data).expect("first Lease subscription id"),
        extract_lease_subscription_id(&second_data).expect("duplicate Lease subscription id")
    );
}

async fn acquire_observer_test_lease<C>(client: &mut C, route: &str, owner_id: &str) -> u64
where
    C: LeaseConnector,
{
    let response = client
        .send_and_receive(&build_lease_acquire_immediate(route, owner_id, 60), 2000)
        .await
        .expect("acquire observer test lease");
    let (_msg_type, status, data) = parse_lease_response(&response);
    assert_eq!(status, 0, "Expected lease acquire success: {route}");
    parse_lease_token_response(&data).expect("lease token")
}

async fn release_observer_test_lease<C>(client: &mut C, route: &str, owner_id: &str, token: u64)
where
    C: LeaseConnector,
{
    let response = client
        .send_and_receive(&build_lease_release(route, owner_id, token), 2000)
        .await
        .expect("release observer test lease");
    let (_msg_type, status, _data) = parse_lease_response(&response);
    assert_eq!(status, 0, "Expected lease release success: {route}");
}

async fn list_observer_test_routes<C>(client: &mut C, selector: &str) -> Vec<String>
where
    C: LeaseConnector,
{
    let mut routes = Vec::new();
    let mut cursor = None;
    loop {
        let frame = match cursor {
            Some((snapshot_id, offset)) => {
                build_lease_list_with_cursor(selector, snapshot_id, offset, 1)
            }
            None => build_lease_list(selector, 1),
        };
        let response = client
            .send_and_receive(&frame, 2000)
            .await
            .expect("list observer test routes");
        let (_msg_type, status, data) = parse_lease_response(&response);
        assert_eq!(status, 0, "Expected Lease LIST success");
        let page = parse_lease_list_page(&data).expect("lease list page");
        routes.extend(page.items.into_iter().map(|item| item.route));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    routes
}

const OBSERVER_SELECTOR: &str = "lease://test/observer/*";
const OBSERVER_ROUTE_A: &str = "lease://test/observer/a";
const OBSERVER_ROUTE_B: &str = "lease://test/observer/b";
const OBSERVER_ROUTE_C: &str = "lease://test/observer/c";
const OBSERVER_ROUTE_D: &str = "lease://test/observer/d";
const OBSERVER_ROUTE_E: &str = "lease://test/observer/e";

struct LeaseObserverSnapshot<C> {
    holder: C,
    watcher: C,
    subscription_id: u64,
    token_a: u64,
    token_b: u64,
    snapshot_id: u64,
    next_offset: u32,
    routes: Vec<String>,
}

async fn begin_lease_observer_snapshot<C>(server: &TestServer) -> LeaseObserverSnapshot<C>
where
    C: LeaseConnector,
{
    let mut holder = C::connect(server).await.expect("holder connect");
    let mut watcher = C::connect(server).await.expect("watcher connect");
    let token_a = acquire_observer_test_lease(&mut holder, OBSERVER_ROUTE_A, "owner-a").await;
    let token_b = acquire_observer_test_lease(&mut holder, OBSERVER_ROUTE_B, "owner-b").await;
    acquire_observer_test_lease(&mut holder, OBSERVER_ROUTE_C, "owner-c").await;

    let subscribe_response = watcher
        .send_and_receive(&build_lease_subscribe(OBSERVER_SELECTOR), 2000)
        .await
        .expect("subscribe before LIST");
    let (_msg_type, status, data) = parse_lease_response(&subscribe_response);
    assert_eq!(status, 0, "Expected wildcard subscription success");
    let subscription_id = extract_lease_subscription_id(&data).expect("subscription id");

    let first_response = watcher
        .send_and_receive(&build_lease_list(OBSERVER_SELECTOR, 1), 2000)
        .await
        .expect("first Lease LIST page");
    let (_msg_type, status, data) = parse_lease_response(&first_response);
    assert_eq!(status, 0, "Expected first LIST page success");
    let first_page = parse_lease_list_page(&data).expect("first Lease LIST page");
    assert_eq!(first_page.items.len(), 1);
    let (snapshot_id, next_offset) = first_page.next_cursor.expect("continuation cursor");

    LeaseObserverSnapshot {
        holder,
        watcher,
        subscription_id,
        token_a,
        token_b,
        snapshot_id,
        next_offset,
        routes: vec![first_page.items[0].route.clone()],
    }
}

async fn reconcile_lease_observer_changes<C>(state: &mut LeaseObserverSnapshot<C>)
where
    C: LeaseConnector,
{
    release_observer_test_lease(
        &mut state.holder,
        OBSERVER_ROUTE_A,
        "owner-a",
        state.token_a,
    )
    .await;
    acquire_observer_test_lease(&mut state.holder, OBSERVER_ROUTE_D, "owner-d").await;

    // Consume the notifications as wake-up hints, then finish the original snapshot.
    let mut changed_routes = Vec::new();
    for _ in 0..2 {
        let frame = state
            .watcher
            .recv_frame(2000)
            .await
            .expect("Lease watch change notification");
        let delivery = parse_lease_watch_delivery(&frame).expect("Lease watch delivery");
        assert_eq!(delivery.subscription_id, state.subscription_id);
        changed_routes.push(delivery.route);
    }
    changed_routes.sort();
    assert_eq!(
        changed_routes,
        [OBSERVER_ROUTE_A.to_string(), OBSERVER_ROUTE_D.to_string()]
    );

    let mut offset = state.next_offset;
    loop {
        let response = state
            .watcher
            .send_and_receive(
                &build_lease_list_with_cursor(OBSERVER_SELECTOR, state.snapshot_id, offset, 1),
                2000,
            )
            .await
            .expect("continue Lease LIST snapshot");
        let (_msg_type, status, data) = parse_lease_response(&response);
        assert_eq!(status, 0, "Expected continuation page success");
        let page = parse_lease_list_page(&data).expect("Lease LIST continuation page");
        state
            .routes
            .extend(page.items.into_iter().map(|item| item.route));
        match page.next_cursor {
            Some((next_snapshot, next_offset)) => {
                assert_eq!(next_snapshot, state.snapshot_id);
                offset = next_offset;
            }
            None => break,
        }
    }
    state.routes.sort();
    assert_eq!(
        state.routes,
        [
            OBSERVER_ROUTE_A.to_string(),
            OBSERVER_ROUTE_B.to_string(),
            OBSERVER_ROUTE_C.to_string()
        ],
        "A paged LIST must retain its original snapshot across changes"
    );

    let mut current_routes = list_observer_test_routes(&mut state.watcher, OBSERVER_SELECTOR).await;
    current_routes.sort();
    assert_eq!(
        current_routes,
        [
            OBSERVER_ROUTE_B.to_string(),
            OBSERVER_ROUTE_C.to_string(),
            OBSERVER_ROUTE_D.to_string()
        ],
        "A fresh LIST reconciles state after notification handling"
    );
}

async fn should_recover_lease_watch_state_after_reconnect<C>(server: &TestServer)
where
    C: LeaseConnector,
{
    // Arrange
    let mut state = begin_lease_observer_snapshot::<C>(server).await;

    // Act
    reconcile_lease_observer_changes(&mut state).await;
    drop(state.watcher);
    server
        .wait_for_session_count(1)
        .await
        .expect("watcher session close");
    let token_b = state.token_b;
    release_observer_test_lease(&mut state.holder, OBSERVER_ROUTE_B, "owner-b", token_b).await;
    acquire_observer_test_lease(&mut state.holder, OBSERVER_ROUTE_E, "owner-e").await;

    let mut reconnected_watcher = C::connect(server).await.expect("reconnected watcher");
    let subscribe_response = reconnected_watcher
        .send_and_receive(&build_lease_subscribe(OBSERVER_SELECTOR), 2000)
        .await
        .expect("subscribe after reconnect");
    let (_msg_type, status, _data) = parse_lease_response(&subscribe_response);
    assert_eq!(status, 0, "Expected resubscribe success");

    // Assert
    let mut recovered_routes =
        list_observer_test_routes(&mut reconnected_watcher, OBSERVER_SELECTOR).await;
    recovered_routes.sort();
    assert_eq!(
        recovered_routes,
        [
            OBSERVER_ROUTE_C.to_string(),
            OBSERVER_ROUTE_D.to_string(),
            OBSERVER_ROUTE_E.to_string()
        ],
        "A new session recovers current state from LIST after missed changes"
    );
    assert!(
        reconnected_watcher.recv_frame(250).await.is_err(),
        "A new subscription must not replay changes from the disconnected session"
    );
}

// ===== TCP TESTS =====

#[tokio::test]
async fn should_deliver_lease_watch_notification_after_release_tcp() {
    let server = TestServer::start().await.expect("start");
    should_deliver_lease_watch_notification_after_release::<TcpLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_not_deliver_lease_watch_notification_after_unsubscribe_tcp() {
    let server = TestServer::start().await.expect("start");
    should_not_deliver_lease_watch_notification_after_unsubscribe::<TcpLeaseConnector>(&server)
        .await;
}

#[tokio::test]
async fn should_reject_malformed_lease_subscription_routes_tcp() {
    let server = TestServer::start().await.expect("start");
    should_reject_malformed_lease_subscription_routes::<TcpLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_accept_wildcard_lease_subscription_routes_tcp() {
    let server = TestServer::start().await.expect("start");
    should_accept_wildcard_lease_subscription_routes::<TcpLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_deliver_lease_watch_notification_to_matching_wildcard_subscription_tcp() {
    // Arrange
    let server = TestServer::start().await.expect("start");
    // Act
    should_deliver_lease_watch_notification_to_matching_wildcard_subscription::<TcpLeaseConnector>(
        &server,
    )
    .await;
    // Assert
    // The shared transport scenario checks the delivered notification.
}

#[tokio::test]
async fn should_keep_exact_lease_subscription_idempotent_tcp() {
    let server = TestServer::start().await.expect("start");
    should_keep_exact_lease_subscription_idempotent::<TcpLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_recover_lease_watch_state_after_reconnect_tcp() {
    let server = TestServer::start().await.expect("start");
    should_recover_lease_watch_state_after_reconnect::<TcpLeaseConnector>(&server).await;
}

// ===== WEBSOCKET TESTS =====

#[tokio::test]
async fn should_deliver_lease_watch_notification_after_release_ws() {
    let server = TestServer::start().await.expect("start");
    should_deliver_lease_watch_notification_after_release::<WsLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_not_deliver_lease_watch_notification_after_unsubscribe_ws() {
    let server = TestServer::start().await.expect("start");
    should_not_deliver_lease_watch_notification_after_unsubscribe::<WsLeaseConnector>(&server)
        .await;
}

#[tokio::test]
async fn should_reject_malformed_lease_subscription_routes_ws() {
    let server = TestServer::start().await.expect("start");
    should_reject_malformed_lease_subscription_routes::<WsLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_accept_wildcard_lease_subscription_routes_ws() {
    let server = TestServer::start().await.expect("start");
    should_accept_wildcard_lease_subscription_routes::<WsLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_deliver_lease_watch_notification_to_matching_wildcard_subscription_ws() {
    // Arrange
    let server = TestServer::start().await.expect("start");
    // Act
    should_deliver_lease_watch_notification_to_matching_wildcard_subscription::<WsLeaseConnector>(
        &server,
    )
    .await;
    // Assert
    // The shared transport scenario checks the delivered notification.
}

#[tokio::test]
async fn should_keep_exact_lease_subscription_idempotent_ws() {
    let server = TestServer::start().await.expect("start");
    should_keep_exact_lease_subscription_idempotent::<WsLeaseConnector>(&server).await;
}

#[tokio::test]
async fn should_recover_lease_watch_state_after_reconnect_ws() {
    let server = TestServer::start().await.expect("start");
    should_recover_lease_watch_state_after_reconnect::<WsLeaseConnector>(&server).await;
}
