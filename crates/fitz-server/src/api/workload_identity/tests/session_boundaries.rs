use super::*;

#[tokio::test]
async fn should_connect_with_fresh_workload_token_after_expired_connect_is_rejected() {
    // Arrange
    let fixture = Fixture::new();
    let (ingress, config, runtime) = ready_runtime(&fixture.config());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let listener =
        spawn_tcp_listener_with_bound_socket(socket, ingress.clone(), &config, runtime).unwrap();
    let mut expired = fixture.claims();
    expired["exp"] = json!(1);
    let mut first = TcpStream::connect(addr).await.unwrap();

    // Act
    let rejected = tcp_connect(&mut first, &fixture.sign(&expired)).await;
    drop(first);
    let mut second = TcpStream::connect(addr).await.unwrap();
    let accepted = tcp_connect(&mut second, &fixture.sign(&fixture.claims())).await;

    // Assert
    assert_eq!(
        MessageHeader::decode_wire3(&rejected).unwrap().message_type,
        control::CONNECT_REJECTED
    );
    assert_eq!(
        MessageHeader::decode_wire3(&accepted).unwrap().message_type,
        control::HELLO
    );
    assert_eq!(
        ingress
            .active_sessions()
            .into_iter()
            .filter(|session| session.authenticated)
            .count(),
        1
    );
    drop(second);
    stop(listener).await;
}

#[tokio::test]
async fn should_deny_the_admin_api_given_a_valid_workload_token() {
    // Arrange
    let fixture = Fixture::new();
    let valid = fixture.sign(&fixture.claims());
    assert!(fixture.trust.verify(&valid, &fixture.issuer).await.is_ok());
    let (ingress, config, mut runtime) = ready_runtime(&fixture.config());
    runtime.admin_auth = Arc::new(crate::api::admin::auth::AdminAuth::protected_for_tests());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let listener =
        spawn_http_listener_with_bound_socket(socket, ingress, &config, runtime, vec![]).unwrap();

    // Act
    let response = reqwest::Client::new()
        .get(format!("http://{addr}/api/v1/session"))
        .bearer_auth(valid)
        .send()
        .await
        .unwrap();

    // Assert
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    stop(listener).await;
}
