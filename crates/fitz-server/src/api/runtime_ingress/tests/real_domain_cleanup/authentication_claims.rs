use super::*;

#[tokio::test]
async fn should_reject_non_connect_before_auth() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth();
    let session = make_session_info(4, TransportKind::WebSocket);
    ingress.on_open(session).await.unwrap();

    // Act
    let decision = ingress
        .on_frame(
            4,
            ChannelId::Pub,
            crate::protocol::message::MessageType::new(100),
            Bytes::from("payload"),
            None,
        )
        .await;

    // Assert
    assert!(matches!(decision, IngressDecision::Close(_)));
}

#[tokio::test]
async fn should_reject_control_non_connect_before_auth() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth();
    let session = make_session_info(5, TransportKind::WebSocket);
    ingress.on_open(session).await.unwrap();

    // Act
    // Control message with wrong type
    let decision = ingress
        .on_frame(
            5,
            ChannelId::Control,
            crate::protocol::message::MessageType::new(2),
            Bytes::from("payload"),
            None,
        )
        .await;

    // Assert
    assert!(matches!(decision, IngressDecision::Close(_)));
}

#[test]
fn should_retrieve_session_info() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth();
    let session = make_session_info(42, TransportKind::Tcp);

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session.clone()).await.unwrap();
    });
    let retrieved = ingress.get_session(42);

    // Assert
    assert!(retrieved.is_some());
    assert_eq!(retrieved.unwrap().session_id, 42);
}

#[test]
fn should_set_permissions_on_connect_with_valid_token() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth().with_route_family_map(&[("acme-prod", 1)]);
    let session = make_session_info(50, TransportKind::Tcp);

    let payload = serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "user:42",
        "exp": 9_999_999_999_u64,
        "tid": "acme-prod",
        "permissions": ["notice://prod/orders/**#read"]
    });
    let jwt = signed_jwks_jwt(payload);

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session.clone()).await.unwrap();
        let decision = ingress
            .on_frame(
                50,
                ChannelId::Control,
                crate::protocol::message::MessageType::CONNECT,
                connect_payload(&jwt),
                None,
            )
            .await;

        // Assert
        assert_eq!(decision, IngressDecision::Accept);
    });

    // Assert: permissions snapshot updated
    let retrieved = ingress.get_session(50).unwrap();
    assert!(retrieved.permissions_snapshot.allows(
        &crate::runtime::routing::Route::new("notice://prod/orders/create"),
        crate::auth::Access::Read
    ));
}

#[test]
fn should_set_permissions_on_connect_for_auth0_shape() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth()
        .with_auth_claims_config(crate::auth::AuthClaimsConfig::new(
            "org_id",
            None,
            crate::auth::DEFAULT_ROLE_CLAIM,
        ))
        .with_route_family_resolver(crate::auth::RouteFamilyResolverConfig::from_mappings(
            "org_id",
            [("org_acme", 2)],
        ))
        .with_route_families(&[1, 2]);
    let session = make_session_info(57, TransportKind::Tcp);
    let jwt = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "auth0|user-1",
        "exp": 9_999_999_999_u64,
        "org_id": "org_acme",
        "permissions": ["notice://prod/orders/**#read"]
    }));

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        assert_eq!(
            ingress
                .on_frame(
                    57,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt),
                    None
                )
                .await,
            IngressDecision::Accept
        );
    });

    // Assert
    let retrieved = ingress.get_session(57).unwrap();
    assert_eq!(retrieved.route_family.id(), 2);
    assert!(retrieved.permissions_snapshot.allows(
        &crate::runtime::routing::Route::new("notice://prod/orders/1"),
        crate::auth::Access::Read
    ));
}

#[test]
fn should_set_permissions_on_connect_for_entra_delegated_shape() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth()
        .with_route_family_map(&[("entra-tenant-1", 2)])
        .with_route_families(&[1, 2]);
    let session = make_session_info(58, TransportKind::Tcp);
    let jwt = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "entra-user-1",
        "exp": 9_999_999_999_u64,
        "tid": "entra-tenant-1",
        "scp": "notice.read"
    }));

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        assert_eq!(
            ingress
                .on_frame(
                    58,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt),
                    None
                )
                .await,
            IngressDecision::Accept
        );
    });

    // Assert
    let retrieved = ingress.get_session(58).unwrap();
    assert_eq!(retrieved.route_family.id(), 2);
    assert!(retrieved.permissions_snapshot.allows(
        &crate::runtime::routing::Route::new("notice://prod/orders/1"),
        crate::auth::Access::Read
    ));
}

#[test]
fn should_set_permissions_on_connect_for_entra_app_only_shape() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth()
        .with_route_family_map(&[("entra-tenant-2", 2)])
        .with_route_families(&[1, 2]);
    let session = make_session_info(59, TransportKind::Tcp);
    let jwt = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "service-principal-1",
        "exp": 9_999_999_999_u64,
        "tid": "entra-tenant-2",
        "roles": ["queue.read"]
    }));

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        assert_eq!(
            ingress
                .on_frame(
                    59,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt),
                    None
                )
                .await,
            IngressDecision::Accept
        );
    });

    // Assert
    let retrieved = ingress.get_session(59).unwrap();
    assert_eq!(retrieved.route_family.id(), 2);
    assert!(retrieved.permissions_snapshot.allows(
        &crate::runtime::routing::Route::new("queue://prod/orders/1"),
        crate::auth::Access::Read
    ));
}

#[test]
fn should_set_permissions_on_connect_for_cognito_shape() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth()
        .with_auth_claims_config(crate::auth::AuthClaimsConfig::new(
            "custom:tenant_id",
            None,
            crate::auth::DEFAULT_ROLE_CLAIM,
        ))
        .with_route_family_resolver(crate::auth::RouteFamilyResolverConfig::from_mappings(
            "custom:tenant_id",
            [("acme-prod", 2)],
        ))
        .with_route_families(&[1, 2]);
    let session = make_session_info(64, TransportKind::Tcp);
    let jwt = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "cognito-user-1",
        "exp": 9_999_999_999_u64,
        "custom:tenant_id": "acme-prod",
        "scope": "fitz/kv.read"
    }));

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        assert_eq!(
            ingress
                .on_frame(
                    64,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt),
                    None
                )
                .await,
            IngressDecision::Accept
        );
    });

    // Assert
    let retrieved = ingress.get_session(64).unwrap();
    assert_eq!(retrieved.route_family.id(), 2);
    assert!(retrieved.permissions_snapshot.allows(
        &crate::runtime::routing::Route::new("kv://prod/orders/1"),
        crate::auth::Access::Read
    ));
}

#[test]
fn should_set_permissions_on_connect_for_okta_shape() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth()
        .with_auth_claims_config(crate::auth::AuthClaimsConfig::new(
            "https://fitz.example.com/identity",
            Some("https://fitz.example.com/claims".to_string()),
            crate::auth::DEFAULT_ROLE_CLAIM,
        ))
        .with_route_family_resolver(crate::auth::RouteFamilyResolverConfig::from_mappings(
            "https://fitz.example.com/identity",
            [("okta-acme", 2)],
        ))
        .with_route_families(&[1, 2]);
    let session = make_session_info(65, TransportKind::Tcp);
    let jwt = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "okta-user-1",
        "exp": 9_999_999_999_u64,
        "https://fitz.example.com/identity": "okta-acme",
        "https://fitz.example.com/claims": {
            "permissions": ["notice://prod/orders/**#write"]
        }
    }));

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        assert_eq!(
            ingress
                .on_frame(
                    65,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt),
                    None
                )
                .await,
            IngressDecision::Accept
        );
    });

    // Assert
    let retrieved = ingress.get_session(65).unwrap();
    assert_eq!(retrieved.route_family.id(), 2);
    assert!(retrieved.permissions_snapshot.allows(
        &crate::runtime::routing::Route::new("notice://prod/orders/1"),
        crate::auth::Access::Write
    ));
}

#[test]
fn should_assign_route_families_from_verified_claims() {
    // Arrange
    let ingress = runtime_ingress_with_jwks_auth()
        .with_route_families(&[1, 2])
        .with_route_family_map(&[("tenant-a", 2), ("tenant-b", 1)]);
    let session_a = make_session_info(52, TransportKind::Tcp);
    let session_b = make_session_info(53, TransportKind::Tcp);

    let jwt_a = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "user:a",
        "exp": 9_999_999_999_u64,
        "tid": "tenant-a",
        "permissions": ["notice://tenant-a/**#read"]
    }));
    let jwt_b = signed_jwks_jwt(serde_json::json!({
        "iss": "",
        "aud": "fitz-broker",
        "sub": "user:b",
        "exp": 9_999_999_999_u64,
        "tid": "tenant-b",
        "permissions": ["notice://tenant-b/**#read"]
    }));

    // Act
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        ingress.on_open(session_a).await.unwrap();
        ingress.on_open(session_b).await.unwrap();

        assert_eq!(
            ingress
                .on_frame(
                    52,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt_a),
                    None
                )
                .await,
            IngressDecision::Accept
        );
        assert_eq!(
            ingress
                .on_frame(
                    53,
                    ChannelId::Control,
                    crate::protocol::message::MessageType::CONNECT,
                    connect_payload(&jwt_b),
                    None
                )
                .await,
            IngressDecision::Accept
        );
    });

    // Assert
    let session_a = ingress.get_session(52).unwrap();
    let session_b = ingress.get_session(53).unwrap();
    assert_ne!(session_a.route_family, session_b.route_family);
    assert_eq!(session_a.route_family.id(), 2);
    assert_eq!(session_b.route_family.id(), 1);
}
