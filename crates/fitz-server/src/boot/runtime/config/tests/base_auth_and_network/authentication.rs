use super::*;

#[test]
#[serial]
pub(super) fn should_reject_public_bind_without_external_tls_ack_when_auth_required() {
    with_config_env(&[], || {
        // Arrange
        let config = auth_ready_config()
            .with_bind_addr("0.0.0.0".to_string())
            .with_assume_external_tls(false);

        // Act
        let result = config.validate();

        // Assert
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("FITZ_ASSUME_EXTERNAL_TLS=true is required"));
        assert!(!config.assume_external_tls());
    });
}

#[test]
#[serial]
pub(super) fn should_allow_public_bind_with_external_tls_ack_when_auth_required() {
    with_config_env(
        &[("FITZ_WS_ALLOWED_ORIGINS", "https://app.example.com")],
        || {
            // Arrange
            let config = auth_ready_config()
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(true);

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_ok());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_allow_public_bind_with_local_loopback_edge_ack_when_auth_required() {
    with_config_env(
        &[
            ("FITZ_ASSUME_LOCAL_LOOPBACK_EDGE", "true"),
            ("FITZ_WS_ALLOWED_ORIGINS", "http://127.0.0.1:4090"),
        ],
        || {
            // Arrange
            let config = auth_ready_config().with_bind_addr("0.0.0.0".to_string());

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_ok());
            assert!(!config.assume_external_tls());
            assert!(config.assume_local_loopback_edge());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_non_loopback_origin_with_local_loopback_edge_ack() {
    with_config_env(
        &[
            ("FITZ_ASSUME_LOCAL_LOOPBACK_EDGE", "true"),
            ("FITZ_WS_ALLOWED_ORIGINS", "https://app.example.com"),
        ],
        || {
            // Arrange
            let config = auth_ready_config().with_bind_addr("0.0.0.0".to_string());

            // Act
            let result = config.validate();

            // Assert
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_ASSUME_LOCAL_LOOPBACK_EDGE requires loopback"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_external_tls_and_local_loopback_edge_acks_together() {
    with_config_env(
        &[
            ("FITZ_ASSUME_EXTERNAL_TLS", "true"),
            ("FITZ_ASSUME_LOCAL_LOOPBACK_EDGE", "true"),
            ("FITZ_WS_ALLOWED_ORIGINS", "http://127.0.0.1:4090"),
        ],
        || {
            // Arrange
            let config = auth_ready_config().with_bind_addr("0.0.0.0".to_string());

            // Act
            let result = config.validate();

            // Assert
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_ASSUME_EXTERNAL_TLS and FITZ_ASSUME_LOCAL_LOOPBACK_EDGE are mutually exclusive"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_public_admin_origin_with_local_loopback_edge_ack() {
    with_config_env(
        &[
            ("FITZ_ADMIN_AUTH_MODE", "open"),
            ("FITZ_ADMIN_PUBLIC_ORIGIN", "https://admin.example.com"),
            ("FITZ_ASSUME_LOCAL_LOOPBACK_EDGE", "true"),
            ("FITZ_WS_ALLOWED_ORIGINS", "http://127.0.0.1:4090"),
        ],
        || {
            // Arrange
            let config = BootConfig::new()
                .with_auth_config(crate::auth::AuthConfig::Disabled)
                .with_bind_addr("0.0.0.0".to_string());

            // Act
            let result = config.validate();

            // Assert
            assert!(result.unwrap_err().to_string().contains(
                "FITZ_ASSUME_LOCAL_LOOPBACK_EDGE requires a loopback FITZ_ADMIN_PUBLIC_ORIGIN"
            ));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_public_auth_bind_with_empty_ws_allowed_origins() {
    with_config_env(&[], || {
        // Arrange
        let config = auth_ready_config()
            .with_bind_addr("0.0.0.0".to_string())
            .with_assume_external_tls(true)
            .with_ws_allowed_origins(Vec::new());

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("FITZ_WS_ALLOWED_ORIGINS is required"));
    });
}

#[test]
#[serial]
pub(super) fn should_allow_public_auth_bind_with_ws_allowed_origins() {
    with_config_env(
        &[("FITZ_WS_ALLOWED_ORIGINS", "https://app.example.com")],
        || {
            // Arrange
            let config = auth_ready_config()
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(true);

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_ok());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_allow_loopback_bind_without_external_tls_when_auth_required() {
    // Arrange
    let config = auth_ready_config()
        .with_bind_addr("127.0.0.1".to_string())
        .with_assume_external_tls(false);

    // Act
    let result = config.validate();

    // Assert
    assert!(result.is_ok());
}

#[test]
#[serial]
pub(super) fn should_reject_public_bind_without_external_tls_ack_when_protected_admin_configured() {
    with_config_env(
        &[
            ("FITZ_ROOT_PASSWORD", "pwd123"),
            ("FITZ_ADMIN_PUBLIC_ORIGIN", "https://admin.example.com"),
        ],
        || {
            // Arrange
            let config = BootConfig::new()
                .with_auth_config(crate::auth::AuthConfig::Disabled)
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(false);

            // Act
            let result = config.validate();

            // Assert
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_ASSUME_EXTERNAL_TLS=true is required"));
            assert!(!config.assume_external_tls());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_allow_loopback_bind_without_external_tls_when_protected_admin_configured() {
    with_config_env(&[("FITZ_ROOT_PASSWORD", "pwd123")], || {
        // Arrange
        let config = BootConfig::new()
            .with_auth_config(crate::auth::AuthConfig::Disabled)
            .with_bind_addr("127.0.0.1".to_string())
            .with_assume_external_tls(false);

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_ok());
    });
}

#[test]
#[serial]
pub(super) fn should_allow_public_bind_with_external_tls_ack_when_protected_admin_configured() {
    with_config_env(
        &[
            ("FITZ_ROOT_PASSWORD", "pwd123"),
            ("FITZ_ADMIN_PUBLIC_ORIGIN", "https://admin.example.com"),
        ],
        || {
            // Arrange
            let config = BootConfig::new()
                .with_auth_config(crate::auth::AuthConfig::Disabled)
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(true);

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_ok());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_public_protected_admin_without_public_origin() {
    with_config_env(&[("FITZ_ROOT_PASSWORD", "pwd123")], || {
        // Arrange
        let config = BootConfig::new()
            .with_auth_config(crate::auth::AuthConfig::Disabled)
            .with_bind_addr("0.0.0.0".to_string())
            .with_assume_external_tls(true);

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("FITZ_ADMIN_PUBLIC_ORIGIN is required"));
    });
}

#[test]
#[serial]
pub(super) fn should_reject_insecure_public_admin_origin() {
    with_config_env(
        &[
            ("FITZ_ROOT_PASSWORD", "pwd123"),
            ("FITZ_ADMIN_PUBLIC_ORIGIN", "http://admin.example.com"),
        ],
        || {
            // Arrange
            let config = BootConfig::new()
                .with_auth_config(crate::auth::AuthConfig::Disabled)
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(true);

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_ADMIN_PUBLIC_ORIGIN must use https"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_insecure_admin_cookie_on_public_bind() {
    with_config_env(
        &[
            ("FITZ_ROOT_PASSWORD", "pwd123"),
            ("FITZ_ADMIN_PUBLIC_ORIGIN", "https://admin.example.com"),
            ("FITZ_ADMIN_COOKIE_SECURE", "false"),
        ],
        || {
            // Arrange
            let config = BootConfig::new()
                .with_auth_config(crate::auth::AuthConfig::Disabled)
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(true);

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_ADMIN_COOKIE_SECURE=false is only allowed on loopback"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_allow_public_bind_without_external_tls_when_admin_open_mode_configured() {
    with_config_env(
        &[
            ("FITZ_ADMIN_AUTH_MODE", "open"),
            ("FITZ_ROOT_PASSWORD", "pwd123"),
        ],
        || {
            // Arrange
            let config = BootConfig::new()
                .with_auth_config(crate::auth::AuthConfig::Disabled)
                .with_bind_addr("0.0.0.0".to_string())
                .with_assume_external_tls(false);

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_ok());
        },
    );
}
