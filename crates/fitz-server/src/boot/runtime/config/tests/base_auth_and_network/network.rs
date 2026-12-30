use super::*;

#[test]
#[serial]
pub(super) fn should_read_listener_ports_from_environment() {
    // Arrange
    let overrides = [("FITZ_HTTP_PORT", "6080"), ("FITZ_TCP_PORT", "6081")];

    // Act
    let config = with_config_env(&overrides, BootConfig::default);

    // Assert
    assert_eq!(config.http_port, 6080);
    assert_eq!(config.tcp_port, 6081);
}

#[test]
#[serial]
pub(super) fn should_read_tcp_enabled_from_environment() {
    // Arrange
    let overrides = [("FITZ_TCP_ENABLED", "false")];

    // Act
    let config = with_config_env(&overrides, BootConfig::default);

    // Assert
    assert!(!config.tcp_enabled);
}

#[test]
#[serial]
pub(super) fn should_reject_invalid_tcp_enabled_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            ("FITZ_TCP_ENABLED", "maybe"),
        ],
        || {
            // Arrange
            let config = BootConfig::default();

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_TCP_ENABLED must be true or false"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_read_ws_allowed_origins_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            (
                "FITZ_WS_ALLOWED_ORIGINS",
                "https://app.example.com,http://localhost:3000",
            ),
        ],
        || {
            // Arrange

            // Act
            let config = BootConfig::default();

            // Assert
            assert_eq!(config.ws_allowed_origins.len(), 2);
            assert_eq!(
                config.ws_allowed_origins[0].as_str(),
                "https://app.example.com"
            );
            assert_eq!(
                config.ws_allowed_origins[1].as_str(),
                "http://localhost:3000"
            );
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_invalid_ws_allowed_origins_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            ("FITZ_WS_ALLOWED_ORIGINS", "https://app.example.com/path"),
        ],
        || {
            // Arrange
            let config = BootConfig::default();

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_WS_ALLOWED_ORIGINS"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_preserve_invalid_ws_allowed_origins_error_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            ("FITZ_WS_ALLOWED_ORIGINS", "https://app.example.com/path"),
        ],
        || {
            // Arrange

            // Act
            let config = BootConfig::default();

            // Assert
            assert!(config.ws_allowed_origins_error.is_some());
            assert!(config
                .ws_allowed_origins_error
                .as_deref()
                .unwrap()
                .contains("FITZ_WS_ALLOWED_ORIGINS"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_ws_allowed_origin_with_trailing_slash_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            ("FITZ_WS_ALLOWED_ORIGINS", "https://app.example.com/"),
        ],
        || {
            // Arrange
            let config = BootConfig::default();

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_WS_ALLOWED_ORIGINS"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_admin_public_origin_with_trailing_slash_from_environment() {
    with_config_env(
        &[
            ("FITZ_ROOT_PASSWORD", "pwd123"),
            ("FITZ_ADMIN_PUBLIC_ORIGIN", "https://admin.example.com/"),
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
                .contains("FITZ_ADMIN_PUBLIC_ORIGIN"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_allow_localhost_http_ws_allowed_origin() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            ("FITZ_WS_ALLOWED_ORIGINS", "http://localhost:3000"),
        ],
        || {
            // Arrange
            let config = BootConfig::default();

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_ok());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_public_http_ws_allowed_origin() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            ("FITZ_WS_ALLOWED_ORIGINS", "http://app.example.com"),
        ],
        || {
            // Arrange
            let config = BootConfig::default();

            // Act
            let result = config.validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("FITZ_WS_ALLOWED_ORIGINS entries must use https"));
        },
    );
}

#[test]
#[serial]
pub(super) fn should_read_storage_memtable_bytes_from_environment() {
    with_config_env(&[("FITZ_STORAGE_MEMTABLE_MIB", "8")], || {
        // Arrange

        // Act
        let config = BootConfig::default().with_auth_config(crate::auth::AuthConfig::Disabled);

        // Assert
        assert_eq!(
            config.storage_memtable,
            StorageMemtableConfig::Bytes(8 * 1024 * 1024)
        );
        assert_eq!(config.storage_memtable_bytes(), Some(8 * 1024 * 1024));
        assert!(config.validate().is_ok());
    });
}

#[test]
#[serial]
pub(super) fn should_read_midge_resource_budgets_from_environment() {
    with_config_env(
        &[
            ("FITZ_STORAGE_MEMORY_BUDGET_MIB", "256"),
            ("FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_MIB", "512"),
            ("FITZ_STORAGE_CPU_MILLICORES", "750"),
        ],
        || {
            // Arrange
            // Act
            let config = BootConfig::default().with_auth_config(crate::auth::AuthConfig::Disabled);

            // Assert
            assert_eq!(config.storage_memory_budget_bytes, Some(256 * 1024 * 1024));
            assert_eq!(
                config.storage_cloud_wal_recovery_memory_bytes,
                Some(512 * 1024 * 1024)
            );
            assert_eq!(config.storage_cpu_millicores, Some(750));
            assert!(config.validate().is_ok());
        },
    );
}

#[test]
#[serial]
fn should_keep_a_configuration_fixture_out_of_other_threads() {
    // Arrange
    const KEY: &str = "FITZ_STORAGE_MODE";
    let outside = std::env::var_os(KEY);

    // Act
    let seen_by_parallel_test = with_env(&[KEY], &[(KEY, "cloud")], || {
        std::thread::spawn(|| std::env::var_os(KEY))
            .join()
            .expect("reader thread")
    });

    // Assert
    assert_eq!(seen_by_parallel_test, outside);
}

#[test]
#[serial]
fn should_read_max_message_limit_in_whole_kib() {
    with_config_env(&[(ENV_MAX_MESSAGE_KIB, "2048")], || {
        // Arrange

        // Act
        let config = BootConfig::new();

        // Assert
        assert_eq!(config.max_frame_size, 2 * 1024 * 1024);
    });
}

#[test]
#[serial]
fn should_reject_malformed_max_message_bytes_at_startup() {
    with_config_env(&[(ENV_MAX_MESSAGE_KIB, "1.5MiB")], || {
        // Arrange
        let config = BootConfig::new().with_auth_config(crate::auth::AuthConfig::Disabled);

        // Act
        let result = config.validate();

        // Assert
        let error = result.unwrap_err().to_string();
        assert!(error.contains(ENV_MAX_MESSAGE_KIB), "{error}");
    });
}
