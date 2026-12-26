use super::*;

#[test]
#[serial]
fn should_restore_lookups_when_configuration_fixture_panics() {
    // Arrange
    const KEY: &str = "FITZ_TEST_CONFIG_ENV_RESTORE";
    let previous = crate::process_env::var_os(KEY);

    // Act
    let result = std::panic::catch_unwind(|| {
        with_env(&[], &[(KEY, "temporary")], || panic!("fixture panic"));
    });

    // Assert
    assert!(result.is_err());
    assert_eq!(crate::process_env::var_os(KEY), previous);
}

#[test]
#[serial]
pub(super) fn should_create_default_boot_config() {
    // Arrange

    // Act
    let config = with_config_env(&[], BootConfig::default);

    // Assert
    assert_eq!(config.tcp_port, prelude::DEFAULT_TCP_PORT);
    assert_eq!(config.http_port, prelude::DEFAULT_HTTP_PORT);
    assert!(config.tcp_enabled);
    assert_eq!(config.bind_addr, "0.0.0.0");
    assert_eq!(config.max_connections, 10_000);
    assert_eq!(config.cloud_durability, CloudDurabilityMode::Background);
    assert_eq!(config.storage_memtable, StorageMemtableConfig::Auto);
    assert_eq!(config.queue_loss_window_ms, DEFAULT_QUEUE_LOSS_WINDOW_MS);
    assert_eq!(
        config.schedule_preload_timeout(),
        crate::domains::schedule::DEFAULT_SCHEDULE_PRELOAD_TIMEOUT
    );
    assert_eq!(
        config.queue_write_policy(),
        crate::domains::WritePolicy::BestEffort
    );
    assert_eq!(config.drain_grace_seconds, DEFAULT_DRAIN_GRACE_SECONDS);
    assert_eq!(config.drain_close_reason, DEFAULT_DRAIN_CLOSE_REASON);
    assert!(!config.assume_external_tls());
    assert!(!config.assume_local_loopback_edge());
    assert_eq!(config.route_families, vec![1]);
    assert_eq!(
        config.auth_claims_config.identity_claim,
        crate::auth::DEFAULT_ROUTE_FAMILY_CLAIM
    );
    assert!(config.route_family_resolver.mappings.is_empty());
    assert_eq!(
        config.stream_storage_layout,
        StreamStorageLayout::PromotionFrontier
    );
}

#[test]
#[serial]
fn should_accept_legacy_fast_queue_setting_as_best_effort() {
    with_config_env(&[(ENV_QUEUE_WRITE_POLICY, "fast")], || {
        // Arrange
        let config = BootConfig::default();

        // Act
        let policy = config.queue_write_policy();

        // Assert
        assert!(config.queue_write_policy_error.is_none());
        assert_eq!(policy, crate::domains::WritePolicy::BestEffort);
    });
}

#[test]
#[serial]
pub(super) fn should_default_idle_transaction_ttl_to_twenty_seconds() {
    // Arrange

    // Act
    let config = with_config_env(&[], BootConfig::default);

    // Assert
    assert_eq!(config.kv_idle_transaction_ttl_seconds, 20);
}

#[test]
#[serial]
pub(super) fn should_accept_configured_idle_transaction_ttl() {
    with_config_env(&[("FITZ_KV_IDLE_TRANSACTION_TTL_SECS", "300")], || {
        // Arrange
        let config = BootConfig::new();

        // Act
        let ttl = config.kv_idle_transaction_ttl_seconds;

        // Assert
        assert_eq!(ttl, 300);
    });
}

#[test]
#[serial]
pub(super) fn should_use_implicit_local_ws_allowed_origins_by_default() {
    with_config_env(&[("FITZ_AUTH_REQUIRED", "false")], || {
        // Arrange

        // Act
        let config = BootConfig::default();

        // Assert
        let origins = config
            .ws_allowed_origins
            .iter()
            .map(crate::api::origin::ExactOrigin::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            origins,
            vec![
                "http://localhost:3000",
                "http://127.0.0.1:3000",
                "http://localhost:4090",
                "http://127.0.0.1:4090",
            ]
        );
    });
}

#[test]
pub(super) fn should_customize_boot_config() {
    // Arrange

    // Act
    let config = BootConfig::new()
        .with_tcp_port(5091)
        .with_tcp_enabled(false)
        .with_http_port(5090)
        .with_bind_addr("127.0.0.1".to_string());

    // Assert
    assert_eq!(config.tcp_port, 5091);
    assert!(!config.tcp_enabled);
    assert_eq!(config.http_port, 5090);
    assert_eq!(config.bind_addr, "127.0.0.1");
}

#[test]
#[serial]
pub(super) fn should_read_drain_config_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            (ENV_DRAIN_GRACE_SECONDS, "45"),
            (ENV_DRAIN_CLOSE_REASON, "planned deploy"),
        ],
        || {
            // Arrange

            // Act
            let config = BootConfig::default();

            // Assert
            assert_eq!(config.drain_grace_seconds, 45);
            assert_eq!(config.drain_close_reason, "planned deploy");
            assert!(config.validate().is_ok());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_read_schedule_preload_timeout_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            (ENV_SCHEDULE_PRELOAD_TIMEOUT_SECS, "75"),
        ],
        || {
            // Arrange

            // Act
            let config = BootConfig::default();

            // Assert
            assert_eq!(config.schedule_preload_timeout(), Duration::from_secs(75));
            assert!(config.validate().is_ok());
        },
    );
}

#[test]
#[serial]
pub(super) fn should_reject_invalid_drain_grace_from_environment() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "false"),
            (ENV_DRAIN_GRACE_SECONDS, "nope"),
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
                .contains(ENV_DRAIN_GRACE_SECONDS));
        },
    );
}
