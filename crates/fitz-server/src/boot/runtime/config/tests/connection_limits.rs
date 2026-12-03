use super::*;

#[test]
#[serial]
fn should_validate_connection_limit_from_environment() {
    // Arrange
    for (value, valid) in [("23", true), ("0", false), ("invalid", false)] {
        with_config_env(&[("FITZ_MAX_CONNECTIONS", value)], || {
            let config = auth_ready_config().with_bind_addr("127.0.0.1".to_string());

            // Act
            let result = TransportConfig::from_boot_config(&config).validate(false);

            // Assert
            assert_eq!(result.is_ok(), valid, "value: {value}");
            if valid {
                assert_eq!(config.max_connections, 23);
            }
        });
    }
}

#[test]
#[serial]
fn should_validate_pending_handshake_limit_from_environment() {
    // Arrange
    for (value, valid) in [("3", true), ("0", false), ("invalid", false)] {
        with_config_env(
            &[
                ("FITZ_MAX_CONNECTIONS", "10"),
                ("FITZ_MAX_PENDING_CONNECTS", value),
            ],
            || {
                let config = auth_ready_config().with_bind_addr("127.0.0.1".to_string());

                // Act
                let result = TransportConfig::from_boot_config(&config).validate(false);

                // Assert
                assert_eq!(result.is_ok(), valid, "value: {value}");
            },
        );
    }
}

#[test]
#[serial]
fn should_default_pending_handshakes_to_the_smaller_connection_limit() {
    with_config_env(&[("FITZ_MAX_CONNECTIONS", "3")], || {
        // Arrange
        let config = BootConfig::default();

        // Act
        let limit = config.max_pending_connects;

        // Assert
        assert_eq!(limit, 3);
    });
}
