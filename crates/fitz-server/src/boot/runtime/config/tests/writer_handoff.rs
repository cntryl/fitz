use super::*;

#[test]
#[serial]
fn should_leave_writer_handoff_disabled_by_default() {
    with_config_env(&[], || {
        // Arrange

        // Act
        let config = BootConfig::default();

        // Assert
        assert!(config
            .storage_writer_handoff
            .as_ref()
            .expect("valid config")
            .is_none());
        assert!(config.midge_writer_handoff().is_none());
    });
}

#[test]
#[serial]
fn should_parse_writer_generation_and_drain_grace_from_environment() {
    with_config_env(
        &[
            ("FITZ_STORAGE_MODE", "local"),
            ("FITZ_STORAGE_WRITER_GENERATION", "17"),
            ("FITZ_STORAGE_WRITER_DRAIN_GRACE_MS", "700"),
        ],
        || {
            // Arrange

            // Act
            let config = BootConfig::default().with_auth_config(crate::auth::AuthConfig::Disabled);

            // Assert
            let handoff = config
                .storage_writer_handoff
                .as_ref()
                .expect("valid handoff config")
                .as_ref()
                .expect("configured writer handoff");
            assert_eq!(handoff.generation().get(), 17);
            assert_eq!(
                handoff.transaction_drain_grace(),
                Some(Duration::from_millis(700))
            );
            assert!(config.midge_writer_handoff().is_some());
            assert!(config.validate().is_ok());
        },
    );
}

#[test]
#[serial]
fn should_preserve_midge_default_writer_drain_grace_when_unset() {
    with_config_env(&[("FITZ_STORAGE_WRITER_GENERATION", "21")], || {
        // Arrange

        // Act
        let config = BootConfig::default();

        // Assert
        assert_eq!(
            config
                .storage_writer_handoff
                .as_ref()
                .expect("valid handoff config")
                .as_ref()
                .expect("configured writer handoff")
                .transaction_drain_grace(),
            None
        );
    });
}

#[test]
#[serial]
fn should_reject_writer_drain_grace_without_a_generation() {
    with_config_env(&[("FITZ_STORAGE_WRITER_DRAIN_GRACE_MS", "700")], || {
        // Arrange
        let config = BootConfig::default();

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains(
            "FITZ_STORAGE_WRITER_DRAIN_GRACE_MS requires FITZ_STORAGE_WRITER_GENERATION"
        ));
    });
}

#[test]
#[serial]
fn should_reject_zero_writer_generation() {
    with_config_env(&[("FITZ_STORAGE_WRITER_GENERATION", "0")], || {
        // Arrange

        // Act
        let result = BootConfig::default().validate();

        // Assert
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("FITZ_STORAGE_WRITER_GENERATION must be a positive unsigned integer"));
    });
}

#[test]
#[serial]
fn should_reject_malformed_writer_drain_grace() {
    with_config_env(
        &[
            ("FITZ_STORAGE_WRITER_GENERATION", "1"),
            ("FITZ_STORAGE_WRITER_DRAIN_GRACE_MS", "later"),
        ],
        || {
            // Arrange

            // Act
            let result = BootConfig::default().validate();

            // Assert
            assert!(result.is_err());
            assert!(result.unwrap_err().to_string().contains(
                "FITZ_STORAGE_WRITER_DRAIN_GRACE_MS must be an unsigned millisecond count"
            ));
        },
    );
}

#[test]
#[serial]
fn should_reject_writer_handoff_for_memory_storage() {
    with_config_env(
        &[
            ("FITZ_STORAGE_MODE", "memory"),
            ("FITZ_STORAGE_WRITER_GENERATION", "1"),
        ],
        || {
            // Arrange

            // Act
            let result = BootConfig::default().validate();

            // Assert
            assert!(result.is_err());
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("Midge writer handoff requires shared storage"));
        },
    );
}
