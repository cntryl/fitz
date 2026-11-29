use super::*;

#[test]
#[serial]
fn should_reject_a_malformed_jwks_map_alongside_workload_identity() {
    with_config_env(
        &[
            ("FITZ_AUTH_REQUIRED", "true"),
            ("FITZ_ASSUME_EXTERNAL_TLS", "true"),
            ("FITZ_ROUTE_FAMILIES", "1"),
            ("FITZ_JWT_JWKS_MAP", "not-an-issuer-map"),
            ("FITZ_WORKLOAD_PROVIDER", "aws"),
            (
                "FITZ_WORKLOAD_AUDIENCE",
                "https://orders.fitz.test/workload",
            ),
            ("FITZ_WORKLOAD_PERMISSIONS", "notice://prod/orders/**#read"),
            ("FITZ_WORKLOAD_SUBJECT", "*"),
            ("FITZ_WORKLOAD_AWS_ACCOUNT_ID", "123456789012"),
            (
                "FITZ_WORKLOAD_AWS_ISSUER",
                "https://fixture.tokens.sts.global.api.aws",
            ),
        ],
        || {
            // Arrange
            let config = BootConfig::default();

            // Act
            let result = config.validate();

            // Assert
            let error = result.expect_err("malformed JWKS map must fail boot");
            assert!(error.to_string().contains("FITZ_JWT_JWKS_MAP"), "{error}");
        },
    );
}
