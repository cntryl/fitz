//! Signing pin rotation through the production MCP HTTP verifier.

use super::*;

#[test]
fn should_reject_old_signatures_after_installing_a_rotated_signing_pin() {
    // Arrange
    let state = tests::http_state_for_tests();
    let authorization =
        hyper::header::HeaderValue::from_str(&format!("Bearer {}", tests::protocol_test_token()))
            .unwrap();
    let rotated = oauth::McpOAuthVerifier::new(
        "https://identity.example.test".into(),
        "fitz-tests".into(),
        "https://fitz.example.test/mcp",
        include_bytes!("testdata/insecure_test_only_rotated_rsa_public.pem"),
        None,
    )
    .expect("valid replacement RSA signing pin");

    // Act
    let current_result =
        state
            .verifier
            .authenticate(Some(&authorization), &state.runtime, McpAuditBuffer::new());
    let rotated_result =
        rotated.authenticate(Some(&authorization), &state.runtime, McpAuditBuffer::new());

    // Assert
    assert!(current_result.is_ok());
    assert!(matches!(
        rotated_result,
        Err(oauth::AuthError::InvalidToken)
    ));
}
