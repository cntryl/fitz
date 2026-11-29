use super::*;

#[test]
fn should_deny_the_whole_kv_batch_when_a_resource_has_no_read_grant() {
    // Arrange
    let mut payload = crate::protocol::payload_codec::PayloadEncoder::new();
    payload.put_u32(2);
    payload.put_string("kv://acme/checkpoints/mine");
    payload.put_bytes(b"offset");
    payload.put_string("kv://acme/checkpoints/theirs");
    payload.put_bytes(b"offset");
    let payload = payload.finish();
    let spec = auth_spec(113);
    let actor = authenticated_actor("kv://acme/checkpoints/mine#read");

    // Act
    let (targets, access) = RuntimeIngress::resolve_authorization_targets(
        spec.domain,
        MessageType::new(113),
        &payload,
        spec.policy,
    )
    .expect("valid GET_BATCH authorization targets");
    let (authorized, _, target_count) = targets.authorize(&actor, access, spec.domain);

    // Assert
    assert_eq!(target_count, 2);
    assert!(!authorized);
}
