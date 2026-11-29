use super::*;

#[test]
fn should_require_read_permission_covering_the_entire_stream_metadata_pattern() {
    // Arrange
    let cases = [
        (
            "stream://acme/orders/*",
            "stream://acme/orders/*#read",
            true,
        ),
        ("stream://acme/orders/*", "stream://acme/**#read", true),
        (
            "stream://acme/orders/*",
            "stream://acme/orders/a#read",
            false,
        ),
        (
            "stream://acme/orders/*",
            "stream://acme/orders/*#write",
            false,
        ),
        ("stream://acme/*/*", "stream://acme/*/*#read", true),
        ("stream://acme/**", "stream://acme/*/*#read", true),
        ("stream://acme/*/*", "stream://acme/orders/*#read", false),
        ("stream://acme/**", "stream://acme/orders/*#read", false),
        ("stream://acme/*/*", "stream://other/**#read", false),
        (
            "stream://acme/orders/a",
            "stream://acme/orders/a#read",
            true,
        ),
    ];

    // Act
    let results = cases.map(|(route, permission, expected)| {
        let frame = crate::benchkit::build_stream_get_metadata(route);
        let (_, payload) = crate::benchkit::extract_single_tlv_field(&frame);
        let (targets, access) = RuntimeIngress::resolve_authorization_targets(
            DispatchDomain::Stream,
            MessageType::new(606),
            payload.as_ref(),
            auth_spec(606).policy,
        )
        .expect("valid GET_METADATA authorization target");
        let actor = authenticated_actor(permission);
        (
            targets.authorize(&actor, access, DispatchDomain::Stream).0,
            expected,
            route,
            permission,
        )
    });

    // Assert
    for (authorized, expected, route, permission) in results {
        assert_eq!(authorized, expected, "{route} with {permission}");
    }
}
