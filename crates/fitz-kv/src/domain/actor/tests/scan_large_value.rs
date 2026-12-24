//! A value that PUT and GET accept must not stop SCAN from reaching later keys.

use super::*;

#[test]
fn should_reach_every_key_when_a_stored_value_exceeds_64_kib() {
    // Arrange
    let mut actor = test_actor();
    let scope = KvResourceScope::new(RouteFamily::new(1), "acme", "app", "files");
    let tx_id = begin_with_scope(&mut actor, scope.clone());
    let large = vec![7_u8; 70_000];
    let rows: [(&'static [u8], &[u8]); 3] = [(b"a", b"1"), (b"b", &large), (b"c", b"3")];
    for (key, value) in rows {
        let response = actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::from_static(key),
            value: Bytes::copy_from_slice(value),
        });
        assert!(matches!(response, KvResponse::PutOk));
    }

    // Act: page as the client contract says until has_more is false.
    let mut seen: Vec<Bytes> = Vec::new();
    loop {
        let (keys, has_more) = scan_keys(
            &mut actor,
            tx_id,
            &scope,
            ScanQuery {
                start: seen.last().cloned(),
                end: None,
                limit: None,
                reverse: false,
                start_exclusive: !seen.is_empty(),
            },
        );
        seen.extend(keys);
        if !has_more {
            break;
        }
    }

    // Assert
    assert_eq!(seen, [&b"a"[..], b"b", b"c"]);
}
