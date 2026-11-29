use super::*;

#[test]
fn should_return_requested_batch_entries_in_request_order() {
    // Arrange
    let mut actor = test_actor();
    let first = KvResourceScope::new(RouteFamily::new(1), "realm", "area", "first");
    let second = KvResourceScope::new(RouteFamily::new(1), "realm", "area", "second");
    for scope in [&first, &second] {
        let tx_id = begin_with_scope(&mut actor, scope.clone());
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::from_static(b"key"),
            value: Bytes::from(scope.resource.clone()),
        });
        assert!(matches!(
            actor.handle(KvMessage::Commit {
                tx_id,
                scope: scope.clone(),
                persistence: fitz_storage::domains::CommitPersistence::Buffered,
            }),
            KvResponse::CommitOk
        ));
    }
    let items = vec![
        crate::domain::KvGetBatchRequestItem {
            scope: second.clone(),
            key: Bytes::from_static(b"key"),
        },
        crate::domain::KvGetBatchRequestItem {
            scope: first.clone(),
            key: Bytes::from_static(b"missing"),
        },
        crate::domain::KvGetBatchRequestItem {
            scope: second,
            key: Bytes::from_static(b"key"),
        },
    ];

    // Act
    let response = actor.handle(KvMessage::GetBatch {
        route_family: RouteFamily::new(1),
        items,
    });

    // Assert
    let KvResponse::GetBatchResult { items } = response else {
        panic!("expected batch result")
    };
    assert_eq!(items.len(), 3);
    assert_eq!(items[0].value, Some(Bytes::from_static(b"second")));
    assert!(!items[1].found);
    assert_eq!(items[2].value, Some(Bytes::from_static(b"second")));
}

#[test]
fn should_truncate_batch_before_exceeding_configured_response_budget() {
    // Arrange
    let mut actor = test_actor().with_max_message_bytes(35);
    let scope = KvResourceScope::new(RouteFamily::new(1), "realm", "area", "budget");
    let tx_id = begin_with_scope(&mut actor, scope.clone());
    for key in [b"one".as_slice(), b"two"] {
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::copy_from_slice(key),
            value: Bytes::from_static(b"1234567890"),
        });
    }
    actor.handle(KvMessage::Commit {
        tx_id,
        scope: scope.clone(),
        persistence: fitz_storage::domains::CommitPersistence::Buffered,
    });
    let items = [b"one".as_slice(), b"two"]
        .map(|key| crate::domain::KvGetBatchRequestItem {
            scope: scope.clone(),
            key: Bytes::copy_from_slice(key),
        })
        .to_vec();

    // Act
    let response = actor.handle(KvMessage::GetBatch {
        route_family: RouteFamily::new(1),
        items,
    });

    // Assert
    let KvResponse::GetBatchResult { items } = response else {
        panic!("expected batch result")
    };
    assert_eq!(items.len(), 1);
    assert_eq!(
        crate::wire::kv::encode_response(&KvResponse::GetBatchResult { items }).len(),
        20
    );
}

#[test]
fn should_report_typed_error_when_first_batch_value_cannot_fit() {
    // Arrange
    let mut actor = test_actor().with_max_message_bytes(80);
    let scope = KvResourceScope::new(RouteFamily::new(1), "realm", "area", "oversized");
    let tx_id = begin_with_scope(&mut actor, scope.clone());
    actor.handle(KvMessage::Put {
        tx_id,
        scope: scope.clone(),
        key: Bytes::from_static(b"key"),
        value: Bytes::from(vec![b'v'; 60]),
    });
    actor.handle(KvMessage::Commit {
        tx_id,
        scope: scope.clone(),
        persistence: fitz_storage::domains::CommitPersistence::Buffered,
    });

    // Act
    let response = actor.handle(KvMessage::GetBatch {
        route_family: RouteFamily::new(1),
        items: vec![crate::domain::KvGetBatchRequestItem {
            scope,
            key: Bytes::from_static(b"key"),
        }],
    });

    // Assert
    assert!(matches!(
        &response,
        KvResponse::Error {
            error: crate::domain::KvError::ReadResponseTooLarge
        }
    ));
    assert!(crate::wire::kv::encode_response(&response).len() <= 65);
}
