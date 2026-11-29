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
fn should_keep_one_snapshot_when_a_commit_lands_mid_batch() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let base_store = crate::domain::store::KvStore::new(engine.clone());
    let mut actor = KvActor::new(base_store.clone());
    let first = KvResourceScope::new(RouteFamily::new(1), "realm", "area", "first");
    let second = KvResourceScope::new(RouteFamily::new(1), "realm", "area", "second");
    for (scope, key, value) in [
        (&first, b"first".as_slice(), b"one".as_slice()),
        (&second, b"second".as_slice(), b"old".as_slice()),
    ] {
        let tx_id = begin_with_scope(&mut actor, scope.clone());
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
        });
        actor.handle(KvMessage::Commit {
            tx_id,
            scope: scope.clone(),
            persistence: fitz_storage::domains::CommitPersistence::Buffered,
        });
    }
    let updated_store = crate::domain::store::KvStore::new(engine);
    let did_update = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observer_updated = did_update.clone();
    let update_scope = second.clone();
    actor.store = base_store.with_get_observer(std::sync::Arc::new(move || {
        if !observer_updated.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let prefix = crate::domain::key_layout::realm_resource_prefix(
                &update_scope.realm,
                &update_scope.area,
                &update_scope.resource,
            );
            let key = crate::domain::key_layout::encode_scoped_key(&prefix, b"second");
            let mut tx = updated_store
                .begin(1, TxMode::ReadWrite)
                .expect("writer transaction should begin");
            tx.put(key, b"new".to_vec())
                .expect("concurrent write should be accepted");
            tx.commit(fitz_storage::domains::WritePolicy::Buffered)
                .expect("concurrent write should commit");
        }
    }));
    let items = vec![
        crate::domain::KvGetBatchRequestItem {
            scope: first,
            key: Bytes::from_static(b"first"),
        },
        crate::domain::KvGetBatchRequestItem {
            scope: second,
            key: Bytes::from_static(b"second"),
        },
    ];

    // Act
    let response = actor.handle(KvMessage::GetBatch {
        route_family: RouteFamily::new(1),
        items,
    });

    // Assert
    let KvResponse::GetBatchResult { items } = response else {
        panic!("expected batch result");
    };
    assert_eq!(items[1].value, Some(Bytes::from_static(b"old")));
    assert!(did_update.load(std::sync::atomic::Ordering::SeqCst));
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
