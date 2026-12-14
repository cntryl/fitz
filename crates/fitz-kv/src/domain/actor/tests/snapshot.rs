use super::*;
use crate::snapshot::SnapshotKvEntry;
use crate::snapshot::{SnapshotDomain, SnapshotSelector};

fn commit_value(
    actor: &mut KvActor,
    scope: KvResourceScope,
    key: &'static [u8],
    value: &'static [u8],
) {
    let tx_id = begin_with_scope(actor, scope.clone());
    assert!(matches!(
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
        }),
        KvResponse::PutOk
    ));
    assert!(matches!(
        actor.handle(KvMessage::Commit {
            tx_id,
            scope,
            persistence: fitz_storage::domains::CommitPersistence::Buffered,
        }),
        KvResponse::CommitOk
    ));
}

#[test]
fn should_capture_only_matching_kv_user_rows_across_wildcard_realms() {
    // Arrange
    let mut actor = test_actor();
    let family = RouteFamily::new(1);
    for (realm, area) in [("acme", "jobs"), ("other", "jobs"), ("other", "excluded")] {
        commit_value(
            &mut actor,
            KvResourceScope::new(family, realm, area, "orders"),
            b"\xff\0",
            b"value",
        );
    }
    let selector = SnapshotSelector::new(SnapshotDomain::Kv, family, "kv://*/jobs/*").unwrap();

    // Act
    let resources = KvActor::snapshot_committed_resources(&actor.store, &selector).unwrap();

    // Assert
    assert_eq!(
        resources
            .iter()
            .map(|resource| resource.route.as_str())
            .collect::<Vec<_>>(),
        ["kv://acme/jobs/orders", "kv://other/jobs/orders"]
    );
    assert!(resources
        .iter()
        .all(|resource| resource.entries.len() == 1 && resource.entries[0].key == b"\xff\0"));
}

#[test]
fn should_capture_only_committed_rows_from_one_kv_resource() {
    // Arrange
    let mut actor = test_actor();
    let scope = KvResourceScope::new(RouteFamily::new(1), "acme", "jobs", "orders");
    let committed_tx = begin_with_scope(&mut actor, scope.clone());
    assert!(matches!(
        actor.handle(KvMessage::Put {
            tx_id: committed_tx,
            scope: scope.clone(),
            key: Bytes::from_static(b"committed"),
            value: Bytes::from_static(b"value"),
        }),
        KvResponse::PutOk
    ));
    assert!(matches!(
        actor.handle(KvMessage::Commit {
            tx_id: committed_tx,
            scope: scope.clone(),
            persistence: fitz_storage::domains::CommitPersistence::Buffered,
        }),
        KvResponse::CommitOk
    ));
    commit_value(
        &mut actor,
        KvResourceScope::new(RouteFamily::new(1), "acme", "jobs", "shipments"),
        b"sibling",
        b"excluded",
    );
    commit_value(
        &mut actor,
        KvResourceScope::new(RouteFamily::new(2), "acme", "jobs", "orders"),
        b"other-family",
        b"excluded",
    );
    let uncommitted_tx = begin_with_scope(&mut actor, scope.clone());
    assert!(matches!(
        actor.handle(KvMessage::Put {
            tx_id: uncommitted_tx,
            scope: scope.clone(),
            key: Bytes::from_static(b"pending"),
            value: Bytes::from_static(b"uncommitted"),
        }),
        KvResponse::PutOk
    ));

    // Act
    let selector = SnapshotSelector::new(
        SnapshotDomain::Kv,
        scope.route_family,
        "kv://acme/jobs/orders",
    )
    .expect("valid resource selector");
    let snapshot = KvActor::snapshot_committed_resources(&actor.store, &selector);

    // Assert
    assert_eq!(
        snapshot.expect("committed resource snapshot"),
        [crate::snapshot::SnapshotKvResource {
            route: "kv://acme/jobs/orders".to_string(),
            entries: vec![SnapshotKvEntry {
                key: b"committed".to_vec(),
                value: b"value".to_vec(),
            }],
        }]
    );
}
