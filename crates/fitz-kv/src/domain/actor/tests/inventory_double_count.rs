//! An admin refresh between a data commit and its estimate update.

use super::*;
use crate::domain::actor::inventory_delta::KvInventoryDelta;
use fitz_storage::domains::{CommitPersistence, WritePolicy};

#[test]
fn should_not_count_a_row_twice_when_admin_refreshes_before_the_estimate_update() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let mut actor = KvActor::new(engine.clone());
    let family = RouteFamily::new(1);
    let admin = crate::domain::KvDomain::new_with_families(
        engine,
        std::sync::Arc::new(fitz_core::runtime::Router::new()),
        crate::control::admin::AdminReadModel::new(),
        &[family],
    );
    let scope = KvResourceScope::new(family, "acme", "app", "users");
    let tx_id = begin_with_scope(&mut actor, scope.clone());
    actor.handle(KvMessage::Insert {
        tx_id,
        scope: scope.clone(),
        key: Bytes::from_static(b"key"),
        value: Bytes::from_static(b"value"),
    });
    // Stop between the two commits of one COMMIT request.
    KvActor::panic_after_next_data_commit_for_tests();
    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        actor.handle(KvMessage::Commit {
            tx_id,
            scope: scope.clone(),
            persistence: CommitPersistence::Buffered,
        })
    }));
    assert!(stopped.is_err());
    let read = || {
        let entry = admin
            .admin_inventory_resource(family, "acme", "app", "users")
            .expect("admin read")
            .expect("inventory entry");
        (entry.estimated_record_count, entry.estimate_complete)
    };

    // Act
    let during = read();
    // The second commit of the same COMMIT request.
    let mut delta = KvInventoryDelta::default();
    delta.record_insert(b"key", 8);
    KvActor::apply_inventory_delta(&actor.store, 1, &scope, &delta, WritePolicy::Buffered)
        .expect("estimate update");
    let after = read();

    // Assert
    assert_eq!((during, after), ((1, true), (1, true)));
}
