//! Stored row estimates as the admin view reads and repairs them.

use super::broker::Broker;
use super::*;
use crate::domain::store::KvStore;
use crate::domain::{KvActor, KvMessage, KvResponse, TxMode};

const ROUTE: &str = "kv://acme/app/users";

fn observed_store() -> (KvStore, crate::domain::store::CommitObserver) {
    let commits: crate::domain::store::CommitObserver = Arc::default();
    let store = KvStore::new(crate::testkit::create_test_engine_with_cfs(vec![1]))
        .with_commit_observer(commits.clone());
    (store, commits)
}

/// What an admin list shows for [`ROUTE`]: rows, and whether that is all.
fn listed(broker: &Broker) -> (u64, bool) {
    let entry = broker
        .sink
        .admin_inventory_resource(RouteFamily::new(1), "acme", "app", "users")
        .expect("admin read")
        .expect("entry");
    (entry.estimated_record_count, entry.estimate_complete)
}

fn write_rows(store: &KvStore, rows: std::ops::Range<u32>) {
    let scope = KvResourceScope::new(RouteFamily::new(1), "acme", "app", "users");
    let mut actor = KvActor::new(store.clone());
    let KvResponse::BeginOk { tx_id } = actor.handle(KvMessage::Begin {
        scope: scope.clone(),
        mode: TxMode::ReadWrite,
    }) else {
        panic!("BEGIN must succeed");
    };
    for key in rows {
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::copy_from_slice(&key.to_be_bytes()),
            value: Bytes::from_static(b"value"),
        });
    }
    let committed = actor.handle(KvMessage::Commit {
        tx_id,
        scope,
        persistence: fitz_storage::domains::CommitPersistence::Buffered,
    });
    assert!(matches!(committed, KvResponse::CommitOk));
}

#[test]
fn should_not_write_storage_when_reading_an_unchanged_large_resource_again() {
    // Arrange
    let (store, commits) = observed_store();
    write_rows(&store, 0..10_001);
    let broker = Broker::with_store(store, &[1], |sink| sink);
    let first = listed(&broker);
    commits.lock().clear();

    // Act
    let repeated: Vec<_> = (0..5).map(|_| listed(&broker)).collect();

    // Assert
    assert_eq!(commits.lock().len(), 0);
    assert_eq!(first, (10_000, false));
    assert!(repeated.iter().all(|entry| *entry == first));
}

#[test]
fn should_not_count_the_rows_of_an_unchanged_large_resource_again() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let store = KvStore::new(engine.clone());
    write_rows(&store, 0..10_001);
    let broker = Broker::with_store(store, &[1], |sink| sink);
    let first = listed(&broker);
    // Without this row, another count would find that 10,000 rows are all.
    let prefix = crate::domain::key_layout::realm_resource_prefix("acme", "app", "users");
    let row = crate::domain::key_layout::encode_scoped_key(&prefix, &0_u32.to_be_bytes());
    change_storage(&engine, |tx| tx.delete(row));

    // Act
    let second = listed(&broker);

    // Assert
    assert_eq!((first, second), ((10_000, false), (10_000, false)));
}

#[test]
fn should_count_a_large_resource_again_after_a_client_write() {
    // Arrange
    let (store, _) = observed_store();
    write_rows(&store, 0..10_001);
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    let before = listed(&broker);

    // Act
    let tx = broker.begin(1, 7, ROUTE, 1);
    let range = [ROUTE.as_bytes(), b"", &[0xff]];
    broker
        .operation(1, 7, 107, tx, &range)
        .expect("DELETE_RANGE");
    broker.put(1, 7, tx, ROUTE, (b"a", b"1")).expect("PUT");
    broker.commit(1, 7, tx, ROUTE).expect("COMMIT");

    // Assert
    assert_eq!((before, listed(&broker)), ((10_000, false), (1, true)));
}

#[test]
fn should_count_the_rows_again_when_an_estimate_row_is_unreadable() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let mut broker = Broker::with_store(engine.clone(), &[1], |sink| sink);
    broker.write(1, 7, ROUTE, b"a", b"1").expect("write");
    damage_estimate(&engine);

    // Act
    let resources = broker
        .sink
        .admin_inventory_area(Some(RouteFamily::new(1)), "acme", "app")
        .expect("list");

    // Assert
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].estimated_record_count, 1);
    assert!(resources[0].estimate_complete);
}

#[test]
fn should_keep_accepting_commits_when_an_estimate_row_is_unreadable() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let mut broker = Broker::with_store(engine.clone(), &[1], |sink| sink);
    broker.write(1, 7, ROUTE, b"a", b"1").expect("first write");
    damage_estimate(&engine);

    // Act
    let result = broker.write(1, 7, ROUTE, b"b", b"2");

    // Assert
    assert!(result.is_ok(), "{result:?}");
}

fn damage_estimate(engine: &cntryl_midge::Engine) {
    let key = crate::domain::key_layout::inventory_metadata_key("acme", "app", "users");
    change_storage(engine, |tx| tx.put(key, b"x".to_vec(), None));
}

/// Change storage without the broker noticing.
fn change_storage(
    engine: &cntryl_midge::Engine,
    change: impl FnOnce(&mut cntryl_midge::Transaction) -> cntryl_midge::MidgeResult<()>,
) {
    let mut tx = engine
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin");
    change(&mut tx).expect("stage");
    tx.commit(cntryl_midge::WriteOptions::buffered())
        .expect("commit");
}
