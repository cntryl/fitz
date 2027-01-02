//! Stored row estimates as the admin view reads and repairs them.

use super::broker::Broker;
use super::*;
use crate::domain::store::KvStore;
use crate::domain::{KvActor, KvDropScope, KvMessage, KvResponse, TxMode};

const ROUTE: &str = "kv://acme/app/users";

/// What an admin list shows for [`ROUTE`]: rows, and whether that is all.
fn listed(broker: &Broker) -> (u64, bool) {
    let entry = broker
        .sink
        .admin_inventory_resource(RouteFamily::new(1), "acme", "app", "users")
        .expect("admin read")
        .expect("entry");
    (entry.estimated_record_count, entry.estimate_complete)
}

/// List again until `is_saved` accepts the result. A list waits only a short
/// time for storage to save a new count and marks it incomplete when that takes
/// longer. A count that is never saved is returned after a time limit.
fn list_until_saved<T>(mut list: impl FnMut() -> T, is_saved: impl Fn(&T) -> bool) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let listed = list();
        if is_saved(&listed) || Instant::now() >= deadline {
            return listed;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Whether storage holds a current count for [`ROUTE`]. A large resource is
/// never listed as complete, so its saved count has to be read from storage.
fn has_saved_estimate(engine: &Arc<cntryl_midge::Engine>) -> bool {
    let key = crate::domain::key_layout::inventory_metadata_key("acme", "app", "users");
    KvStore::new(engine.clone())
        .begin(1, TxMode::ReadOnly)
        .expect("begin")
        .get(&key)
        .expect("get")
        .is_some_and(|value| !crate::domain::inventory::decode_estimate(&value).is_outdated())
}

/// The admin list of the area that [`ROUTE`] is in.
fn list_app(
    broker: &Broker,
) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
    broker
        .sink
        .admin_inventory_area(Some(RouteFamily::new(1)), "acme", "app")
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
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let commits: crate::domain::store::CommitObserver = Arc::default();
    let store = KvStore::new(engine.clone()).with_commit_observer(commits.clone());
    write_rows(&store, 0..10_001);
    let broker = Broker::with_store(store, &[1], |sink| sink);
    let first = list_until_saved(|| listed(&broker), |_| has_saved_estimate(&engine));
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
    let first = list_until_saved(|| listed(&broker), |_| has_saved_estimate(&engine));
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
    let store = KvStore::new(crate::testkit::create_test_engine_with_cfs(vec![1]));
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
    let after = list_until_saved(|| listed(&broker), |(_, complete)| *complete);
    assert_eq!((before, after), ((10_000, false), (1, true)));
}

#[test]
fn should_count_the_rows_again_when_an_estimate_row_is_unreadable() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let mut broker = Broker::with_store(engine.clone(), &[1], |sink| sink);
    broker.write(1, 7, ROUTE, b"a", b"1").expect("write");
    damage_estimate(&engine);

    // Act
    let resources = list_until_saved(
        || list_app(&broker).expect("list"),
        |resources| resources.iter().all(|entry| entry.estimate_complete),
    );

    // Assert
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].estimated_record_count, 1);
    assert!(resources[0].estimate_complete);
}

#[test]
fn should_list_counted_rows_as_incomplete_when_their_estimate_cannot_be_saved() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let store = KvStore::new(engine.clone());
    let storage = store.late_writes();
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    broker.write(1, 7, ROUTE, b"a", b"1").expect("write");
    damage_estimate(&engine);
    storage.get_stuck();

    // Act
    let resources = list_app(&broker).expect("list");

    // Assert
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].estimated_record_count, 1);
    assert!(!resources[0].estimate_complete);
}

#[test]
fn should_wait_for_storage_once_when_a_list_cannot_save_its_estimates() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let commits: crate::domain::store::CommitObserver = Arc::default();
    let store = KvStore::new(engine.clone()).with_commit_observer(commits.clone());
    let storage = store.late_writes();
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    write_uncounted(&mut broker, &engine, &["users", "zebras"]);
    storage.get_stuck();
    commits.lock().clear();

    // Act
    let resources = list_app(&broker).expect("list");

    // Assert
    let counts: Vec<_> = resources
        .iter()
        .map(|entry| (entry.estimated_record_count, entry.estimate_complete))
        .collect();
    assert_eq!(counts, [(1, false), (1, false)]);
    assert_eq!(commits.lock().len(), 1);
}

#[test]
fn should_save_a_count_without_waiting_for_the_disk() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let commits: crate::domain::store::CommitObserver = Arc::default();
    let store = KvStore::new(engine).with_commit_observer(commits.clone());
    write_rows(&store, 0..1);
    let broker = Broker::with_store(store, &[1], |sink| sink);
    commits.lock().clear();

    // Act
    let resources = list_app(&broker).expect("list");

    // Assert
    assert_eq!(resources.len(), 1);
    let buffered = cntryl_midge::WriteOptions::from(fitz_storage::domains::WritePolicy::Buffered);
    assert_eq!(*commits.lock(), [buffered]);
}

#[test]
fn should_name_resources_without_counting_their_rows() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let store = KvStore::new(engine.clone());
    write_rows(&store, 0..1);
    let broker = Broker::with_store(store, &[1], |sink| sink);

    // Act
    let named = broker.sink.admin_inventory_resources(None);

    // Assert
    let users = KvResourceScope::new(RouteFamily::new(1), "acme", "app", "users");
    assert_eq!(named, Ok(vec![users]));
    assert!(!has_saved_estimate(&engine));
}

#[test]
fn should_fail_to_list_resources_when_storage_cannot_be_read() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let broker = Broker::with_store(engine, &[1, 2], |sink| sink);

    // Act
    let missing_column_family =
        broker
            .sink
            .admin_inventory_area(Some(RouteFamily::new(2)), "acme", "app");

    // Assert
    assert!(missing_column_family.is_err());
}

#[test]
fn should_leave_out_a_resource_that_is_dropped_while_the_list_is_read() {
    // Arrange
    let engine = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let is_listing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (drop_now, dropping_engine) = (is_listing.clone(), engine.clone());
    let store = KvStore::new(engine.clone()).with_get_observer(Arc::new(move || {
        // The list has found both resources and counts the first one now.
        if drop_now.swap(false, std::sync::atomic::Ordering::Relaxed) {
            let scope = KvDropScope::parse(RouteFamily::new(1), "kv://acme/app/zebras").unwrap();
            KvStore::new(dropping_engine.clone())
                .drop_scope(&scope, fitz_storage::domains::WritePolicy::Sync)
                .expect("DROP");
        }
    }));
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    write_uncounted(&mut broker, &engine, &["users", "zebras"]);
    is_listing.store(true, std::sync::atomic::Ordering::Relaxed);

    // Act
    let resources = list_app(&broker).expect("list");

    // Assert
    let names: Vec<_> = resources.iter().map(|entry| &entry.resource).collect();
    assert_eq!(names, ["users"]);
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
    damage_estimate_of(engine, "users");
}

fn damage_estimate_of(engine: &cntryl_midge::Engine, resource: &str) {
    let key = crate::domain::key_layout::inventory_metadata_key("acme", "app", resource);
    change_storage(engine, |tx| tx.put(key, b"x".to_vec(), None));
}

/// Write one row to each resource and leave the admin list to count it.
fn write_uncounted(broker: &mut Broker, engine: &cntryl_midge::Engine, resources: &[&str]) {
    for resource in resources {
        let route = format!("kv://acme/app/{resource}");
        broker.write(1, 7, &route, b"a", b"1").expect("write");
        damage_estimate_of(engine, resource);
    }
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
