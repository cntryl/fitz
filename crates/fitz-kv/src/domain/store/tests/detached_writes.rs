//! Writes that outlive the transaction that staged them.

use super::*;

const PREFIX: &[u8] = b"rows/";

fn row(name: &str) -> Vec<u8> {
    [PREFIX, name.as_bytes()].concat()
}

fn stored_rows(store: &KvStore) -> Vec<(String, Bytes)> {
    let tx = store.begin(1, TxMode::ReadOnly).unwrap();
    let rows = tx
        .scan(PREFIX, PREFIX.to_vec(), b"rows0".to_vec(), 100, false)
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            let name = String::from_utf8(key[PREFIX.len()..].to_vec()).unwrap();
            (name, value)
        })
        .collect();
    rows
}

#[test]
fn should_commit_the_same_rows_after_reattaching_detached_writes() {
    // Arrange
    let (engine, store, _directory) = local_store();
    let mut seed = store.begin(1, TxMode::ReadWrite).unwrap();
    for name in ["a", "b", "c", "d", "e"] {
        seed.put(row(name), b"old".to_vec()).unwrap();
    }
    seed.commit(WritePolicy::Sync).unwrap();
    let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
    tx.put(row("b"), b"covered by the range".to_vec()).unwrap();
    tx.delete_range(row("b"), row("e")).unwrap();
    tx.put(row("c"), b"after the range".to_vec()).unwrap();
    tx.delete(row("a")).unwrap();
    tx.put(row("f"), b"first".to_vec()).unwrap();
    tx.put(row("f"), b"last".to_vec()).unwrap();

    // Act
    let writes = tx
        .detach(MAX_DETACHED_BYTES)
        .unwrap()
        .expect("small enough to detach");
    let result = store.reattach(&writes).unwrap().commit(WritePolicy::Sync);

    // Assert
    assert!(result.is_ok(), "{result:?}");
    let expected = [
        ("c", &b"after the range"[..]),
        ("e", &b"old"[..]),
        ("f", &b"last"[..]),
    ]
    .map(|(name, value)| (name.to_string(), Bytes::from_static(value)));
    assert_eq!(stored_rows(&store), expected);
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}

#[test]
fn should_not_detach_writes_that_need_more_memory_than_allowed() {
    // Arrange
    let (engine, store, _directory) = local_store();
    let mebibyte = 1024 * 1024;
    let staged = || {
        let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
        for name in ["a", "b", "c", "d"] {
            tx.put(row(name), vec![7; mebibyte]).unwrap();
        }
        tx
    };

    // Act
    let refused = staged().detach(4 * mebibyte).unwrap();
    let detached = staged().detach(5 * mebibyte).unwrap();

    // Assert
    assert!(refused.is_none());
    assert!(detached.is_some_and(|writes| writes.bytes() > 4 * mebibyte));
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}

#[test]
fn should_count_only_the_values_that_a_transaction_still_holds() {
    // Arrange
    let (engine, store, _directory) = local_store();
    let mebibyte = 1024 * 1024;
    let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
    for name in ["deleted", "in-a-range", "kept", "kept", "kept"] {
        tx.put(row(name), vec![7; mebibyte]).unwrap();
    }
    tx.delete(row("deleted")).unwrap();
    tx.delete_range(row("i"), row("j")).unwrap();

    // Act
    let bytes = tx.detach(MAX_DETACHED_BYTES).unwrap().unwrap().bytes();

    // Assert
    assert!(
        (mebibyte..mebibyte + 1024).contains(&bytes),
        "{bytes} bytes for one value of 1 MiB"
    );
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}

#[test]
fn should_stop_remembering_the_keys_of_a_transaction_that_writes_very_many() {
    // Arrange
    let (engine, store, _directory) = local_store();
    let staged = |keys: u32| {
        let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
        for _ in 0..2 {
            for key in 0..keys {
                let name = format!("{key:0>1000}");
                tx.put(row(&name), Vec::new()).unwrap();
            }
        }
        tx
    };

    // Act
    let few = staged(3_000).detach(MAX_DETACHED_BYTES).unwrap();
    let very_many = staged(5_000).detach(MAX_DETACHED_BYTES).unwrap();

    // Assert
    assert!(few.is_some(), "repeated keys count once");
    assert!(very_many.is_none());
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}

/// One kind of write to the given key.
type Write = fn(&mut KvTransaction, Vec<u8>) -> Result<(), KvError>;

#[test]
fn should_remember_only_the_writes_that_storage_accepted() {
    // Arrange: storage takes no key of this size.
    let (engine, store, _directory) = local_store();
    let too_long = vec![0; 64 * 1024 * 1024];
    let writes: [Write; 3] = [
        |tx, key| tx.put(key, Vec::new()),
        KvTransaction::delete,
        |tx, key| tx.delete_range(Vec::new(), key),
    ];

    // Act
    let outcomes = writes.map(|write| {
        let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
        (write(&mut tx, too_long.clone()).is_err(), tx.has_writes())
    });

    // Assert
    assert_eq!(outcomes, [(true, false); 3]);
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}

#[test]
fn should_not_detach_a_transaction_that_asserts_a_value() {
    // Arrange: a direct commit of this transaction would conflict.
    let (engine, store, _directory) = local_store();
    let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
    tx.assert_value(row("a"), None).unwrap();
    tx.put(row("a"), b"mine".to_vec()).unwrap();
    let mut other = store.begin(1, TxMode::ReadWrite).unwrap();
    other.put(row("a"), b"theirs".to_vec()).unwrap();
    other.commit(WritePolicy::Sync).unwrap();

    // Act
    let detached = tx.detach(MAX_DETACHED_BYTES).unwrap();

    // Assert
    assert!(detached.is_none());
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}
