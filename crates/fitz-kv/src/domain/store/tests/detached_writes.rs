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
fn should_commit_the_same_rows_after_detaching_and_reattaching_writes() {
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
    let writes = tx.detach().unwrap().expect("small enough to detach");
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
fn should_not_detach_a_transaction_that_is_too_large_to_keep_in_memory() {
    // Arrange
    let (engine, store, _directory) = local_store();
    let mut tx = store.begin(1, TxMode::ReadWrite).unwrap();
    let row_bytes = 16 * 1024 * 1024;
    for name in ["a", "b", "c", "d"] {
        tx.put(row(name), vec![7; row_bytes]).unwrap();
    }

    // Act
    let detached = tx.detach().unwrap();

    // Assert
    assert!(detached.is_none());
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
}
