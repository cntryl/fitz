//! A start with stored rows that cannot be used.

use super::client_bench::*;
use super::*;
use cntryl_midge::{Query, TransactionMode, WriteOptions};

const DAMAGED: &str = "queue://acme/jobs/damaged";
const HEALTHY: &str = "queue://acme/jobs/healthy";
const META: u8 = 0x01;
const HEADER: u8 = 0x03;
const BODY: u8 = 0x04;

const STORAGE_ERROR: u16 = 4006;

/// The key of the only row of this kind that DAMAGED has.
fn row_key(store: &cntryl_midge::Engine, marker: u8) -> Vec<u8> {
    let txn = store
        .begin_tx(1, TransactionMode::ReadOnly)
        .expect("begin read");
    let has_marker = |key: &[u8]| {
        let name = b"damaged";
        let start = key.windows(name.len()).position(|part| part == name);
        start.is_some_and(|start| {
            let rest = &key[start + name.len()..];
            rest.iter().find(|byte| **byte != 0) == Some(&marker)
        })
    };
    let rows = txn.scan(&Query::new()).expect("scan");
    let mut keys = rows
        .map(|row| row.expect("row").0.to_vec())
        .filter(|key| has_marker(key));
    let key = keys.next().expect("the row exists");
    assert!(keys.next().is_none(), "one row expected");
    key
}

/// Store one message in DAMAGED and one in HEALTHY.
fn store_messages(store: &Arc<cntryl_midge::Engine>) {
    let before = Bench::on(store.clone());
    let producer = before.client(2);
    for route in [DAMAGED, HEALTHY] {
        before.call(&producer, ENQUEUE, encode_queue_send(route, b"work"));
    }
}

/// Replace or delete the row of this kind that DAMAGED has.
fn damage(store: &cntryl_midge::Engine, marker: u8, value: Option<&[u8]>) {
    let mut txn = store
        .begin_tx(1, TransactionMode::ReadWrite)
        .expect("begin write");
    let key = row_key(store, marker);
    match value {
        Some(value) => txn.put(key, value.to_vec(), None),
        None => txn.delete(key),
    }
    .expect("damage");
    txn.commit(WriteOptions::buffered()).expect("commit");
}

fn reserved_count(reply: &FrameContext) -> u32 {
    assert_eq!(reply.payload[0], 0, "RESERVE failed");
    u32::from_be_bytes(reply.payload[1..5].try_into().expect("count"))
}

#[test]
fn should_refuse_to_start_when_a_message_header_cannot_be_read() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    store_messages(&store);
    damage(&store, HEADER, Some(b"broken"));

    // Act
    let started = QueueDomain::try_new_with_engine(
        fitz_storage::storage::FitzStorageEngine::new(store),
        fitz_storage::domains::WritePolicy::Buffered,
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
        crate::utils::idempotency::default_dedup_store(),
    );

    // Assert
    let error = started.err().expect("the start fails");
    assert!(error.contains("unreadable message header"), "{error}");
}

#[test]
fn should_serve_later_messages_of_a_queue_after_one_lost_its_body() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    store_messages(&store);
    damage(&store, BODY, None);
    let bench = Bench::on(store);
    let client = bench.client(3);

    // Act
    let without_body = bench.call(&client, RESERVE, encode_queue_reserve(DAMAGED, 30, 5));
    bench.call(&client, ENQUEUE, encode_queue_send(DAMAGED, b"new"));
    let later = bench.call(&client, RESERVE, encode_queue_reserve(DAMAGED, 30, 5));

    // Assert
    assert_eq!(reserved_count(&without_body), 0);
    assert_eq!(reserved_count(&later), 1);
}

#[test]
fn should_serve_other_queues_when_one_has_lost_its_id_reservation() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    store_messages(&store);
    damage(&store, META, None);
    let bench = Bench::on(store);
    let client = bench.client(3);

    // Act
    let enqueue = bench.call(&client, ENQUEUE, encode_queue_send(DAMAGED, b"new"));
    let healthy = bench.call(&client, RESERVE, encode_queue_reserve(HEALTHY, 30, 5));

    // Assert
    assert_eq!(error_code(&enqueue), STORAGE_ERROR);
    assert_eq!(reserved_count(&healthy), 1);
}
