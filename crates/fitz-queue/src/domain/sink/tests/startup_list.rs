//! The queues that had stored messages when the broker started. Each family
//! keeps track of its own ones afterwards.

use super::actor_delivery::decode_routed_reserve_response;
use super::client_bench::*;
use super::*;

fn store_with_one_message() -> Arc<cntryl_midge::Engine> {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::on(store.clone());
    let producer = earlier.client(2);
    earlier.call(&producer, ENQUEUE, encode_queue_send(ROUTE, b"stored"));
    store
}

#[test]
fn should_free_the_startup_list_after_the_last_setting() {
    // Arrange
    let store = store_with_one_message();
    let mut list = std::sync::Weak::new();

    // Act
    let _bench = Bench::configured(store, |sink| {
        let sink = sink.with_max_attempts(None);
        let queues = sink.config.stored_queues.as_ref();
        list = queues.map(Arc::downgrade).expect("list of stored queues");
        sink.without_startup_list()
    });

    // Assert
    assert!(list.upgrade().is_none());
}

#[test]
fn should_reserve_from_a_stored_queue_when_a_setting_comes_after_the_startup_list() {
    // Arrange
    let store = store_with_one_message();
    let bench = Bench::configured(store, |sink| {
        sink.without_startup_list().with_max_attempts(None)
    });
    let client = bench.client(3);

    // Act
    let reply = bench.call(&client, RESERVE, encode_queue_reserve(ANY, 30, 1));

    // Assert
    let stored = (ROUTE.to_string(), b"stored".to_vec());
    assert_eq!(decode_routed_reserve_response(&reply), [stored]);
}
