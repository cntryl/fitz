//! KV resource lists while clients write to the same area, or storage fails.

use super::*;
use crate::domains::kv::{KvMessage, KvResourceScope, KvResponse, TxMode};
use crate::testkit::domain_internals::kv::KvActor;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) fn write(actor: &mut KvActor, resource: &str, keys: std::ops::Range<u32>) {
    let scope = KvResourceScope::new(
        crate::runtime::routing::RouteFamily::new(1),
        "acme",
        "app",
        resource,
    );
    let KvResponse::BeginOk { tx_id } = actor.handle(KvMessage::Begin {
        scope: scope.clone(),
        mode: TxMode::ReadWrite,
    }) else {
        panic!("BEGIN must succeed");
    };
    for key in keys {
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::copy_from_slice(&key.to_be_bytes()),
            value: Bytes::from_static(b"value"),
        });
    }
    let response = actor.handle(KvMessage::Commit {
        tx_id,
        scope,
        persistence: crate::domains::CommitPersistence::Buffered,
    });
    assert!(matches!(response, KvResponse::CommitOk));
}

#[test]
fn should_list_every_kv_resource_while_one_of_them_is_written() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let (runtime, engine) = (fixture.runtime(), fixture.store());
    write(&mut KvActor::new(engine.clone()), "quiet", 0..10);
    write(&mut KvActor::new(engine.clone()), "busy", 0..5_000);
    let stop = Arc::new(AtomicBool::new(false));
    let (writer_stop, writer_engine) = (stop.clone(), engine);
    let writer = std::thread::spawn(move || {
        let mut actor = KvActor::new(writer_engine);
        let mut key = 0;
        while !writer_stop.load(Ordering::Relaxed) {
            write(&mut actor, "busy", key..key + 1);
            key = (key + 1) % 5_000;
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    });

    // Act
    let mut listed = Vec::new();
    for _ in 0..20 {
        let collection =
            collect_kv_resources(&runtime, "acme", "app", Some(1)).expect("KV resources");
        let count = collection.resources.len();
        listed.push(count);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().expect("writer");

    // Assert
    assert!(
        listed.iter().all(|count| *count == 2),
        "resources listed per request, always 2 stored: {listed:?}"
    );
}

#[test]
fn should_not_count_rows_to_list_realms_or_one_resource_elsewhere() {
    // Arrange
    let fixture = crate::testkit::create_domain_runtime_fixture();
    let runtime = fixture.runtime();
    write(&mut KvActor::new(fixture.store()), "orders", 0..10);
    let elsewhere = ResourcePath {
        realm: "acme",
        area: "other",
        resource: "orders",
    };

    // Act
    let realms = collect_realms(&kv_resources(&runtime, None).expect("KV resources"));
    kv_detail(&runtime, &elsewhere, None).expect("KV detail");
    let stored = runtime
        .kv_inventory_metadata_resource(1, "acme", "app", "orders")
        .expect("inventory")
        .expect("entry");

    // Assert
    assert_eq!(realms.realms.len(), 1);
    assert!(!stored.estimate_complete, "the rows were counted");
}

#[test]
fn should_report_an_error_instead_of_nothing_when_kv_resources_cannot_be_read() {
    // Arrange
    let runtime = snapshot_runtime();
    let path = ResourcePath {
        realm: "acme",
        area: "app",
        resource: "users",
    };

    // Act
    let listed = [Some(1), None].map(|family| {
        [
            kv_resources(&runtime, family).is_err(),
            collect_kv_resources(&runtime, "acme", "app", family).is_err(),
            kv_detail(&runtime, &path, family).is_err(),
            kv_compare_detail(&runtime, &path, family, &path, family).is_err(),
        ]
    });

    // Assert
    assert_eq!(listed, [[true; 4]; 2]);
}
