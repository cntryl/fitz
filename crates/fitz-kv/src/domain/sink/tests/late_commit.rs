//! A COMMIT whose storage answer timed out can still be applied later.

use super::broker::Broker;
use super::*;
use crate::domain::store::{KvStore, LateWrites};
use crate::domain::{KvDropScope, KvError};

const ROUTE: &str = "kv://acme/app/counter";

/// A broker whose storage answers a COMMIT of `count = 1` too late.
fn broker_with_late_commit() -> (Broker, LateWrites) {
    let store = KvStore::new(crate::testkit::create_test_engine_with_cfs(vec![1]));
    let storage = store.late_writes();
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    storage.get_stuck();
    let late = broker.write(1, 7, ROUTE, b"count", b"1");
    assert_eq!(late.map_err(|(code, _)| code), Err(1006));
    (broker, storage)
}

#[test]
fn should_not_commit_over_a_write_whose_storage_answer_timed_out() {
    // Arrange
    let (mut broker, storage) = broker_with_late_commit();

    // Act
    let after_timeout = broker.try_begin(1, 8, ROUTE, 1);
    broker.sink.settle_unknown_writes();
    let while_storage_is_stuck = broker.try_begin(1, 8, ROUTE, 1);
    storage.recover();
    broker.sink.settle_unknown_writes();
    let next = broker.begin(1, 8, ROUTE, 1);
    let count = broker.get(1, 8, next, ROUTE, b"count");

    // Assert
    assert_eq!(after_timeout.map_err(|(code, _)| code), Err(1005));
    assert_eq!(while_storage_is_stuck.map_err(|(code, _)| code), Err(1005));
    assert_eq!(count.as_deref(), Some(&b"1"[..]));
}

#[test]
fn should_accept_writers_again_after_storage_has_rejected_the_late_write() {
    // Arrange
    let (mut broker, storage) = broker_with_late_commit();
    storage.reject_queued();
    storage.recover();

    // Act
    broker.sink.settle_unknown_writes();
    let next = broker.begin(1, 8, ROUTE, 1);
    let count = broker.get(1, 8, next, ROUTE, b"count");
    let commit = broker.write(1, 9, "kv://acme/app/other", b"key", b"value");

    // Assert
    assert_eq!(count, None);
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_keep_a_late_drop_from_removing_newer_rows() {
    // Arrange
    let store = KvStore::new(crate::testkit::create_test_engine_with_cfs(vec![1]));
    let storage = store.late_writes();
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    broker.write(1, 7, ROUTE, b"old", b"1").expect("old row");
    storage.get_stuck();

    // Act
    let dropped = broker.drop_scope(1, 7, "kv://acme/app/*");
    let after_timeout = broker.try_begin(1, 8, ROUTE, 1);
    storage.recover();
    broker.sink.settle_unknown_writes();
    let written = broker.write(1, 8, ROUTE, b"new", b"2");
    let check = broker.begin(1, 9, ROUTE, 0);
    let rows = [&b"old"[..], b"new"].map(|key| broker.get(1, 9, check, ROUTE, key));

    // Assert
    assert_eq!(dropped.map_err(|(code, _)| code), Err(1006));
    assert_eq!(after_timeout.map_err(|(code, _)| code), Err(1005));
    assert!(written.is_ok(), "{written:?}");
    assert_eq!(rows, [None, Some(Bytes::from_static(b"2"))]);
}

/// Leave one write to [`ROUTE`] with an unknown outcome.
fn broker_with_unsettled_write() -> Broker {
    let broker = Broker::new(&[1], |sink| sink);
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
            let scope = KvDropScope::parse(RouteFamily::new(1), ROUTE).unwrap();
            let late = KvError::Timeout("late".to_string());
            runtime.close_scope_if_unsettled(&KvError::OutcomeUnknown(Box::new(late)), scope);
        });
    broker
}

#[test]
fn should_refuse_writers_but_not_readers_while_a_write_is_unsettled() {
    // Arrange
    let mut broker = broker_with_unsettled_write();

    // Act
    let write = broker.try_begin(1, 7, ROUTE, 1);
    let dropped = broker.drop_scope(1, 7, "kv://acme/*");
    let read = broker.try_begin(1, 7, ROUTE, 0);
    let elsewhere = broker.write(1, 7, "kv://acme/app/other", b"key", b"value");

    // Assert
    assert_eq!(write.map_err(|(code, _)| code), Err(1005));
    assert_eq!(dropped.map_err(|(code, _)| code), Err(1005));
    assert!(read.is_ok(), "{read:?}");
    assert!(elsewhere.is_ok(), "{elsewhere:?}");
}

#[test]
fn should_accept_writers_again_after_storage_has_settled_the_write() {
    // Arrange
    let mut broker = broker_with_unsettled_write();

    // Act
    broker.sink.settle_unknown_writes();
    let write = broker.write(1, 7, ROUTE, b"key", b"value");
    let dropped = broker.drop_scope(1, 7, "kv://acme/*");

    // Assert
    assert!(write.is_ok(), "{write:?}");
    assert!(dropped.is_ok(), "{dropped:?}");
}

/// A snapshot in which this resource has no rows.
pub(super) fn empty_snapshot(route: &str) -> crate::snapshot::SnapshotArtifact {
    let family = RouteFamily::new(1);
    let domain = crate::snapshot::SnapshotDomain::Kv;
    let selector = crate::snapshot::SnapshotSelector::new(domain, family, route).unwrap();
    let resource = crate::snapshot::SnapshotKvResource {
        route: route.to_string(),
        entries: Vec::new(),
    };
    crate::snapshot::SnapshotArtifact::from_kv_resources(&selector, vec![resource]).unwrap()
}

#[test]
fn should_reject_a_restore_over_an_unsettled_write() {
    // Arrange
    let mut broker = broker_with_unsettled_write();

    // Act
    let while_unsettled = broker.sink.restore_kv_snapshot(empty_snapshot(ROUTE));
    broker.sink.settle_unknown_writes();
    let after_settling = broker.sink.restore_kv_snapshot(empty_snapshot(ROUTE));

    // Assert
    assert!(while_unsettled.is_err());
    assert!(after_settling.is_ok(), "{after_settling:?}");
    assert!(broker.write(1, 7, ROUTE, b"key", b"value").is_ok());
}
