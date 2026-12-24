//! A resource's commit lock lives as long as somebody uses it, and no longer.

use super::*;
use std::sync::atomic::AtomicBool;

fn commit_one(store: &StreamStore, resource: &str, offset: u64) -> Result<CommitResponse, String> {
    store.commit_records(CommitRecordsParams {
        family: 1,
        realm: "acme",
        area: "orders",
        resource,
        expected_resource_next_offset: offset,
        events: &single_event(b"x"),
        ingest_metadata: None,
        mode: StreamWriteMode::Buffered,
    })
}

#[test]
fn should_not_keep_a_lock_for_every_resource_ever_written() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));

    // Act
    for index in 0..50 {
        commit_one(&store, &index.to_string(), 0).expect("commit one event");
    }

    // Assert
    assert_eq!(store.sequencing_guards.len(), 0);
}

#[test]
fn should_release_the_lock_of_a_rejected_commit() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));

    // Act
    let rejected = commit_one(&store, "42", 7);

    // Assert
    assert!(rejected.is_err());
    assert_eq!(store.sequencing_guards.len(), 0);
}

#[test]
fn should_share_one_lock_while_an_earlier_user_leaves() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let first = store.resource_sequence_guard(1, "acme", "orders", "42");
    let second = store.resource_sequence_guard(1, "acme", "orders", "42");

    // Act
    drop(first);
    let third = store.resource_sequence_guard(1, "acme", "orders", "42");

    // Assert
    assert!(second.is_same_lock(&third));
    let _held = second.lock();
    assert!(third.try_lock().is_none());
}

#[test]
fn should_never_admit_two_writers_while_locks_are_released() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let writing = AtomicBool::new(false);
    let overlaps = AtomicU64::new(0);

    // Act
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..20_000 {
                    let guard = store.resource_sequence_guard(1, "acme", "orders", "42");
                    let _held = guard.lock();
                    if writing.swap(true, Ordering::SeqCst) {
                        overlaps.fetch_add(1, Ordering::SeqCst);
                    }
                    std::hint::spin_loop();
                    writing.store(false, Ordering::SeqCst);
                }
            });
        }
    });

    // Assert
    assert_eq!(overlaps.load(Ordering::SeqCst), 0);
    assert_eq!(store.sequencing_guards.len(), 0);
}
