//! Real local WAL boundaries selected when completing a KV transaction.
use crate::domain::{KvActor, KvMessage, KvResourceScope, KvResponse, TxMode};
use bytes::Bytes;
use fitz_core::runtime::routing::RouteFamily;
use fitz_storage::domains::CommitPersistence;
use std::sync::Arc;
use std::time::Duration;

fn commit_with_policy(policy: CommitPersistence) -> (u64, u64, Vec<cntryl_midge::WriteOptions>) {
    let directory = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        cntryl_midge::Engine::open(
            cntryl_midge::OpenOptions::local(directory.path())
                .background_compaction_for_testing(false)
                .lease_ttl(Duration::from_secs(10))
                .build()
                .unwrap(),
        )
        .unwrap(),
    );
    let family = engine.create_column_family("tenant_default").unwrap();
    let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let store = crate::domain::store::KvStore::new(engine.clone())
        .with_commit_observer(Arc::clone(&observed));
    let mut actor = KvActor::new(store);
    let (tx_id, scope) = stage_transaction(&mut actor, family.id());
    let before = engine.metrics().get_runtime_metrics().unwrap();
    assert!(matches!(
        actor.handle(KvMessage::Commit {
            tx_id,
            scope,
            persistence: policy,
        }),
        KvResponse::CommitOk
    ));
    let after = engine.metrics().get_runtime_metrics().unwrap();
    drop(actor);
    crate::testkit::midge::shutdown_test_engine(engine);
    let options = observed.lock().clone();
    (
        after.wal_append_count - before.wal_append_count,
        after.wal_fsync_count - before.wal_fsync_count,
        options,
    )
}

fn stage_transaction(actor: &mut KvActor, family: u32) -> (u64, KvResourceScope) {
    let scope = KvResourceScope::new(RouteFamily::new(family), "test", "commit", "policy");
    let KvResponse::BeginOk { tx_id } = actor.handle(KvMessage::Begin {
        scope: scope.clone(),
        mode: TxMode::ReadWrite,
    }) else {
        panic!("BEGIN failed")
    };
    assert!(matches!(
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::from_static(b"key"),
            value: Bytes::from_static(b"value"),
        }),
        KvResponse::PutOk
    ));
    (tx_id, scope)
}

#[test]
fn should_acknowledge_cloud_wal_before_sync_kv_commit_returns_in_background_mode() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let options = cntryl_midge::OpenOptions::cloud_simulated(directory.path(), "kv", "commit")
        .build()
        .unwrap();
    let shutdown_budget = options.operation_timeout();
    let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
    let family = engine.create_column_family("tenant_default").unwrap();
    let mut actor = KvActor::new(engine.clone()).with_write_policies(
        fitz_storage::domains::WritePolicy::CloudBuffered,
        fitz_storage::domains::WritePolicy::CloudBuffered,
    );
    let (tx_id, scope) = stage_transaction(&mut actor, family.id());
    let before = engine.metrics().get_runtime_metrics().unwrap();

    // Act
    let response = actor.handle(KvMessage::Commit {
        tx_id,
        scope,
        persistence: CommitPersistence::Sync,
    });
    let after = engine.metrics().get_runtime_metrics().unwrap();

    // Assert
    assert!(matches!(response, KvResponse::CommitOk));
    assert!(after.cloud_async_wal_segments_sealed > before.cloud_async_wal_segments_sealed);
    assert!(after.cloud_async_wal_uploads_completed > before.cloud_async_wal_uploads_completed);
    drop(actor);
    crate::testkit::midge::shutdown_test_engine_with_timeout(engine, shutdown_budget);
}

#[test]
fn should_use_buffered_wal_when_kv_commit_selects_buffered() {
    // Arrange
    let policy = CommitPersistence::Buffered;

    // Act
    let (appends, _syncs, options) = commit_with_policy(policy);

    // Assert
    assert!(appends > 0);
    // Background group commit can fsync after Buffered is acknowledged.
    // Observe the actual engine arguments rather than a wall-clock window.
    assert_ne!(options, [] as [cntryl_midge::WriteOptions; 0]);
    assert!(options
        .iter()
        .all(|options| *options == cntryl_midge::WriteOptions::buffered()));
}

#[test]
fn should_wait_for_synced_wal_when_kv_commit_selects_sync() {
    // Arrange
    let policy = CommitPersistence::Sync;

    // Act
    let (appends, syncs, options) = commit_with_policy(policy);

    // Assert
    assert!(appends > 0);
    assert!(syncs > 0);
    assert!(options.contains(&cntryl_midge::WriteOptions::strict()));
}
