//! The area and realm checkpoints that follow a group commit.

use super::group_commit::{appended_session, run_queued};
use super::*;
use crate::domain::protocol::{BatchCommitted, StreamWriteMode};
use crate::domain::sink::model::{WatermarkCommit, WatermarkTargets};
use crate::domain::store::{CommitRecordsParams, EventPayload, StreamStore};
use fitz_core::runtime::{DomainPublishEvent, Mailbox};
use std::time::Instant;

fn store(context: &TestContext) -> &StreamStore {
    &context.sink.config.stream_store
}

/// Area and realm checkpoint writes submitted so far.
fn checkpoint_writes(context: &TestContext) -> (u64, u64) {
    (
        store(context).area_checkpoint_writes_for_tests(),
        store(context).realm_checkpoint_writes_for_tests(),
    )
}

fn area_row(context: &TestContext, realm: &str, area: &str) -> Option<u64> {
    store(context)
        .get_persisted_area_watermark(context.family.as_u64(), realm, area)
        .expect("area checkpoint")
}

fn realm_row(context: &TestContext, realm: &str) -> Option<u64> {
    store(context)
        .get_persisted_realm_watermark(context.family.as_u64(), realm)
        .expect("realm checkpoint")
}

/// Stage one event on each route and build the COMMITs, ready to be queued.
fn waiting_commits<'a>(context: &TestContext, routes: &[&'a str]) -> Vec<(&'a str, Vec<u8>)> {
    routes
        .iter()
        .map(|route| {
            let session = appended_session(context, route, b"placed");
            (*route, build_stream_commit(session, 1))
        })
        .collect()
}

/// Commit one event without telling the coordinators, which is what a broker
/// that stops between a commit and its checkpoints leaves behind.
fn commit_unannounced(
    store: &StreamStore,
    family: RouteFamily,
    (realm, area, resource): (&str, &str, &str),
    expected_resource_next_offset: u64,
) -> BatchCommitted {
    let events = [EventPayload {
        body: Bytes::from_static(b"placed"),
        metadata: None,
        discriminator: None,
    }];
    let commit = store
        .commit_records(CommitRecordsParams {
            family: family.as_u64(),
            realm,
            area,
            resource,
            expected_resource_next_offset,
            events: &events,
            ingest_metadata: None,
            mode: StreamWriteMode::Sync,
        })
        .expect("commit");
    BatchCommitted {
        first_area_offset: commit.first_area_offset,
        last_area_offset: commit.last_area_offset,
        first_realm_offset: commit.first_realm_offset,
        last_realm_offset: commit.last_realm_offset,
        first_global_offset: commit.first_global_offset,
        last_global_offset: commit.last_global_offset,
    }
}

fn watch_notices(context: &TestContext, route: &str) -> Arc<Mailbox> {
    let mailbox = Arc::new(Mailbox::new(8));
    context.router.register(
        RouteAddress::new(context.family, Route::new(route)),
        mailbox.clone(),
    );
    mailbox
}

/// The `previous` and `watermark` values of the next notice.
fn next_notice(mailbox: &Mailbox) -> (u64, u64) {
    let envelope = mailbox
        .receiver()
        .recv_timeout(Duration::from_secs(2))
        .expect("watermark notice");
    let event = envelope
        .payload::<DomainPublishEvent>()
        .expect("publish event");
    let body: serde_json::Value = serde_json::from_slice(&event.payload).expect("notice body");
    (
        body["previous"].as_u64().expect("previous"),
        body["watermark"].as_u64().expect("watermark"),
    )
}

#[test]
fn should_write_one_checkpoint_per_scope_for_a_group_in_one_area() {
    // Arrange
    let context = setup_test_context();
    let commits = waiting_commits(
        &context,
        &[
            "stream://bench/orders/a",
            "stream://bench/orders/b",
            "stream://bench/orders/c",
        ],
    );
    let before = checkpoint_writes(&context);

    // Act
    run_queued(&context, &commits);

    // Assert
    let after = checkpoint_writes(&context);
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 1));
    assert_eq!(area_row(&context, "bench", "orders"), Some(2));
    assert_eq!(realm_row(&context, "bench"), Some(2));
}

#[test]
fn should_write_one_checkpoint_for_each_scope_of_a_group_across_areas() {
    // Arrange
    let context = setup_test_context();
    let commits = waiting_commits(
        &context,
        &[
            "stream://bench/orders/a",
            "stream://bench/audit/b",
            "stream://other/orders/c",
            "stream://bench/orders/d",
        ],
    );
    let before = checkpoint_writes(&context);

    // Act
    run_queued(&context, &commits);

    // Assert
    let after = checkpoint_writes(&context);
    assert_eq!((after.0 - before.0, after.1 - before.1), (3, 2));
    assert_eq!(area_row(&context, "bench", "orders"), Some(1));
    assert_eq!(area_row(&context, "bench", "audit"), Some(0));
    assert_eq!(area_row(&context, "other", "orders"), Some(0));
    assert_eq!(realm_row(&context, "bench"), Some(2));
    assert_eq!(realm_row(&context, "other"), Some(0));
}

#[test]
fn should_retry_a_failed_checkpoint_that_several_commits_waited_for() {
    // Arrange
    let context = setup_test_context();
    let commits = waiting_commits(
        &context,
        &[
            "stream://bench/orders/a",
            "stream://bench/orders/b",
            "stream://bench/orders/c",
        ],
    );
    let before = checkpoint_writes(&context);
    context.sink.inspect_family_for_tests(context.family, |_| {
        StreamStore::fail_next_area_watermark_persist_for_tests();
    });

    // Act
    run_queued(&context, &commits);
    let deadline = Instant::now() + Duration::from_secs(2);
    while area_row(&context, "bench", "orders").is_none() {
        assert!(Instant::now() < deadline, "checkpoint was never retried");
        std::thread::yield_now();
    }

    // Assert
    let after = checkpoint_writes(&context);
    assert_eq!((after.0 - before.0, after.1 - before.1), (2, 1));
    assert_eq!(area_row(&context, "bench", "orders"), Some(2));
    assert_eq!(realm_row(&context, "bench"), Some(2));
}

#[test]
fn should_not_restore_checkpoints_for_a_realm_dropped_after_its_commits() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, "stream://acme/logs/events", 1, b"old");
    let family = context.family;

    // Act
    let (writes, acme_idle) = context
        .sink
        .inspect_family_for_tests(family, move |runtime| {
            // Read here: the seed's COMMIT is answered before its checkpoints.
            let counts = |store: &StreamStore| {
                (
                    store.area_checkpoint_writes_for_tests(),
                    store.realm_checkpoint_writes_for_tests(),
                )
            };
            let before = counts(&runtime.core.stream_store);
            for (realm, expected) in [("acme", 1), ("acme", 2), ("zeta", 0)] {
                let batch = commit_unannounced(
                    &runtime.core.stream_store,
                    family,
                    (realm, "logs", "events"),
                    expected,
                );
                runtime.enqueue_watermark_commit(WatermarkCommit {
                    checkpoints: None,
                    family,
                    realm: realm.into(),
                    area: "logs".into(),
                    batch,
                    targets: WatermarkTargets::both(),
                });
            }
            let scope = crate::domain::StreamDropScope::parse(family, "stream://acme/*").unwrap();
            runtime
                .core
                .stream_store
                .drop_scope(&scope, StreamWriteMode::Sync)
                .unwrap();
            runtime.service_watermark_timers();
            let after = counts(&runtime.core.stream_store);
            // Idle: no range, retry timer or unsent notice is left behind.
            let area = crate::domain::sink::model::StreamAreaScope {
                family,
                realm: "acme".into(),
                area: "logs".into(),
            };
            let realm = crate::domain::sink::model::StreamRealmScope {
                family,
                realm: "acme".into(),
            };
            (
                (after.0 - before.0, after.1 - before.1),
                (
                    runtime.watermark_coordinators.area[&area].0.is_idle(),
                    runtime.watermark_coordinators.realm[&realm].0.is_idle(),
                ),
            )
        });

    // Assert
    assert_eq!(writes, (1, 1));
    assert_eq!(acme_idle, (true, true));
    assert_eq!(area_row(&context, "acme", "logs"), None);
    assert_eq!(realm_row(&context, "acme"), None);
    assert_eq!(area_row(&context, "zeta", "logs"), Some(0));
    assert_eq!(realm_row(&context, "zeta"), Some(0));
}

#[test]
fn should_recover_positions_after_a_stop_before_the_checkpoint() {
    // Arrange
    let engine = fitz_storage::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let stopped = setup_test_context_on_engine(
        engine.clone(),
        StreamSubscriptionLimits::default(),
        |sink| sink,
    );
    for expected in 0..3 {
        commit_unannounced(
            store(&stopped),
            stopped.family,
            ("bench", "orders", "a"),
            expected,
        );
    }
    drop(stopped);
    let context =
        setup_test_context_on_engine(engine, StreamSubscriptionLimits::default(), |sink| sink);
    let readable = context
        .sink
        .get_watermark_for_tests(context.family, "bench", "orders")
        .expect("area watermark");
    let commits = waiting_commits(
        &context,
        &["stream://bench/orders/b", "stream://bench/orders/c"],
    );
    let before = checkpoint_writes(&context);

    // Act
    run_queued(&context, &commits);

    // Assert
    assert_eq!(readable, 2);
    let after = checkpoint_writes(&context);
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 1));
    assert_eq!(area_row(&context, "bench", "orders"), Some(4));
    assert_eq!(realm_row(&context, "bench"), Some(4));
}

#[test]
fn should_notify_the_step_a_whole_group_made() {
    // Arrange
    let context = setup_test_context();
    let area = watch_notices(&context, "stream://bench/orders/*/watermark");
    let realm = watch_notices(&context, "stream://bench/*/*/watermark");
    seed_committed_stream_route(&context, "stream://bench/orders/seed", 2, b"seed");
    let seeded = (next_notice(&area), next_notice(&realm));
    let commits = waiting_commits(
        &context,
        &[
            "stream://bench/orders/a",
            "stream://bench/orders/b",
            "stream://bench/orders/c",
        ],
    );

    // Act
    run_queued(&context, &commits);
    let notices = (next_notice(&area), next_notice(&realm));

    // Assert
    assert_eq!(seeded, ((0, 1), (0, 1)));
    assert_eq!(notices, ((1, 4), (1, 4)));
}

#[test]
fn should_notify_from_the_previous_checkpoint_when_coordinators_start_after_persistence() {
    // Arrange
    let context = setup_test_context();
    let family = context.family;
    let area = watch_notices(&context, "stream://bench/orders/*/watermark");
    let realm = watch_notices(&context, "stream://bench/*/*/watermark");
    let store = store(&context);
    let route = ("bench", "orders", "events");
    commit_unannounced(store, family, route, 0);
    commit_unannounced(store, family, route, 1);
    let batch = commit_unannounced(store, family, route, 2);
    store
        .set_watermark(family.as_u64(), "bench", "orders", 2)
        .unwrap();
    store
        .set_realm_watermark(family.as_u64(), "bench", 2)
        .unwrap();
    let before = checkpoint_writes(&context);

    // Act
    context
        .sink
        .inspect_family_for_tests(family, move |runtime| {
            runtime.enqueue_watermark_commit(WatermarkCommit {
                family,
                realm: "bench".into(),
                area: "orders".into(),
                batch,
                targets: WatermarkTargets::both(),
                checkpoints: Some(crate::domain::store::ScopeCheckpoints {
                    area: Some((1, 2)),
                    realm: Some((1, 2)),
                }),
            });
            runtime.service_watermark_timers();
        });

    // Assert
    assert_eq!((next_notice(&area), next_notice(&realm)), ((1, 2), (1, 2)));
    assert_eq!(checkpoint_writes(&context), before);
}
