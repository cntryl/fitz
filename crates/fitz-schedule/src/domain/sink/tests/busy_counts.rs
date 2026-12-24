//! A family that does not answer must not be read as empty.

use super::*;

fn two_family_sink() -> ScheduleDomain {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
}

fn block(sink: &ScheduleDomain) -> crossbeam_channel::Sender<()> {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx.recv().expect("Schedule actor should block");
    release_tx
}

#[test]
fn should_not_lower_failure_counter_when_one_family_is_slow_to_reply() {
    // Arrange
    let sink = two_family_sink();
    sink.set_live_publish_failures_for_tests(5);
    let release = block(&sink);

    // Act
    let while_busy = sink.notify_failure_count();
    release.send(()).expect("release Schedule actor");

    // Assert
    assert_eq!(while_busy, 5);
}

#[test]
fn should_keep_the_failure_counter_of_a_failed_family() {
    // Arrange
    let sink = two_family_sink();
    let family = RouteFamily::new(1);
    sink.set_live_publish_failures_for_tests(5);

    // Act
    sink.panic_family_for_tests(family);
    while sink.is_family_running(family) {
        std::thread::yield_now();
    }

    // Assert
    assert_eq!(sink.notify_failure_count(), 5);
}

#[test]
fn should_read_live_counts_without_waiting_for_a_busy_family() {
    // Arrange
    let sink = two_family_sink();
    let release = block(&sink);

    // Act
    let started = Instant::now();
    let _ = (
        sink.schedule_count(),
        sink.executions_per_minute(),
        sink.subscription_count(),
        sink.pending_fire_count(),
        sink.pending_ack_retry_count(),
        sink.oldest_pending_claim_age_seconds(),
        sink.notify_failure_count(),
        sink.ack_failure_count(),
        sink.overdue_normalization_count(),
    );
    let elapsed = started.elapsed();
    release.send(()).expect("release Schedule actor");

    // Assert
    assert!(elapsed < Duration::from_secs(1), "read took {elapsed:?}");
}

#[test]
fn should_fail_the_pending_claim_read_when_the_family_does_not_answer() {
    // Arrange
    let sink = two_family_sink();
    let release = block(&sink);

    // Act
    let claims = sink.read_pending_claims(&[RouteFamily::new(1)]);
    release.send(()).expect("release Schedule actor");

    // Assert
    assert!(claims.is_err());
}

/// A store that holds one definition with a pending claim.
fn store_with_a_pending_claim() -> Arc<cntryl_midge::Engine> {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
    let schedules = crate::domain::ScheduleStore::new(store.clone());
    let route = "schedule://acme/jobs/invoices/send";
    schedules
        .insert(
            1,
            crate::domain::store::ScheduleInsert {
                route,
                cron: "0 0 1 1 *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &bytes::Bytes::from_static(b"x"),
                next_fire_ms: u64::MAX / 2,
                last_fire_ms: None,
                executions_total: 0,
            },
            fitz_storage::domains::WritePolicy::Buffered,
        )
        .expect("insert a definition");
    schedules
        .claim_due_batch(
            1,
            &[crate::domain::store::ScheduleFireClaim {
                route,
                cron: "0 0 1 1 *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &bytes::Bytes::from_static(b"x"),
                claimed_at_ms: 1,
                next_fire_ms: u64::MAX / 2,
                previous_fire_ms: 1,
                last_fire_ms: None,
                executions_total: 0,
            }],
            fitz_storage::domains::WritePolicy::Buffered,
        )
        .expect("claim a fire");
    store
}

fn sink_over(store: Arc<cntryl_midge::Engine>) -> ScheduleDomain {
    ScheduleDomain::new(
        crate::domain::ScheduleStore::new(store),
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
}

#[test]
fn should_count_a_stored_claim_once_a_restarted_family_has_loaded() {
    // Arrange
    let restarted = sink_over(store_with_a_pending_claim());

    // Act
    restarted.preload_persisted_families().expect("load");

    // Assert
    assert_eq!(
        (restarted.schedule_count(), restarted.pending_fire_count()),
        (1, 1)
    );
}

#[test]
fn should_not_know_the_claim_age_of_a_family_that_has_not_loaded() {
    // Arrange
    let restarted = sink_over(store_with_a_pending_claim());

    // Act
    let age = restarted
        .family_counts(RouteFamily::new(1))
        .and_then(|counts| counts.oldest_pending_claim_age_seconds);

    // Assert
    assert_eq!(age, None);
}

#[test]
fn should_name_a_family_that_the_totals_leave_out() {
    // Arrange
    // Both families have a column family, so neither is known before loading.
    let restarted = sink_over(store_with_a_pending_claim());
    let before_loading = restarted.families_without_counts().len();

    // Act
    restarted.preload_persisted_families().expect("load");

    // Assert
    assert_eq!(
        (before_loading, restarted.families_without_counts().len()),
        (2, 0)
    );
}

#[test]
fn should_wait_once_for_the_claims_of_several_silent_families() {
    // Arrange
    let sink = two_family_sink();
    let releases = sink
        .route_families
        .iter()
        .map(|&family| {
            let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
            let (release_tx, release_rx) = crossbeam_channel::bounded(1);
            sink.block_family_for_tests(family, entered_tx, release_rx);
            entered_rx.recv().expect("Schedule actor should block");
            release_tx
        })
        .collect::<Vec<_>>();
    let started = std::time::Instant::now();

    // Act
    let claims = sink.read_pending_claims(&sink.route_families);
    let waited = started.elapsed();
    drop(releases);

    // Assert
    assert_eq!(
        (claims.is_err(), waited.as_millis() < 1_900),
        (true, true),
        "{waited:?}"
    );
}
