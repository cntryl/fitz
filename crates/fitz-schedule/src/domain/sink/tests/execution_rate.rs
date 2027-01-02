//! Executions per minute after the clock ran ahead and was corrected.

use super::super::model::now_epoch_ms;
use super::*;
use crate::domain::{ScheduleActor, ScheduleStore};

const ROUTE: &str = "schedule://acme/jobs/report/run";
const HOUR: Duration = Duration::from_hours(1);

fn assert_rate(sink: &ScheduleDomain, expected: f64) {
    let rate = sink.executions_per_minute();
    assert!((rate - expected).abs() < f64::EPSILON, "{rate}");
}

/// Fire one schedule while the clock is an hour ahead, then restart with the
/// correct time.
fn restarted_after_a_fire_in_the_future() -> ScheduleDomain {
    let store = ScheduleStore::new(crate::testkit::create_in_memory_test_engine_with_cfs(&[1]));
    let clock = Arc::new(MockClock::new(now_epoch_ms()));
    clock.advance(HOUR);
    let mut ahead = ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        store.clone(),
        fitz_storage::domains::WritePolicy::Buffered,
        clock.clone(),
    );
    ahead
        .create_schedule(ROUTE.to_string(), "* * * * *".to_string(), Bytes::new())
        .expect("create");
    clock.advance(Duration::from_mins(1));
    let claims: Vec<_> = ahead
        .claim_due_fires()
        .into_iter()
        .map(|claim| (claim.fire_ms, claim.route))
        .collect();
    let (acknowledged, _) = ahead.ack_pending_fire_claims(&claims).expect("acknowledge");
    assert_eq!(acknowledged, 1);

    let sink = ScheduleDomain::new_with_store_and_families(
        store,
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
        &[RouteFamily::new(1)],
    );
    sink.preload_persisted_families().expect("restart");
    sink
}

#[test]
fn should_not_count_a_fire_from_the_future_after_a_restart() {
    // Arrange
    let sink = restarted_after_a_fire_in_the_future();

    // Act
    sink.push_recent_acknowledgement_for_tests(now_epoch_ms());

    // Assert
    assert_rate(&sink, 1.0);
}

#[test]
fn should_forget_old_executions_when_the_clock_was_set_back() {
    // Arrange
    let sink = restarted_after_a_fire_in_the_future();
    let now = now_epoch_ms();
    sink.push_recent_acknowledgement_for_tests(now + 3_600_000);
    sink.push_recent_acknowledgement_for_tests(now - 120_000);

    // Act
    sink.push_recent_acknowledgement_for_tests(now);

    // Assert
    assert_rate(&sink, 1.0);
}
