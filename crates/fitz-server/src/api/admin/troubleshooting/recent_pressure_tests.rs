//! Totals since start say nothing about now; only a recent increase does.

use super::recent_pressure::{LaneTotals, PressureHistory, PressureTotals};
use super::{analyze_schedule, DiagnosticSeverity};
use crate::api::admin::list::{ScheduleInfo, ScheduleLatencyBuckets};
use fitz_core::runtime::utc::rfc3339;
use std::time::{Duration, Instant};
use time::{SignedDuration, UtcDateTime};

fn timeouts(count: u64) -> PressureTotals {
    PressureTotals {
        rpc_request_timeouts: count,
        ..PressureTotals::default()
    }
}

fn after(start: Instant, seconds: u64) -> Instant {
    start + Duration::from_secs(seconds)
}

#[test]
fn should_report_nothing_recent_without_an_earlier_sample_in_the_window() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);

    // Act
    let recent = history.observe(after(start, 3600), &timeouts(5));

    // Assert
    assert_eq!(recent, PressureTotals::default());
}

#[test]
fn should_count_everything_for_a_first_request_soon_after_start() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);

    // Act
    let recent = history.observe(after(start, 60), &timeouts(5));

    // Assert
    assert_eq!(recent, timeouts(5));
}

#[test]
fn should_report_an_increase_since_a_sample_within_the_window() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);
    history.observe(after(start, 3600), &timeouts(5));

    // Act
    let recent = history.observe(after(start, 3630), &timeouts(7));

    // Assert
    assert_eq!(recent, timeouts(2));
}

#[test]
fn should_forget_a_timeout_once_the_window_has_passed() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);
    for sample in 1..=20 {
        history.observe(after(start, sample * 30), &timeouts(1));
    }

    // Act
    let recent = history.observe(after(start, 630), &timeouts(1));

    // Assert
    assert_eq!(recent, PressureTotals::default());
}

#[test]
fn should_report_only_the_latency_observed_within_the_window() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);
    let latency = |fast: usize, slow: usize| PressureTotals {
        schedule_latency: ScheduleLatencyBuckets {
            under_1ms: fast,
            over_5s: slow,
            ..ScheduleLatencyBuckets::default()
        },
        ..PressureTotals::default()
    };
    history.observe(after(start, 3600), &latency(10, 4));

    // Act
    let recent = history.observe(after(start, 3630), &latency(12, 4));

    // Assert
    assert_eq!(recent, latency(2, 0));
}

#[test]
fn should_show_totals_since_start_as_information() {
    // Arrange
    let totals = PressureTotals {
        rpc_request_timeouts: 3,
        schedule_ack_failures: 2,
        queue_dead_letter_transitions: 7,
        lanes: LaneTotals {
            queue_complete_rejected: 2,
            ..LaneTotals::default()
        },
        ..PressureTotals::default()
    };

    // Act
    let notes = (
        totals.rpc_notes(),
        totals.schedule_notes(),
        totals.queue_notes(),
    );

    // Assert
    assert_eq!(
        notes,
        (
            vec!["3 request timeout(s) since the broker started".to_string()],
            vec!["2 ack failure(s) since the broker started".to_string()],
            vec![
                "7 dead-letter transition(s) since the broker started".to_string(),
                "2 queue complete rejection(s) since the broker started".to_string(),
            ],
        )
    );
}

fn schedule_with_future_run() -> ScheduleInfo {
    let now = UtcDateTime::now();
    ScheduleInfo {
        route_family: 1,
        realm: "prod".to_string(),
        area: "jobs".to_string(),
        resource: "billing".to_string(),
        operation: "send".to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
        next_run: rfc3339(now + SignedDuration::seconds(1800)),
        last_run: Some(rfc3339(now - SignedDuration::seconds(1800))),
        executions_total: 7,
        enabled: true,
    }
}

fn schedule_analysis(pending_claims: usize, skipped_at_start: u64) -> super::DiagnosticSnapshot {
    let claims: Vec<_> = (0..pending_claims)
        .map(|_| crate::control::admin::SchedulePendingClaimInfo {
            route_family: 1,
            route: "schedule://prod/jobs/billing/send".to_string(),
            delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
            fire_ms: 1,
            claimed_at_ms: 1,
        })
        .collect();
    let analysis = analyze_schedule(
        &[schedule_with_future_run()],
        &claims,
        ScheduleLatencyBuckets::default(),
        0,
        0,
        skipped_at_start,
        UtcDateTime::now(),
    );
    analysis.diagnostics.snapshot
}

#[test]
fn should_not_report_a_current_stale_handoff_for_occurrences_skipped_at_start() {
    // Arrange
    let skipped_at_start = 1;

    // Act
    let snapshot = schedule_analysis(0, skipped_at_start);

    // Assert
    assert_eq!(
        (snapshot.current_stage.as_str(), snapshot.severity),
        ("healthy", DiagnosticSeverity::Informational)
    );
}

#[test]
fn should_still_show_how_many_occurrences_were_skipped_at_start() {
    // Arrange
    let skipped_at_start = 4;

    // Act
    let snapshot = schedule_analysis(0, skipped_at_start);

    // Assert
    assert!(snapshot
        .explanation_hints
        .contains(&"4 overdue normalization(s)".to_string()));
}

#[test]
fn should_report_a_pending_fire_claim_as_a_stale_handoff() {
    // Arrange
    let pending_claims = 1;

    // Act
    let snapshot = schedule_analysis(pending_claims, 0);

    // Assert
    assert_eq!(
        (snapshot.current_stage.as_str(), snapshot.severity),
        ("stale_handoff", DiagnosticSeverity::High)
    );
}

#[test]
fn should_report_a_recent_schedule_failure_of_one_family() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);
    history.observe_families(after(start, 60), [(1, (2, 0))].into());

    // Act
    let recent = history.family_increase(after(start, 90), 2, (1, 0));

    // Assert
    assert_eq!(recent, (1, 0));
}

#[test]
fn should_not_report_a_family_failure_from_before_the_window() {
    // Arrange
    let start = Instant::now();
    let mut history = PressureHistory::starting_at(start);
    history.observe_families(after(start, 3600), [(1, (2, 1))].into());

    // Act
    let recent = history.family_increase(after(start, 3660), 1, (2, 1));

    // Assert
    assert_eq!(recent, (0, 0));
}
