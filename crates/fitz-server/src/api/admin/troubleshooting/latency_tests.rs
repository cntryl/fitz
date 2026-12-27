//! When slow requests of a domain count as latency pressure.

use super::{analyze_schedule, analyze_stream, DiagnosticSeverity, ScoredHotspot};
use crate::api::admin::list::{
    ScheduleInfo, ScheduleLatencyBuckets, StreamInfo, StreamLatencyBuckets,
};
use time::UtcDateTime;

/// The entry of one enabled schedule, with `fast` and `slow` Schedule requests.
fn schedule_entry(fast: usize, slow: usize) -> ScoredHotspot {
    let schedules = [ScheduleInfo::enabled_snapshot(
        1,
        "acme".into(),
        "jobs".into(),
        "report".into(),
        "run".into(),
        "0 * * * *".into(),
        "2999-01-01T00:00:00Z",
    )];
    let buckets = ScheduleLatencyBuckets {
        under_1ms: fast,
        under_500ms: slow,
        ..ScheduleLatencyBuckets::default()
    };
    analyze_schedule(&schedules, &[], buckets, 0, 0, 0, UtcDateTime::now())
        .hotspots
        .remove(0)
}

/// The hints of one stream with an append session, after `slow` slow requests.
fn stream_hints(slow: usize) -> Vec<String> {
    let streams = [StreamInfo {
        route_family: 1,
        realm: "acme".into(),
        area: "events".into(),
        resource: "orders".into(),
        committed_event_count: 1,
        offset: 0,
        watermark: 0,
        size_bytes: 1,
        sessions_active: 1,
        subscriptions_active: 0,
    }];
    let buckets = StreamLatencyBuckets {
        under_500ms: slow,
        ..StreamLatencyBuckets::default()
    };
    analyze_stream(&streams, buckets, UtcDateTime::now())
        .hotspots
        .remove(0)
        .hotspot
        .snapshot
        .explanation_hints
}

#[test]
fn should_not_mark_a_schedule_for_one_slow_request() {
    // Arrange
    let (fast, slow) = (0, 1);

    // Act
    let entry = schedule_entry(fast, slow);

    // Assert
    assert_eq!(
        entry.hotspot.snapshot.severity,
        DiagnosticSeverity::Informational
    );
}

#[test]
fn should_mark_a_schedule_for_several_slow_requests() {
    // Arrange
    let (fast, slow) = (0, 3);

    // Act
    let entry = schedule_entry(fast, slow);

    // Assert
    assert_eq!(entry.hotspot.snapshot.severity, DiagnosticSeverity::High);
}

#[test]
fn should_judge_the_slow_share_once_enough_requests_are_seen() {
    // Arrange
    let (fast, slow) = (3, 2);

    // Act
    let entry = schedule_entry(fast, slow);

    // Assert
    assert_eq!(entry.hotspot.snapshot.severity, DiagnosticSeverity::Medium);
}

#[test]
fn should_say_that_schedule_latency_belongs_to_the_whole_domain() {
    // Arrange
    let (fast, slow) = (0, 3);

    // Act
    let entry = schedule_entry(fast, slow);

    // Assert
    let hints = entry.hotspot.snapshot.explanation_hints;
    assert!(
        hints.iter().any(|hint| hint.contains("all of Schedule")),
        "{hints:?}"
    );
}

#[test]
fn should_not_name_stream_latency_for_one_slow_request() {
    // Arrange
    let slow = 1;

    // Act
    let hints = stream_hints(slow);

    // Assert
    assert!(
        !hints.iter().any(|hint| hint.contains("latency")),
        "{hints:?}"
    );
}

#[test]
fn should_say_that_stream_latency_belongs_to_the_whole_domain() {
    // Arrange
    let slow = 3;

    // Act
    let hints = stream_hints(slow);

    // Assert
    assert!(
        hints.iter().any(|hint| hint.contains("all of Stream")),
        "{hints:?}"
    );
}
