//! The timeline of a resource with several operations.

use super::{schedule_resource_timeline, ResourceTimeline};
use crate::api::admin::list::ScheduleInfo;
use crate::api::admin::ResourcePath;
use fitz_core::runtime::utc::rfc3339;
use time::{SignedDuration, UtcDateTime};

const PATH: ResourcePath<'static> = ResourcePath {
    realm: "acme",
    area: "billing",
    resource: "invoices",
};

fn schedule(operation: &str, next_run: UtcDateTime) -> ScheduleInfo {
    ScheduleInfo {
        route_family: 1,
        realm: "acme".to_string(),
        area: "billing".to_string(),
        resource: "invoices".to_string(),
        operation: operation.to_string(),
        cron: "0 * * * *".to_string(),
        delivery_mode: crate::domains::schedule::ScheduleDeliveryMode::Broadcast,
        next_run: rfc3339(next_run),
        last_run: None,
        executions_total: 0,
        enabled: true,
    }
}

fn timeline(schedules: &[ScheduleInfo]) -> ResourceTimeline {
    schedule_resource_timeline(schedules, 0, 0, 0, 0, 0, 0, &PATH, 10)
}

#[test]
fn should_pair_the_named_operation_with_its_own_next_run() {
    // Arrange
    let soon = UtcDateTime::now() + SignedDuration::minutes(5);
    let later = UtcDateTime::now() + SignedDuration::days(300);
    let schedules = [schedule("yearly", later), schedule("hourly", soon)];

    // Act
    let timeline = timeline(&schedules);

    // Assert
    assert_eq!(
        (
            timeline.events[0].summary.clone(),
            timeline.events[0].operation.as_deref()
        ),
        (
            format!("hourly next runs at {}", rfc3339(soon)),
            Some("hourly")
        )
    );
}

#[test]
fn should_report_an_overdue_operation_when_a_sibling_runs_later() {
    // Arrange
    let overdue = UtcDateTime::now() - SignedDuration::minutes(10);
    let later = UtcDateTime::now() + SignedDuration::days(300);
    let schedules = [schedule("yearly", later), schedule("hourly", overdue)];

    // Act
    let timeline = timeline(&schedules);

    // Assert
    assert_eq!(timeline.diagnostics.current_stage, "stale_handoff");
    assert!(
        timeline.events[0].summary.starts_with("hourly overdue by "),
        "{}",
        timeline.events[0].summary
    );
}
