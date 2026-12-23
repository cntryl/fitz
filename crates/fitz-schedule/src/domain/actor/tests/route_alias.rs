//! A route with an extra leading slash must not alias another schedule's rows.

use super::*;
use crate::domain::protocol::{ScheduleFailureCategory, ScheduleMessage, ScheduleResponse};

const CANONICAL: &str = "schedule://acme/jobs/report/run";
const ALIAS: &str = "schedule:///acme/jobs/report/run";

fn start(store: &ScheduleStore, clock: &Arc<MockClock>) -> Result<ScheduleActor, String> {
    ScheduleActor::try_new_with_clock(
        RouteFamily::new(1),
        store.clone(),
        fitz_storage::domains::WritePolicy::Sync,
        clock.clone(),
    )
}

fn create(actor: &mut ScheduleActor, route: &str) -> ScheduleResponse {
    actor.handle(ScheduleMessage::Create {
        route: route.to_string(),
        cron: "* * * * *".to_string(),
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: Bytes::from_static(b"payload"),
    })
}

#[test]
fn should_reject_create_with_an_empty_leading_route_segment() {
    // Arrange
    let mut actor = make_actor();

    // Act
    let response = create(&mut actor, ALIAS);

    // Assert
    assert!(
        matches!(
            &response,
            ScheduleResponse::Error(failure)
                if failure.category == ScheduleFailureCategory::InvalidTarget
        ),
        "empty path segments are invalid: {response:?}"
    );
}

#[test]
fn should_restart_with_the_schedule_after_a_client_cancels_its_alias() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 50)));
    let store = ScheduleStore::new(create_test_engine_with_cfs(vec![1]));
    let mut actor = start(&store, &clock).expect("first start");
    let created = create(&mut actor, CANONICAL);
    create(&mut actor, ALIAS);
    actor.handle(ScheduleMessage::Cancel {
        route: ALIAS.to_string(),
    });
    clock.advance(Duration::from_mins(1));
    let fired = actor.claim_due_fires();
    drop(actor);

    // Act
    let restarted = start(&store, &clock).map(|actor| actor.schedule_count());

    // Assert
    assert!(matches!(created, ScheduleResponse::Ok));
    assert_eq!(fired.len(), 1, "the real schedule was never cancelled");
    assert_eq!(restarted, Ok(1));
}
