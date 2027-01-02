//! A `CREATE_BATCH` under the message limit can be too large for storage.

use super::startup_load::cloud_storage;
use super::*;
use crate::domain::protocol::{ScheduleMessage, ScheduleResponse};

/// Storage with this budget accepts at most 4 MiB in one transaction.
fn family_with_a_small_budget() -> (tempfile::TempDir, ScheduleActor) {
    let (directory, engine) = cloud_storage(64);
    let actor = ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        ScheduleStore::new(engine),
        fitz_storage::domains::WritePolicy::CloudBuffered,
        Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30))),
    );
    (directory, actor)
}

/// The wire code of the error, if the family refuses `count` definitions.
fn create_batch(actor: &mut ScheduleActor, count: usize) -> Option<u16> {
    let entries = (0..count)
        .map(|index| ScheduleCreateEntry {
            route: format!("schedule://acme/jobs/job-{index}/run"),
            cron: "0 9 * * *".to_string(),
            delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
            payload: Bytes::new(),
        })
        .collect();
    match actor.handle(ScheduleMessage::CreateBatch { entries }) {
        ScheduleResponse::Error(failure) => Some(failure.category.code()),
        _ => None,
    }
}

#[test]
fn should_answer_bad_request_when_a_batch_is_larger_than_storage_accepts() {
    // Arrange
    let (_directory, mut actor) = family_with_a_small_budget();

    // Act
    let whole = create_batch(&mut actor, 8_000);
    let stored = actor.store.load_all(1).expect("load").len();
    let half = create_batch(&mut actor, 4_000);

    // Assert
    assert_eq!((whole, stored), (Some(7008), 0));
    assert_eq!(half, None);
}
