use super::*;
use crate::domain::actor::QUEUE_ACTOR_REPLY_TIMEOUT;
use crate::domain::QueueKey;
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::{DeliveryError, Envelope, MailboxSink, Router};
use model::{
    QueueFamilyState, QUEUE_ACTOR_IDLE_TTL, QUEUE_IDLE_SWEEP_BATCH_SIZE, QUEUE_MAX_EMPTY_ACTORS,
};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod actor_delivery;
mod admin_observation;
mod backlog_view;
mod busy_counts;
mod busy_family;
mod dead_letter_answers;
mod dead_letter_view;
mod empty_queues;
mod routing_watch_and_admin;
use routing_watch_and_admin::*;
mod cleanup_and_eviction;
mod client_bench;
mod correctness;
mod family_cleanup;
mod fault_injection;
mod lease_answers;
mod live_gauges;
mod max_attempts;
mod random_use;
mod reply_deadlines;
mod retention;
mod startup_list;
mod stored_ages;
mod trace_contexts;
mod unknown_names;
mod unsettled_writes;
mod wakeups;
mod wildcard_reserve;

#[test]
fn should_advance_queue_maintenance_deadlines_only_when_due() {
    // Arrange
    let start = Instant::now();
    let mut clock =
        super::maintenance_clock::QueueMaintenanceClock::new(start, Some(Duration::from_secs(2)));

    // Act
    let idle_due = clock.idle_sweep_due(start);
    let dedup_due = clock.dedup_sweep_due(start);
    let flush_early = clock.fast_flush_due(start);
    let flush_due = clock.fast_flush_due(start + Duration::from_secs(2));

    // Assert
    assert!(idle_due);
    assert!(dedup_due);
    assert!(!flush_early);
    assert!(flush_due);
    assert!(!clock.idle_sweep_due(start));
    assert!(!clock.dedup_sweep_due(start));
    assert!(!clock.fast_flush_due(start + Duration::from_secs(2)));
}
