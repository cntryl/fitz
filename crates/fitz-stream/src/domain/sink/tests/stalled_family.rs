//! Reads and maintenance of a family that hangs leave room for session cleanup.

use super::*;
use fitz_core::testkit::stalled_family::{a_thousand_calls, answers_again, clean_up_session};

/// A family with one stored stream, `acme/events/orders`.
fn context() -> TestContext {
    let context = setup_test_context();
    let store = &context.sink.config.stream_store;
    super::snapshot::commit_events(store, context.family, "acme", "events", "orders", &[b"x"]);
    context
}

/// Make the family hang until something is sent.
fn stall(context: &TestContext) -> crossbeam_channel::Sender<()> {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    let sink = &context.sink;
    sink.block_family_actor_for_tests(context.family, entered_tx, release_rx);
    entered_rx.recv().expect("the family should hang");
    release_tx
}

fn clean_up(
    context: &TestContext,
    release: &crossbeam_channel::Sender<()>,
) -> Result<(), DeliveryError> {
    let address = RouteAddress::new(context.family, Route::new("stream://cleanup"));
    let queued = || context.sink.queued_for_tests(context.family);
    clean_up_session(&*context.sink, &address, 7, queued, release)
}

/// What becomes of a session cleanup after a thousand of these reads, which
/// tell whether the family answered. It must answer them again afterwards.
fn cleanup_after(
    answered: impl Fn(&StreamDomain, RouteFamily) -> bool + Sync,
) -> Result<(), DeliveryError> {
    let context = context();
    let release = stall(&context);
    let (sink, family) = (&*context.sink, context.family);
    let reads = a_thousand_calls(|| answered(sink, family));
    assert_eq!(reads, vec![false; 1_000]);
    let cleanup = clean_up(&context, &release);
    assert!(answers_again(|| answered(sink, family)), "no answer");
    cleanup
}

#[test]
fn should_accept_cleanup_when_a_thousand_resource_reads_ask_a_stalled_family() {
    // Arrange
    let read = |sink: &StreamDomain, family| {
        let found = sink.admin_find_resource(Some(family), "acme", "events", "orders");
        found.is_ok()
    };

    // Act
    let cleanup = cleanup_after(read);

    // Assert
    assert_eq!(cleanup, Ok(()));
}

#[test]
fn should_accept_cleanup_when_a_thousand_summaries_ask_a_stalled_family() {
    // Arrange
    let read = |sink: &StreamDomain, family: RouteFamily| {
        let (_, partial) = sink.admin_summary_sample(Some(family), 10, true);
        !partial.contains(&family.as_u64())
    };

    // Act
    let cleanup = cleanup_after(read);

    // Assert
    assert_eq!(cleanup, Ok(()));
}

#[test]
fn should_accept_cleanup_when_a_thousand_area_reads_ask_a_stalled_family() {
    // Arrange
    let read = |sink: &StreamDomain, family| {
        let rows = sink.admin_area_resources(Some(family), "acme", "events");
        rows.is_ok()
    };

    // Act
    let cleanup = cleanup_after(read);

    // Assert
    assert_eq!(cleanup, Ok(()));
}

#[test]
fn should_accept_cleanup_when_a_thousand_maintenance_ticks_ask_a_stalled_family() {
    // Arrange
    let context = context();
    let release = stall(&context);

    // Act
    for _ in 0..1_000 {
        context.sink.run_maintenance_slice();
    }
    let cleanup = clean_up(&context, &release);

    // Assert
    assert_eq!(cleanup, Ok(()));
}
