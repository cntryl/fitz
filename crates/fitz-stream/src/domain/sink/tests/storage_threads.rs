//! Storage threads end with their domain, and idle families stay off them.

use super::*;
use crate::domain::sink::model::{StreamDomainCommand, StreamFamilyRuntime};
use std::sync::atomic::{AtomicBool, Ordering};

/// Keep one storage thread busy with a job of `family` until something is sent.
/// The flag tells whether the job ended.
fn hold_storage_thread(
    context: &TestContext,
    family: RouteFamily,
) -> (crossbeam_channel::Sender<()>, Arc<AtomicBool>) {
    let (entered_tx, entered) = crossbeam_channel::bounded(1);
    let (release, released) = crossbeam_channel::bounded::<()>(1);
    let ended = Arc::new(AtomicBool::new(false));
    let signal = ended.clone();
    let submit = move |runtime: &mut StreamFamilyRuntime| {
        runtime.persist(move || {
            entered_tx.send(()).expect("report the storage job");
            let _ = released.recv();
            signal.store(true, Ordering::Release);
            Box::new(|_| {})
        });
    };
    let (reply, _done) = crossbeam_channel::bounded(1);
    context
        .sink
        .family_runtime
        .try_enqueue(
            family,
            fitz_core::runtime::FamilyActorLane::Normal,
            StreamDomainCommand::InspectForTests(Box::new(submit), reply),
        )
        .expect("submit a storage job");
    entered.recv().expect("the storage job started");
    (release, ended)
}

#[test]
fn should_finish_a_running_storage_job_before_stop_returns() {
    // Arrange
    let context = setup_test_context();
    let (release, ended) = hold_storage_thread(&context, context.family);
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        let _ = release.send(());
    });

    // Act
    context.sink.stop();
    let ended_at_stop = ended.load(Ordering::Acquire);

    // Assert
    releaser.join().expect("release the storage job");
    assert!(ended_at_stop);
}

#[test]
fn should_tick_an_idle_family_while_every_storage_thread_is_busy() {
    // Arrange
    let context =
        setup_test_context_configuring_sink(StreamSubscriptionLimits::default(), |sink| {
            sink.with_shard_count_for_tests(std::num::NonZeroUsize::MIN)
        });
    // The first tick finds the work that an earlier run left behind.
    context.sink.run_maintenance_slice_for_tests(context.family);
    let store = &context.sink.config.stream_store;
    assert!(!store.has_pending_maintenance(context.family.as_u64()));
    let (release, ended) = hold_storage_thread(&context, RouteFamily::new(2));

    // Act
    context.sink.run_maintenance_slice_for_tests(context.family);
    let still_busy = !ended.load(Ordering::Acquire);

    // Assert
    assert!(still_busy);
    release.send(()).expect("release the storage job");
}
