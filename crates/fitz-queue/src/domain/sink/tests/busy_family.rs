//! A family that is busy affects neither other families nor the honesty of
//! admin answers.

use super::client_bench::*;
use super::*;
use crate::domain::sink::model::QueueDomainCommand;
use crate::domain::{MessageId, QueueDeadLetterError};

/// Keep the family busy until something is sent on the returned channel.
fn occupy(bench: &Bench) -> crossbeam_channel::Sender<()> {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (leave_tx, leave_rx) = crossbeam_channel::bounded::<()>(1);
    let (reply_tx, _reply_rx) = crossbeam_channel::bounded(1);
    enqueue_control(
        bench,
        QueueDomainCommand::InspectForTests(
            Box::new(move |_| {
                entered_tx.send(()).expect("test waits");
                let _ = leave_rx.recv();
            }),
            reply_tx,
        ),
    )
    .expect("occupy the family");
    entered_rx.recv().expect("family is busy");
    leave_tx
}

fn enqueue_control(
    bench: &Bench,
    command: QueueDomainCommand,
) -> Result<(), fitz_core::runtime::FamilyActorEnqueueError> {
    bench.sink.family_runtime.try_enqueue(
        bench.family,
        fitz_core::runtime::FamilyActorLane::Control,
        command,
    )
}

#[test]
fn should_admit_an_idle_family_while_another_family_has_a_request_in_flight() {
    // Arrange
    let bench = Bench::new();
    let idle = RouteFamily::new(2);
    // Family 2 last measured one second per request, for example a slow commit.
    bench.sink.config.delivery_service_us[&2]
        .store(1_000_000, std::sync::atomic::Ordering::Relaxed);
    let busy = crate::domain::sink::model::admit_client_delivery(
        &bench.sink.inflight_client_deliveries[&1],
        &bench.sink.config.delivery_service_us[&1],
        true,
    )
    .expect("family 1 request");

    // Act
    let result = bench.sink.deliver(Envelope::from_route(
        RouteAddress::new(idle, Route::new("inbox://session/4")),
        RouteAddress::new(idle, Route::new("queue://inbound")),
        FrameContext::new(
            4,
            ChannelId::Pub,
            MessageType::new(ENQUEUE),
            encode_queue_send(ROUTE, b"x"),
            idle,
        ),
    ));

    // Assert
    drop(busy);
    assert!(result.is_ok(), "family 2 is idle: {result:?}");
}

#[test]
fn should_limit_each_family_to_its_own_requests_in_flight() {
    // Arrange
    let bench = Bench::new();
    let slow = &bench.sink.config.delivery_service_us[&2];
    slow.store(1_000_000, std::sync::atomic::Ordering::Relaxed);
    let admit = || {
        crate::domain::sink::model::admit_client_delivery(
            &bench.sink.inflight_client_deliveries[&2],
            slow,
            true,
        )
    };
    let _first = admit().expect("first request");

    // Act
    let second = admit();

    // Assert
    assert!(second.is_err(), "the slow family takes one at a time");
}

#[test]
fn should_report_an_unknown_outcome_when_a_busy_family_purges_a_dead_letter_later() {
    // Arrange
    let bench = Bench::new();
    let key = bench.key(ROUTE);
    let seeded = key.clone();
    let family = bench.family;
    bench.sink.inspect_family_for_tests(family, move |state| {
        let mut actor = crate::domain::QueueActor::with_clock(
            family,
            seeded.clone(),
            state.store.clone(),
            Box::new(fitz_core::runtime::clock::SystemClock),
            Some(1),
            state.dedup_store.clone(),
        );
        actor.handle_send(Bytes::from_static(b"job"), None);
        let _ = actor.handle_receive_for_session(7, 0, Some(1));
        actor.process_expired_timers();
        state.actor_registry.insert_for_tests(&seeded, actor);
    });
    let leave_tx = occupy(&bench);

    // Act
    let answer = bench.sink.purge_dead_letter(&key, MessageId::new(1));

    // Assert
    leave_tx.send(()).expect("family waits");
    let left = bench.sink.queue_snapshot_for_tests(family, ROUTE);
    assert_eq!(answer, Err(QueueDeadLetterError::OutcomeUnknown));
    assert_eq!(left.messages_dead_lettered, 0, "the purge ran afterwards");
}

#[test]
fn should_report_that_nothing_changed_when_the_family_has_stopped() {
    // Arrange
    let bench = Bench::new();
    bench.sink.stop_actor_for_tests();

    // Act
    let answer = bench
        .sink
        .replay_dead_letter(&bench.key(ROUTE), MessageId::new(1));

    // Assert
    assert!(
        matches!(answer, Err(QueueDeadLetterError::NotStarted(_))),
        "{answer:?}"
    );
}

#[test]
fn should_report_that_nothing_changed_when_the_family_is_full() {
    // Arrange
    let bench = Bench::new();
    let leave_tx = occupy(&bench);
    let now = Instant::now();
    let fill = || enqueue_control(&bench, QueueDomainCommand::SweepRuntimeStateAt(now, None));
    let refused = std::iter::repeat_with(fill).find_map(Result::err);

    // Act
    let answer = bench
        .sink
        .replay_dead_letter(&bench.key(ROUTE), MessageId::new(1));

    // Assert
    leave_tx.send(()).expect("family waits");
    let message = answer.expect_err("family is full").to_string();
    assert_eq!(
        refused,
        Some(fitz_core::runtime::FamilyActorEnqueueError::ControlLaneFull)
    );
    assert!(message.contains("nothing changed"), "{message}");
}

/// Dashboards keep asking while the family hangs.
#[test]
fn should_accept_control_work_when_a_thousand_admin_requests_ask_a_stalled_family() {
    // Arrange
    let bench = Bench::new();
    let worker = bench.client(7);
    bench.call(&worker, ENQUEUE, encode_queue_send(ROUTE, b"job"));
    bench.call(&worker, RESERVE, encode_queue_reserve(ROUTE, 300, 1));
    bench.sink.refresh_admin_snapshot_if_dirty();
    let held_before = bench.read_model.queue_inflight(None).len();
    let leave_tx = occupy(&bench);

    // Act
    for _ in 0..1_000 {
        let _ = bench.sink.request_admin_snapshot_refresh(None);
    }
    bench.sink.request_runtime_sweep_at(Instant::now());
    let queued = || bench.sink.family_runtime.ingress().queued_len(bench.family);
    let waiting = queued();
    let cleanup = std::thread::scope(|scope| {
        let cleanup = scope.spawn(|| {
            bench.sink.deliver_high_priority(Envelope::new(
                RouteAddress::new(bench.family, Route::new("queue://cleanup")),
                fitz_core::runtime::SessionCleanup {
                    session_id: worker.session,
                },
            ))
        });
        while queued() == waiting && !cleanup.is_finished() {
            std::thread::yield_now();
        }
        leave_tx.send(()).expect("family waits");
        cleanup.join().expect("cleanup")
    });
    bench.sink.refresh_admin_snapshot_if_dirty();

    // Assert
    let held_after = bench.read_model.queue_inflight(None).len();
    assert_eq!(waiting, 2, "one refresh and the sweep should wait");
    assert_eq!(cleanup, Ok(()));
    assert_eq!((held_before, held_after), (1, 0));
}
