use super::*;

use crate::domain::actor::recovery_store::QueueStore;
use cntryl_midge::__internal::simulation::{CrashDevice, SimulatedClock};
use cntryl_midge::{Engine, OpenOptions};
use fitz_storage::domains::WritePolicy;

pub(super) fn local_engine(path: &std::path::Path) -> Arc<Engine> {
    let options = OpenOptions::local(path)
        .lease_ttl(Duration::from_secs(10))
        .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
        .build()
        .unwrap();
    Arc::new(Engine::open(options).unwrap())
}

fn engine_on(path: &std::path::Path, device: &CrashDevice, clock: &SimulatedClock) -> Arc<Engine> {
    let options = OpenOptions::local(path)
        .lease_ttl(Duration::from_secs(1))
        .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .filesystem_for_testing(Arc::new(device.fs()))
        .build()
        .unwrap();
    Arc::new(Engine::open(options).unwrap())
}

fn queue(store: QueueStore) -> QueueActor {
    QueueActor::new(
        RouteFamily::new(1),
        QueueKey {
            family: RouteFamily::new(1),
            realm: "test".into(),
            area: "queue".into(),
            resource: "crash".into(),
        },
        store,
        None,
        crate::utils::idempotency::default_dedup_store(),
    )
}

fn enqueue(queue: &mut QueueActor, body: &'static [u8]) {
    let sent = queue.handle_send(Bytes::from_static(body), None);
    assert!(matches!(sent, QueueResponse::Sent { .. }), "{sent:?}");
}

fn reserve(queue: &mut QueueActor) -> Vec<crate::domain::ReservedMessage> {
    match queue.handle_receive_for_session(1, 30, Some(10)) {
        QueueResponse::Received { messages } => messages,
        other => panic!("reserve failed: {other:?}"),
    }
}

fn complete(queue: &mut QueueActor, message: &crate::domain::ReservedMessage) {
    let acked = queue.handle_ack_for_session(1, message.id, message.token);
    assert_eq!(acked, QueueResponse::Acked);
}

fn bodies(queue: &mut QueueActor) -> Vec<Bytes> {
    reserve(queue).into_iter().map(|m| m.body).collect()
}

/// No flush runs here: the log alone has to bring the queue back.
#[test]
fn should_recover_accepted_queue_writes_after_a_power_loss_once_storage_has_synced_them() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let (device, clock) = (CrashDevice::new(), SimulatedClock::new());
    let engine = engine_on(directory.path(), &device, &clock);
    engine.create_column_family("queue").unwrap();
    let mut live = queue(QueueStore::new(engine));
    enqueue(&mut live, b"completed");
    let first = reserve(&mut live);
    complete(&mut live, &first[0]);
    enqueue(&mut live, b"remaining");
    let bodies_after_power_loss = || {
        let image = device.fork();
        image.process_crash();
        image.power_loss_with(|_| 0);
        let clock = clock.fork();
        clock.advance(Duration::from_secs(3));
        let engine = engine_on(directory.path(), &image, &clock);
        bodies(&mut queue(QueueStore::new(engine)))
    };

    // Act
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut recovered = bodies_after_power_loss();
    while recovered != [b"remaining".as_slice()] && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
        recovered = bodies_after_power_loss();
    }

    // Assert
    assert_eq!(recovered, [b"remaining".as_slice()]);
}

#[test]
fn should_recover_queue_writes_on_cloud_storage_after_an_orderly_shutdown() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let open = || {
        let options = OpenOptions::cloud_simulated(directory.path(), "fitz", "queue")
            .build()
            .unwrap();
        let shutdown_budget = options.operation_timeout();
        (Arc::new(Engine::open(options).unwrap()), shutdown_budget)
    };
    let store = |engine: &Arc<Engine>| {
        QueueStore::new(engine.clone()).with_write_policy(WritePolicy::CloudBuffered)
    };
    let (engine, shutdown_budget) = open();
    engine.create_column_family("queue").unwrap();
    let mut live = queue(store(&engine));
    enqueue(&mut live, b"completed");
    let first = reserve(&mut live);
    complete(&mut live, &first[0]);
    enqueue(&mut live, b"remaining");
    drop(live);
    crate::testkit::midge::shutdown_test_engine_with_timeout(engine, shutdown_budget);

    // Act
    let (engine, shutdown_budget) = open();
    let mut reopened = queue(store(&engine));
    let recovered = bodies(&mut reopened);

    // Assert
    assert_eq!(recovered, [b"remaining".as_slice()]);
    drop(reopened);
    crate::testkit::midge::shutdown_test_engine_with_timeout(engine, shutdown_budget);
}
