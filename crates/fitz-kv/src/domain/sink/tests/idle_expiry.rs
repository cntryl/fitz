//! Expiry of transactions whose client went quiet but stayed connected.

use super::broker::{encode_kv_fields, Answer, Broker};
use super::storage_pressure::{fill_until_refused, memory_limited_engine};
use super::*;

const ROUTE: &str = "kv://acme/app/users";
const TTL: Duration = Duration::from_millis(200);

fn broker_with_ttl(ttl: Duration) -> Broker {
    Broker::new(&[1], |sink| sink.with_idle_transaction_ttl(ttl))
}

/// Keep family 1 busy, as a slow request of another session would, while
/// `queue` sends requests to it. The requests then wait longer than [`TTL`].
fn delay_requests(broker: &mut Broker, queue: impl FnOnce(&mut Broker)) {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    broker.sink.block_actor_for_tests(entered_tx, release_rx);
    entered_rx.recv().expect("family is busy");
    queue(broker);
    std::thread::sleep(TTL + Duration::from_millis(100));
    release_tx.send(()).expect("family continues");
}

#[test]
fn should_accept_a_write_in_another_family_after_an_abandoned_reader_expires() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let engine = memory_limited_engine(directory.path());
    let mut broker = Broker::with_store(engine.clone(), &[1, 2], |sink| {
        sink.with_idle_transaction_ttl(Duration::from_millis(50))
    });
    broker.begin(1, 7, "kv://acme/app/reader", 0);
    assert!(
        fill_until_refused(&engine),
        "the open reader must hold enough memory"
    );
    broker.maintained = true;

    // Act
    let result = broker.write(2, 8, "kv://acme/app/writer", b"key", b"value");

    // Assert
    assert!(result.is_ok(), "{result:?}");
}

#[test]
fn should_end_idle_transactions_of_both_modes_without_another_request() {
    // Arrange
    let mut broker = broker_with_ttl(Duration::from_millis(20));
    let reader = broker.begin(1, 7, ROUTE, 0);
    let writer = broker.begin(1, 8, ROUTE, 1);
    std::thread::sleep(Duration::from_millis(40));

    // Act
    broker.sink.run_maintenance();
    broker
        .rollback(1, 9, 1, ROUTE)
        .expect_err("no such transaction");

    // Assert
    assert_eq!(broker.sink.active_transaction_count(), 0);
    assert!(broker.read_model.kv_transactions(None).is_empty());
    for (session, tx) in [(7, reader), (8, writer)] {
        let late = broker.operation(1, session, 103, tx, &[ROUTE.as_bytes(), b"key"]);
        assert_eq!(late.map_err(|(code, _)| code), Err(1050));
    }
}

#[test]
fn should_let_drop_proceed_after_an_abandoned_write_transaction_expires() {
    // Arrange
    let mut broker = broker_with_ttl(Duration::from_millis(20));
    broker.begin(1, 7, ROUTE, 1);
    std::thread::sleep(Duration::from_millis(40));
    let before_maintenance = broker.drop_scope(1, 8, "kv://acme/*");

    // Act
    broker.sink.run_maintenance();
    let after_maintenance = broker.drop_scope(1, 8, "kv://acme/*");

    // Assert
    assert_eq!(before_maintenance.map_err(|(code, _)| code), Err(1053));
    assert!(after_maintenance.is_ok(), "{after_maintenance:?}");
}

#[test]
fn should_not_expire_a_transaction_whose_next_request_already_arrived() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    let tx = broker.begin(1, 7, ROUTE, 1);

    // Act: by the time the family runs them, both have waited too long.
    delay_requests(&mut broker, |broker| {
        broker.sink.run_maintenance();
        broker.send(1, 7, 104, encode_kv_put(tx, ROUTE, b"key", b"value"));
    });
    let put = broker.receive(1, 7);
    let commit = broker.commit(1, 7, tx, ROUTE);

    // Assert
    assert!(put.is_ok(), "{put:?}");
    assert!(commit.is_ok(), "{commit:?}");
}

/// Answer to a PUT that arrives in time but first waits in its connection
/// behind a frame for another domain, and then behind `overtaking`.
fn put_after_other_frame(overtaking: impl FnOnce(&mut Broker)) -> Answer {
    let mut broker = broker_with_ttl(TTL);
    let tx = broker.begin(1, 7, ROUTE, 1);
    broker.work_on_other_frame(1, 7, Instant::now());
    let put = (104, encode_kv_put(tx, ROUTE, b"key", b"value"));
    let put_received = Instant::now();
    std::thread::sleep(TTL + Duration::from_millis(100));
    delay_requests(&mut broker, |broker| {
        overtaking(broker);
        broker.finish_other_frame(1, 7);
        broker.send_received(1, 7, put, put_received);
    });
    broker.receive(1, 7)
}

#[test]
fn should_not_expire_a_transaction_whose_next_request_left_its_connection_after_the_sweep() {
    let put = put_after_other_frame(|broker| broker.sink.run_maintenance());

    assert!(put.is_ok(), "{put:?}");
}

#[test]
fn should_not_end_a_transaction_whose_next_request_left_its_connection_after_a_competing_begin() {
    // Arrange
    let competing_begin = encode_kv_begin(ROUTE, 1);

    // Act
    let put = put_after_other_frame(|broker| broker.send(1, 8, 100, competing_begin));

    // Assert
    assert!(put.is_ok(), "{put:?}");
}

#[test]
fn should_expire_an_idle_transaction_while_the_mailbox_is_full() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    broker.begin(1, 7, ROUTE, 1);
    let request = (103, encode_kv_fields(99, &[ROUTE.as_bytes(), b"key"]));

    // Act
    delay_requests(&mut broker, |broker| {
        std::thread::sleep(TTL);
        while broker
            .try_send(1, 8, request.clone(), Instant::now())
            .is_ok()
        {}
        broker.sink.run_maintenance();
    });
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |_| ());

    // Assert
    assert_eq!(broker.sink.active_transaction_count(), 0);
}

#[test]
fn should_not_count_the_wait_of_a_competing_begin_as_idle_time_of_the_owner() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    let owner = broker.begin(1, 7, ROUTE, 1);

    // Act
    delay_requests(&mut broker, |broker| {
        broker.send(1, 8, 100, encode_kv_begin(ROUTE, 1));
        broker.send(1, 7, 101, encode_kv_commit(owner, ROUTE, 0));
    });
    let competing = broker.receive(1, 8);
    let commit = broker.receive(1, 7);

    // Assert
    assert_eq!(competing.map_err(|(code, _)| code), Err(1053));
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_leave_room_for_a_disconnect_when_maintenance_ticks_pile_up() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    let (cleaned_tx, cleaned_rx) = crossbeam_channel::bounded(1);

    // Act
    delay_requests(&mut broker, |broker| {
        for _ in 0..=fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY {
            broker.sink.run_maintenance();
        }
        broker
            .sink
            .try_send(
                RouteFamily::new(1),
                fitz_core::runtime::FamilyActorLane::Control,
                super::super::commands::KvDomainCommand::CleanupSession(7, cleaned_tx),
            )
            .expect("enqueue cleanup");
    });

    // Assert
    assert_eq!(cleaned_rx.recv(), Ok(()));
}

#[test]
fn should_not_expire_a_transaction_whose_next_request_waits_in_its_connection() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    let tx = broker.begin(1, 7, ROUTE, 1);
    broker.work_on_other_frame(1, 7, Instant::now());
    let commit = (101, encode_kv_commit(tx, ROUTE, 0));
    let commit_received = Instant::now();
    std::thread::sleep(TTL + Duration::from_millis(100));

    // Act: a competing BEGIN and maintenance both look for idle transactions.
    let competing = broker.try_begin(1, 8, ROUTE, 1);
    broker.sink.run_maintenance();
    broker.send_received(1, 7, commit, commit_received);
    let commit = broker.receive(1, 7);

    // Assert
    assert_eq!(competing.map_err(|(code, _)| code), Err(1053));
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_expire_a_forgotten_transaction_of_a_session_that_is_busy_elsewhere() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    broker.begin(1, 7, ROUTE, 1);
    std::thread::sleep(TTL + Duration::from_millis(100));
    broker.work_on_other_frame(1, 7, Instant::now());

    // Act
    broker.sink.run_maintenance();
    let next_writer = broker.try_begin(1, 8, ROUTE, 1);

    // Assert
    assert!(next_writer.is_ok(), "{next_writer:?}");
}

#[test]
fn should_reject_a_restore_over_a_transaction_whose_next_request_waits_in_line() {
    // Arrange
    let mut broker = broker_with_ttl(TTL);
    broker.sink.run_maintenance();
    let tx = broker.begin(1, 7, ROUTE, 1);
    let family = RouteFamily::new(1);
    let selector =
        crate::snapshot::SnapshotSelector::new(crate::snapshot::SnapshotDomain::Kv, family, ROUTE)
            .unwrap();
    let empty = crate::snapshot::SnapshotKvResource {
        route: ROUTE.to_string(),
        entries: Vec::new(),
    };
    let artifact =
        crate::snapshot::SnapshotArtifact::from_kv_resources(&selector, vec![empty]).unwrap();
    let (restored_tx, restored_rx) = crossbeam_channel::bounded(1);

    // Act: the restore overtakes the PUT that arrived long before it.
    delay_requests(&mut broker, |broker| {
        broker.send(1, 7, 104, encode_kv_put(tx, ROUTE, b"key", b"value"));
        broker
            .sink
            .try_send(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                super::super::commands::KvDomainCommand::RestoreSnapshot(artifact, restored_tx),
            )
            .expect("enqueue restore");
    });
    let restored = restored_rx.recv().expect("restore result");
    let put = broker.receive(1, 7);

    // Assert
    assert!(restored.is_err(), "{restored:?}");
    assert!(put.is_ok(), "{put:?}");
}
