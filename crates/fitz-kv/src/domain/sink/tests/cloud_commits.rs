//! What a family serves while cloud storage works on a COMMIT.

use super::super::commands::KvDomainCommand;
use super::broker::{Answer, Broker};
use super::*;
use crate::domain::store::KvStore;
use crossbeam_channel::{unbounded, Receiver, Sender};
use fitz_storage::domains::WritePolicy;

const SAVED: &str = "kv://acme/app/saved";
const OTHER: &str = "kv://acme/app/other";
const SOON: Duration = Duration::from_secs(5);

/// Commits that have reached storage, and the permits that let them go on.
pub(super) struct Storage {
    entered: Receiver<()>,
    permits: Sender<()>,
    _directory: tempfile::TempDir,
}

impl Storage {
    pub(super) fn wait_for_commit(&self) {
        self.entered.recv_timeout(SOON).expect("commit in storage");
    }

    pub(super) fn release(&self, commits: usize) {
        (0..commits).for_each(|_| self.permits.send(()).unwrap());
    }
}

pub(super) fn broker() -> (Broker, Storage) {
    let directory = tempfile::tempdir().unwrap();
    let options = cntryl_midge::OpenOptions::cloud_simulated(directory.path(), "kv", "commits")
        .build()
        .unwrap();
    let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
    engine.create_column_family("cf_1").unwrap();
    let (entered_tx, entered) = unbounded();
    let (permits, permit_rx) = unbounded();
    let store = KvStore::new(engine).with_commit_gate(Arc::new(move || {
        let _ = entered_tx.send(());
        let _ = permit_rx.recv_timeout(Duration::from_secs(20));
    }));
    let broker = Broker::with_store(store, &[1], |sink| {
        sink.with_write_policies(WritePolicy::CloudStrict, WritePolicy::CloudBuffered)
    });
    let storage = Storage {
        entered,
        permits,
        _directory: directory,
    };
    (broker, storage)
}

/// Send the Sync COMMIT of a new row, without waiting for its answer.
pub(super) fn send_save(broker: &mut Broker, session: u64, route: &str, value: &[u8]) {
    let tx = broker.begin(1, session, route, 1);
    broker.put(1, session, tx, route, (b"key", value)).unwrap();
    broker.send(1, session, 101, encode_kv_commit(tx, route, 1));
}

pub(super) fn is_silent(broker: &Broker, session: u64) -> bool {
    broker
        .receive_within(1, session, Duration::from_millis(100))
        .is_none()
}

fn begin_and_get(broker: &mut Broker, session: u64, route: &str) -> Option<Bytes> {
    let tx = broker.begin(1, session, route, 0);
    broker.get(1, session, tx, route, b"key")
}

#[test]
fn should_serve_another_resource_while_a_commit_waits_for_the_cloud() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();
    let started = Instant::now();

    // Act
    let read = begin_and_get(&mut broker, 7, OTHER);
    let elapsed = started.elapsed();
    let unanswered = is_silent(&broker, 7);
    storage.release(1);

    // Assert
    assert_eq!(read, None);
    assert!(elapsed < SOON, "{elapsed:?}");
    assert!(unanswered, "the COMMIT must wait for storage");
    assert!(broker.receive(1, 7).is_ok());
}

#[test]
fn should_run_commits_to_different_resources_at_the_same_time() {
    // Arrange
    let (mut broker, storage) = broker();
    let started = Instant::now();

    // Act
    send_save(&mut broker, 7, SAVED, b"1");
    send_save(&mut broker, 8, OTHER, b"2");
    storage.wait_for_commit();
    storage.wait_for_commit();
    let elapsed = started.elapsed();
    storage.release(2);

    // Assert
    assert!(elapsed < SOON, "{elapsed:?}");
    assert!(broker.receive(1, 7).is_ok());
    assert!(broker.receive(1, 8).is_ok());
}

#[test]
fn should_let_a_begin_on_the_saved_resource_wait_for_the_commit() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();

    // Act
    broker.send(1, 8, 100, encode_kv_begin(SAVED, 1));
    let waited = is_silent(&broker, 8);
    storage.release(1);
    let begun = broker
        .receive(1, 8)
        .map(|body| decode_kv_begin_tx_id(&body));
    let value = begun.map(|tx| broker.get(1, 8, tx, SAVED, b"key"));

    // Assert
    assert!(waited);
    assert_eq!(value, Ok(Some(Bytes::from_static(b"1"))));
}

#[test]
fn should_not_show_a_batch_read_what_the_cloud_has_not_confirmed() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();
    let mut batch = 1_u32.to_be_bytes().to_vec();
    for field in [SAVED.as_bytes(), b"key"] {
        batch.put_u32(usize_to_u32_saturating(field.len()));
        batch.put_slice(field);
    }

    // Act
    broker.send(1, 8, 113, Bytes::from(batch));
    let waited = is_silent(&broker, 8);
    storage.release(1);
    let read = broker.receive(1, 8).unwrap();

    // Assert
    assert!(waited);
    assert_eq!(&read[1..], [0, 0, 0, 1, 1, 0, 0, 0, 1, b'1']);
}

#[test]
fn should_keep_a_begin_behind_a_drop_that_waits_for_a_commit() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();

    // Act
    broker.send(1, 8, 112, encode_kv_begin("kv://acme/app/*", 0));
    broker.send(1, 9, 100, encode_kv_begin(OTHER, 1));
    let waited = [is_silent(&broker, 8), is_silent(&broker, 9)];
    // One for the COMMIT and one for the DROP.
    storage.release(2);
    let dropped = broker.receive(1, 8);
    let begun = broker.receive(1, 9);
    let left = begin_and_get(&mut broker, 10, SAVED);

    // Assert
    assert_eq!(waited, [true, true]);
    assert!(dropped.is_ok(), "{dropped:?}");
    assert!(begun.is_ok(), "{begun:?}");
    assert_eq!(left, None);
}

#[test]
fn should_keep_the_write_lock_when_the_session_ends_during_its_commit() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();

    // Act
    broker.end_session(1, 7);
    broker.disconnect(1, 7).unwrap();
    broker.send(1, 8, 100, encode_kv_begin(SAVED, 1));
    let waited = is_silent(&broker, 8);
    storage.release(1);
    let begun = broker
        .receive(1, 8)
        .map(|body| decode_kv_begin_tx_id(&body));
    let value = begun.map(|tx| broker.get(1, 8, tx, SAVED, b"key"));

    // Assert
    assert!(waited);
    assert_eq!(value, Ok(Some(Bytes::from_static(b"1"))));
    assert!(is_silent(&broker, 7));
}

#[test]
fn should_refuse_later_requests_of_a_transaction_that_is_being_committed() {
    // Arrange
    let (mut broker, storage) = broker();
    let tx = broker.begin(1, 7, SAVED, 1);
    broker.put(1, 7, tx, SAVED, (b"key", b"1")).unwrap();
    broker.send(1, 7, 101, encode_kv_commit(tx, SAVED, 1));
    storage.wait_for_commit();

    // Act
    let late = broker.operation(1, 7, 102, tx, &[SAVED.as_bytes()]);
    storage.release(1);

    // Assert
    assert_eq!(late.map_err(|(code, _)| code), Err(1050));
    assert!(broker.receive(1, 7).is_ok());
}

#[test]
fn should_wait_for_many_commits_at_the_same_time() {
    // Arrange
    let (mut broker, storage) = broker();
    let sessions: Vec<u64> = (10..50).collect();

    // Act
    for session in &sessions {
        send_save(&mut broker, *session, &format!("{SAVED}-{session}"), b"1");
    }
    for _ in &sessions {
        storage.wait_for_commit();
    }
    storage.release(sessions.len());
    let answers: Vec<Answer> = sessions
        .iter()
        .map(|session| broker.receive(1, *session))
        .collect();

    // Assert
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
}

#[test]
fn should_answer_a_running_commit_when_the_broker_stops() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();
    broker.send(1, 8, 100, encode_kv_begin(SAVED, 1));
    assert!(is_silent(&broker, 8));

    // Act
    storage.release(1);
    broker.sink.stop();

    // Assert
    assert!(broker.receive(1, 7).is_ok());
    let deferred = broker.receive(1, 8).map(|body| body.len());
    assert!(matches!(deferred, Ok(9) | Err((1006, _))), "{deferred:?}");
}

#[test]
fn should_stop_waiting_for_commits_when_another_family_has_used_up_the_time() {
    // Arrange
    let (mut broker, storage) = broker();
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
            runtime.core.stop_limit = Duration::from_secs(3600);
            runtime.core.stop_deadline.get_or_init(Instant::now);
        });
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();

    // Act
    broker.sink.stop();
    let answer = broker.receive(1, 7).map_err(|(code, _)| code);

    // Assert: with its own hour, the family would still wait.
    assert!(matches!(answer, Ok(_) | Err(1006)), "{answer:?}");
}

#[test]
fn should_answer_a_running_commit_when_the_family_fails() {
    // Arrange
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();
    broker.send(1, 8, 100, encode_kv_begin(SAVED, 1));
    assert!(is_silent(&broker, 8));

    // Act
    // Released any earlier, the commit could end before the family fails.
    let permits = storage.permits.clone();
    let fail = move |_: &mut _| {
        permits.send(()).unwrap();
        panic!("injected failure while a commit runs");
    };
    let (reply, _) = unbounded();
    let fail = KvDomainCommand::InspectForTests(Box::new(fail), reply);
    let lane = fitz_core::runtime::FamilyActorLane::Control;
    assert!(broker
        .sink
        .try_send(RouteFamily::new(1), lane, fail)
        .is_ok());

    // Assert
    assert!(broker.receive(1, 7).is_ok());
    let deferred = broker.receive(1, 8).map_err(|(code, _)| code);
    assert_eq!(deferred, Err(1006));
}

#[test]
fn should_close_the_resource_when_the_outcome_of_a_cloud_commit_is_unknown() {
    // Arrange
    let (mut broker, storage) = broker();
    let late = broker.sink.config.store.late_writes();
    late.get_stuck();
    storage.release(1);

    // Act
    send_save(&mut broker, 7, SAVED, b"1");
    let saved = broker.receive(1, 7);
    let next = broker.try_begin(1, 8, SAVED, 1);
    late.recover();

    // Assert
    assert_eq!(saved.map_err(|(code, _)| code), Err(1006));
    assert_eq!(next.map_err(|(code, _)| code), Err(1005));
}

#[test]
fn should_hold_each_resource_of_a_waiting_batch_once() {
    // Arrange: 1,000 keys in two resources.
    let (mut broker, storage) = broker();
    send_save(&mut broker, 7, SAVED, b"1");
    storage.wait_for_commit();
    let mut batch = 1_000_u32.to_be_bytes().to_vec();
    for index in 0..500_u32 {
        for route in [SAVED, OTHER] {
            for field in [route.as_bytes(), &index.to_be_bytes()] {
                batch.put_u32(usize_to_u32_saturating(field.len()));
                batch.put_slice(field);
            }
        }
    }

    // Act
    broker.send(1, 8, 113, Bytes::from(batch));
    broker.send(1, 9, 100, encode_kv_begin(OTHER, 0));
    let waited = [is_silent(&broker, 8), is_silent(&broker, 9)];
    let (report, held) = unbounded();
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), move |runtime| {
            let _ = report.send(runtime.core.deferred_requests.held_len());
        });
    storage.release(1);

    // Assert
    assert_eq!(waited, [true, true]);
    assert_eq!(held.recv(), Ok(2));
    assert!(broker.receive(1, 8).is_ok());
    assert!(broker.receive(1, 9).is_ok());
}
