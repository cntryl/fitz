//! A COMMIT that waits for storage memory while the family keeps working.

use super::broker::{Answer, Broker};
use super::storage_pressure::{fill_until_refused, memory_limited_engine};
use super::*;

const READER: &str = "kv://acme/app/reader";
const WRITER: &str = "kv://acme/app/writer";

/// A broker whose storage memory is held by an open reader in family 1, and a
/// COMMIT from session 8 that waits for it.
struct Waiting {
    broker: Broker,
    reader: u64,
    writer: u64,
    _directory: tempfile::TempDir,
}

impl Waiting {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let engine = memory_limited_engine(directory.path());
        let mut broker = Broker::with_store(engine.clone(), &[1, 2], |sink| sink);
        let reader = broker.begin(1, 7, READER, 0);
        assert!(
            fill_until_refused(&engine),
            "the open reader must hold enough memory"
        );
        let writer = broker.begin(1, 8, WRITER, 1);
        broker
            .put(1, 8, writer, WRITER, (b"key", b"value"))
            .expect("PUT");
        broker.send(1, 8, 101, encode_kv_commit(writer, WRITER, 0));
        Self {
            broker,
            reader,
            writer,
            _directory: directory,
        }
    }

    /// Let the family give up on the COMMIT as it does after its time limit.
    fn reach_time_limit(&mut self) -> Answer {
        self.broker
            .sink
            .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
                runtime.core.parked_commits[0].give_up_now_for_tests();
            });
        self.broker.maintained = true;
        self.broker.receive(1, 8)
    }

    /// What the writer's key holds after the reader has freed the memory.
    fn stored_value(&mut self) -> Option<Bytes> {
        self.broker
            .rollback(1, 7, self.reader, READER)
            .expect("ROLLBACK");
        let check = self.broker.begin(1, 9, WRITER, 0);
        self.broker.get(1, 9, check, WRITER, b"key")
    }
}

#[test]
fn should_commit_once_a_reader_releases_the_memory_the_commit_waits_for() {
    // Arrange
    let mut waiting = Waiting::new();
    waiting.broker.maintained = true;

    // Act
    let sent = Instant::now();
    let rolled_back = waiting.broker.rollback(1, 7, waiting.reader, READER);
    let rollback_wait = sent.elapsed();
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert!(rolled_back.is_ok(), "{rolled_back:?}");
    assert!(
        rollback_wait < Duration::from_secs(5),
        "ROLLBACK waited {rollback_wait:?} behind the COMMIT"
    );
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_not_wait_for_memory_that_only_the_committing_transaction_holds() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let engine = memory_limited_engine(directory.path());
    let mut broker = Broker::with_store(engine.clone(), &[1, 2], |sink| sink);
    let writer = broker.begin(1, 8, WRITER, 1);
    broker
        .put(1, 8, writer, WRITER, (b"key", b"value"))
        .expect("PUT");
    assert!(
        fill_until_refused(&engine),
        "the open writer must hold enough memory"
    );
    broker.maintained = true;

    // Act
    let sent = Instant::now();
    let commit = broker.commit(1, 8, writer, WRITER);
    let commit_wait = sent.elapsed();

    // Assert
    assert!(commit.is_ok(), "{commit:?}");
    assert!(
        commit_wait < Duration::from_secs(5),
        "COMMIT waited {commit_wait:?} for its own memory"
    );
}

#[test]
fn should_serve_other_requests_and_keep_the_write_lock_while_a_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let started = Instant::now();
    let read = waiting.broker.get(1, 7, waiting.reader, READER, b"missing");
    let competing = waiting.broker.try_begin(1, 9, WRITER, 1);
    let dropped = waiting.broker.drop_scope(1, 9, "kv://acme/*");
    let repeated = waiting.broker.rollback(1, 8, waiting.writer, WRITER);
    let served_in = started.elapsed();
    let listed = waiting.broker.read_model.kv_transactions(None).len();

    // Assert
    assert_eq!(read, None);
    assert_eq!(competing.map_err(|(code, _)| code), Err(1053));
    assert_eq!(dropped.map_err(|(code, _)| code), Err(1053));
    assert_eq!(repeated.map_err(|(code, _)| code), Err(1050));
    assert_eq!(listed, 2);
    assert!(served_in < Duration::from_secs(5), "took {served_in:?}");
}

#[test]
fn should_answer_aborted_when_no_memory_is_freed_in_time() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let commit = waiting.reach_time_limit();
    let next_writer = waiting.broker.try_begin(1, 9, WRITER, 1);
    let stored = waiting.stored_value();

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1057));
    assert!(next_writer.is_ok(), "{next_writer:?}");
    assert_eq!(stored, None);
}

#[test]
fn should_discard_a_waiting_commit_when_its_session_disconnects() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let cleaned = waiting.broker.disconnect(1, 8);
    let next_writer = waiting.broker.try_begin(1, 9, WRITER, 1);
    let stored = waiting.stored_value();

    // Assert
    assert_eq!(cleaned, Ok(()));
    assert!(next_writer.is_ok(), "{next_writer:?}");
    assert_eq!(stored, None);
}

#[test]
fn should_not_expire_a_transaction_whose_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();
    let an_hour_later = Instant::now() + Duration::from_secs(3600);
    let writer_lock = KvResourceLockKey::new(1, "acme", "app", "writer");

    // Act: first a competing BEGIN, then maintenance, which ends the reader.
    let family = RouteFamily::new(1);
    waiting
        .broker
        .sink
        .run_on_family_for_tests(family, move |runtime| {
            runtime.expire_resource_lock_if_idle(&writer_lock, an_hour_later);
        });
    let competing = waiting.broker.try_begin(1, 9, WRITER, 1);
    waiting
        .broker
        .sink
        .run_on_family_for_tests(family, move |runtime| runtime.maintain(an_hour_later));
    waiting.broker.maintained = true;
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert_eq!(competing.map_err(|(code, _)| code), Err(1053));
    assert!(commit.is_ok(), "{commit:?}");
}
